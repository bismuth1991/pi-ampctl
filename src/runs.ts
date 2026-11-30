import type * as PlatformError from 'effect/PlatformError'
import type * as Redacted from 'effect/Redacted'

import * as NodeOs from 'node:os'

import { getAgentDir } from '@earendil-works/pi-coding-agent'
import * as Arr from 'effect/Array'
import * as Clock from 'effect/Clock'
import * as Config from 'effect/Config'
import * as Context from 'effect/Context'
import * as DateTime from 'effect/DateTime'
import * as Duration from 'effect/Duration'
import * as Effect from 'effect/Effect'
import * as FileSystem from 'effect/FileSystem'
import * as Fn from 'effect/Function'
import * as Layer from 'effect/Layer'
import * as Option from 'effect/Option'
import * as Path from 'effect/Path'
import * as ChildProcess from 'effect/process/ChildProcess'
import * as ChildProcessSpawner from 'effect/process/ChildProcessSpawner'
import * as Random from 'effect/Random'
import * as Rec from 'effect/Record'
import * as Schema from 'effect/Schema'
import * as Semaphore from 'effect/Semaphore'
import * as Stream from 'effect/Stream'
import * as Str from 'effect/String'

import { ExitRecord, HEARTBEAT_STALE_MS, SupervisorRecord } from './attempt.mjs'

// A run is one Amp thread. Each prompt sent to it, the start and then every
// continue, is an attempt with its own directory and its own detached
// supervisor (supervisor.mjs), which owns amp and records how it ended:
//
//   <stateRoot>/<runId>/meta.json
//   <stateRoot>/<runId>/attempts/<n>/prompt.txt, supervisor.json,
//     events.ndjson, stderr.log, exit.json, cancel, notified
//
// Only the latest attempt decides a run's status and result.

const MAX_RESULT_CHARS = 12_000
const CLOUD_EXPORT_TIMEOUT = Duration.seconds(15)
const DEFAULT_URL = 'https://ampcode.com'

export class RunError extends Schema.TaggedError<
  RunError,
  { readonly brand: unique symbol }
>()('RunError', {
  message: Schema.String,
}) {}

const fail = (message: string) => Effect.fail(RunError.make({ message }))

// ---------------------------------------------------------------------------
// Settings and accounts

const Settings = Config.all({
  stateRoot: Config.String('AMP_ORB_STATE_DIR').pipe(
    Config.withDefault(`${NodeOs.homedir()}/.local/state/amp-runs`),
  ),
  accountsFile: Config.String('AMP_ORB_ACCOUNTS_FILE').pipe(
    // pi's agent directory, ~/.pi/agent unless --agent-dir moved it.
    Config.withDefault(`${getAgentDir()}/ampctl.json`),
  ),
  ampBin: Config.String('AMP_CLI_PATH').pipe(Config.withDefault('amp')),
})

const AccountProfile = Schema.Struct({
  apiKey: Schema.optionalKey(Schema.String.pipe(Schema.RedactedFromValue)),
  apiKeyEnv: Schema.optionalKey(Schema.String),
  url: Schema.optionalKey(Schema.String),
  defaultProject: Schema.optionalKey(Schema.String),
  visibility: Schema.optionalKey(
    Schema.Literals(['private', 'unlisted', 'workspace', 'group']),
  ),
  settingsFile: Schema.optionalKey(Schema.String),
})
type AccountProfile = typeof AccountProfile.Type

const AccountsFile = Schema.Struct({
  default: Schema.optionalKey(Schema.String),
  accounts: Schema.Record(Schema.String, AccountProfile),
})
const noAccounts: typeof AccountsFile.Type = { accounts: {} }
const decodeAccounts = Schema.decodeUnknownOption(
  Schema.fromJsonString(AccountsFile),
)

// The account's API key, from ampctl.json or the environment variable it
// names.
const keyOf = (profile: AccountProfile) => {
  if (profile.apiKey !== undefined) {
    return Effect.succeedSome(profile.apiKey)
  }
  if (profile.apiKeyEnv === undefined) {
    return Effect.succeedNone
  }
  return Config.Redacted(profile.apiKeyEnv).pipe(
    Config.option,
    Effect.orElseSucceed(() => Option.none()),
  )
}

// ---------------------------------------------------------------------------
// Files

const RunMeta = Schema.Struct({
  runId: Schema.String,
  account: Schema.String,
  project: Schema.optionalKey(Schema.String),
  orbSize: Schema.optionalKey(Schema.String),
  model: Schema.optionalKey(Schema.String),
  mode: Schema.optionalKey(Schema.String),
  effort: Schema.optionalKey(Schema.String),
  visibility: Schema.optionalKey(Schema.String),
  title: Schema.optionalKey(Schema.String),
  threadId: Schema.optionalKey(Schema.String),
  startedAt: Schema.String,
})
type RunMeta = typeof RunMeta.Type
const RunMetaJson = Schema.fromJsonString(RunMeta)
const decodeMeta = Schema.decodeUnknownOption(RunMetaJson)
const decodeExit = Schema.decodeUnknownOption(ExitRecord)
const decodeSupervisor = Schema.decodeUnknownOption(SupervisorRecord)

// One line of `amp --stream-json`. Unknown keys are dropped; a line whose
// known keys have unexpected types is skipped.
const AmpEvent = Schema.Struct({
  type: Schema.optionalKey(Schema.String),
  session_id: Schema.optionalKey(Schema.String),
  is_error: Schema.optionalKey(Schema.Boolean),
  result: Schema.optionalKey(Schema.Unknown),
  error: Schema.optionalKey(Schema.Unknown),
  num_turns: Schema.optionalKey(Schema.Unknown),
  duration_ms: Schema.optionalKey(Schema.Unknown),
  usage: Schema.optionalKey(Schema.Unknown),
  permission_denials: Schema.optionalKey(Schema.Unknown),
  message: Schema.optionalKey(
    Schema.Struct({
      content: Schema.optionalKey(Schema.Unknown.pipe(Schema.Array)),
    }),
  ),
})
type AmpEvent = typeof AmpEvent.Type
const decodeEventLine = Schema.decodeUnknownOption(
  Schema.fromJsonString(AmpEvent),
)
const isToolUse = Schema.is(
  Schema.Struct({ type: Schema.Literal('tool_use'), name: Schema.String }),
)
const isText = Schema.is(
  Schema.Struct({ type: Schema.Literal('text'), text: Schema.String }),
)

const ExportMessage = Schema.Struct({
  role: Schema.optionalKey(Schema.Unknown),
  content: Schema.optionalKey(Schema.Unknown),
})
const decodeExport = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      messages: Schema.optionalKey(ExportMessage.pipe(Schema.Array)),
    }),
  ),
)

// ---------------------------------------------------------------------------
// Views

export type RunStatus = 'running' | 'completed' | 'error' | 'cancelled' | 'lost'

export interface RunView {
  readonly runId: string
  readonly dir: string
  readonly meta: RunMeta
  readonly attempt: number
  readonly attemptDir: string
  readonly status: RunStatus
  readonly exit: Option.Option<typeof ExitRecord.Type>
  readonly events: ReadonlyArray<AmpEvent>
  readonly threadId: Option.Option<string>
  readonly lastResult: Option.Option<AmpEvent>
}

export interface WakeItem {
  readonly runId: string
  readonly attempt: number
  readonly account: string
  readonly threadId: string | null
  readonly status: RunStatus
  readonly exitCode: number | null
  readonly summary: string | null
}

const clip = (text: string, max = MAX_RESULT_CHARS) =>
  text.length <= max
    ? text
    : `${Fn.pipe(text, Str.slice(0, max))}\n...[truncated ${text.length - max} chars; inspect events.ndjson]`

const asString = (value: unknown) =>
  typeof value === 'string' ? Option.some(value) : Option.none()

const isError = (event: Option.Option<AmpEvent>) =>
  Option.exists(event, (result) => result.is_error === true)

// The result's text, or its error's text when it failed.
const resultText = (event: Option.Option<AmpEvent>) =>
  Option.flatMap(event, (result) =>
    asString(result.is_error === true ? result.error : result.result),
  )

const statusOf = (
  exit: Option.Option<typeof ExitRecord.Type>,
  alive: boolean,
  lastResult: Option.Option<AmpEvent>,
): RunStatus =>
  Option.match(exit, {
    onSome: (record): RunStatus => {
      if (record.cancelled) {
        return 'cancelled'
      }
      return record.exitCode === 0 &&
        record.error === undefined &&
        !isError(lastResult)
        ? 'completed'
        : 'error'
    },
    onNone: (): RunStatus => {
      if (alive) {
        return 'running'
      }
      if (Option.isNone(lastResult)) {
        return 'lost'
      }
      return isError(lastResult) ? 'error' : 'completed'
    },
  })

const toolNames = (events: ReadonlyArray<AmpEvent>) =>
  Fn.pipe(
    events,
    Arr.filter((event) => event.type === 'assistant'),
    Arr.flatMap((event) => event.message?.content ?? []),
    Arr.filter(isToolUse),
    Arr.map((part) => part.name),
  )

export const wakeItem = (view: RunView): WakeItem => ({
  runId: view.runId,
  attempt: view.attempt,
  account: view.meta.account,
  threadId: Option.getOrNull(view.threadId),
  status: view.status,
  exitCode: Option.match(view.exit, {
    onNone: () => null,
    onSome: (exit) => exit.exitCode,
  }),
  summary: Fn.pipe(
    view.lastResult,
    Option.flatMap((result) =>
      Option.orElse(asString(result.result), () => asString(result.error)),
    ),
    Option.map((text) =>
      Fn.pipe(text, Str.replace(/\s+/g, ' '), Str.slice(0, 140)),
    ),
    Option.getOrNull,
  ),
})

// None when the file does not exist.
const absent = <A>(effect: Effect.Effect<A, PlatformError.PlatformError>) =>
  effect.pipe(
    Effect.asSome,
    Effect.catchReason('PlatformError', 'NotFound', () => Effect.succeedNone),
  )

// EPERM means the process exists but belongs to someone else.
const isPidAlive = (pid: number) =>
  Effect.try({
    try: () => process.kill(pid, 0),
    catch: String,
  }).pipe(
    Effect.as(true),
    Effect.catch((message) => Effect.succeed(Str.includes('EPERM')(message))),
  )

// ---------------------------------------------------------------------------
// Service

export interface StartParams {
  readonly prompt: string
  readonly account?: string | undefined
  readonly project?: string | undefined
  readonly orbSize?: string | undefined
  readonly model?: string | undefined
  readonly mode?: string | undefined
  readonly effort?: string | undefined
  readonly features?: string | undefined
  readonly visibility?: string | undefined
  readonly title?: string | undefined
  readonly labels?: ReadonlyArray<string> | undefined
  readonly attach?: ReadonlyArray<string> | undefined
  readonly keepUnarchived?: boolean | undefined
}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
  const settings = yield* Settings
  const supervisorPath = yield* path.fromFileUrl(
    new URL('supervisor.mjs', import.meta.url),
  )

  const knownDirs = new Map<string, string>()
  const locks = new Map<string, Semaphore.Semaphore>()

  const runDir = (runId: string) =>
    knownDirs.get(runId) ?? path.join(settings.stateRoot, runId)

  const readText = (file: string) => absent(fs.readFileString(file))

  const writeAtomic = Effect.fnUntraced(function* (file: string, text: string) {
    const tmp = `${file}.${process.pid}.tmp`
    yield* fs.writeFileString(tmp, `${text}\n`, { mode: 0o600 })
    yield* fs.rename(tmp, file)
  })

  const writeMeta = Effect.fnUntraced(function* (dir: string, meta: RunMeta) {
    const text = yield* Schema.encodeEffect(RunMetaJson)(meta)
    yield* writeAtomic(path.join(dir, 'meta.json'), text)
  })

  // Creates `file` unless it exists; succeeds with whether this call made it.
  const createOnce = (file: string) =>
    fs.writeFileString(file, '', { flag: 'wx', mode: 0o600 }).pipe(
      Effect.as(true),
      Effect.catchReason('PlatformError', 'AlreadyExists', () =>
        Effect.succeed(false),
      ),
    )

  // ---- accounts

  const loadAccounts = readText(settings.accountsFile).pipe(
    Effect.map((text) =>
      Fn.pipe(
        text,
        Option.flatMap(decodeAccounts),
        Option.getOrElse(() => noAccounts),
      ),
    ),
  )

  const resolveAccount = Effect.fnUntraced(function* (
    requested: string | undefined,
  ) {
    const accounts = yield* loadAccounts
    const configured = Rec.keys(accounts.accounts)
    if (
      requested !== undefined &&
      !Rec.has(accounts.accounts, requested) &&
      Arr.isArrayNonEmpty(configured)
    ) {
      return yield* fail(
        `Unknown Amp account "${requested}". Configured: ${Arr.join(configured, ', ')}`,
      )
    }
    const name = requested ?? accounts.default ?? 'default'
    const profile = Option.getOrElse(
      Rec.get(accounts.accounts, name),
      (): AccountProfile => ({}),
    )
    const key = yield* keyOf(profile)
    const env: Record<string, string | Redacted.Redacted> = {}
    if (Option.isSome(key)) {
      env['AMP_API_KEY'] = key.value
    }
    if (profile.url !== undefined) {
      env['AMP_URL'] = profile.url
    }
    if (profile.settingsFile !== undefined) {
      env['AMP_SETTINGS_FILE'] = profile.settingsFile
    }
    return { name, profile, env }
  })

  const listAccounts = Effect.gen(function* () {
    const accounts = yield* loadAccounts
    const listed = yield* Effect.forEach(
      Rec.toEntries(accounts.accounts),
      ([name, profile]) =>
        Effect.map(keyOf(profile), (key) => ({
          name,
          isDefault: name === accounts.default,
          url: profile.url ?? DEFAULT_URL,
          defaultProject: profile.defaultProject ?? null,
          visibility: profile.visibility ?? null,
          hasKey: Option.isSome(key),
        })),
      { concurrency: 1 },
    )
    return {
      configPath: settings.accountsFile,
      defaultAccount: accounts.default ?? null,
      accounts: listed,
    }
  })

  // ---- reading runs

  // Skips lines that do not parse, such as the line amp is still writing.
  const readEvents = (attemptDir: string) =>
    readText(path.join(attemptDir, 'events.ndjson')).pipe(
      Effect.map((text) =>
        Fn.pipe(
          Option.getOrElse(text, () => ''),
          Str.split('\n'),
          Arr.flatMap((line) => Option.toArray(decodeEventLine(line))),
        ),
      ),
    )

  const ageMs = Effect.fnUntraced(
    function* (file: string) {
      const info = yield* fs.stat(file)
      const now = yield* Clock.currentTimeMillis
      return Option.match(info.mtime, {
        onNone: () => Infinity,
        onSome: (mtime) => now - mtime.getTime(),
      })
    },
    Effect.catchReason('PlatformError', 'NotFound', () =>
      Effect.succeed(Infinity),
    ),
  )

  // Whether `pid` is the supervisor of `attemptDir`, by its command line. When
  // ps cannot tell, the live PID is trusted.
  const isSupervisorOf = (pid: number, attemptDir: string) =>
    spawner
      .string(ChildProcess.make('ps', ['-o', 'command=', '-p', String(pid)]))
      .pipe(
        Effect.map(Str.includes(attemptDir)),
        Effect.orElseSucceed(() => true),
      )

  // Alive while its supervisor runs. A fresh heartbeat proves the PID is
  // still the supervisor; after a stale one, such as when the machine slept
  // or rebooted, ps checks that the PID was not reused. Until the supervisor
  // writes supervisor.json, the attempt counts as alive for a minute after
  // its directory was made.
  const isAlive = Effect.fnUntraced(function* (attemptDir: string) {
    const file = path.join(attemptDir, 'supervisor.json')
    const text = yield* readText(file)
    const supervisor = Option.flatMap(text, decodeSupervisor)
    if (Option.isNone(supervisor)) {
      const age = yield* ageMs(attemptDir)
      return age < HEARTBEAT_STALE_MS
    }
    const { pid } = supervisor.value
    const alive = yield* isPidAlive(pid)
    if (!alive) {
      return false
    }
    const age = yield* ageMs(file)
    return age < HEARTBEAT_STALE_MS || (yield* isSupervisorOf(pid, attemptDir))
  })

  const latestAttempt = (dir: string) =>
    fs.readDirectory(path.join(dir, 'attempts')).pipe(
      Effect.map((names) =>
        Fn.pipe(
          names,
          Arr.map(Number),
          Arr.filter((n) => Number.isInteger(n) && n > 0),
          Option.liftPredicate(Arr.isArrayNonEmpty),
          Option.map(
            Arr.max((a: number, b: number) => (a < b ? -1 : a > b ? 1 : 0)),
          ),
        ),
      ),
      Effect.catchReason('PlatformError', 'NotFound', () => Effect.succeedNone),
    )

  // None when the run is unknown, or was written by the previous extension,
  // which kept no attempts.
  const inspect = Effect.fnUntraced(function* (runId: string) {
    const dir = runDir(runId)
    const metaText = yield* readText(path.join(dir, 'meta.json'))
    const meta = Option.flatMap(metaText, decodeMeta)
    const attempt = yield* latestAttempt(dir)
    if (Option.isNone(meta) || Option.isNone(attempt)) {
      return Option.none<RunView>()
    }
    const attemptDir = path.join(dir, 'attempts', String(attempt.value))
    const exitText = yield* readText(path.join(attemptDir, 'exit.json'))
    const exit = Option.flatMap(exitText, decodeExit)
    const events = yield* readEvents(attemptDir)
    const lastResult = Arr.findLast(events, (event) => event.type === 'result')
    const alive = Option.isNone(exit) ? yield* isAlive(attemptDir) : false
    return Option.some<RunView>({
      runId,
      dir,
      meta: meta.value,
      attempt: attempt.value,
      attemptDir,
      status: statusOf(exit, alive, lastResult),
      exit,
      events,
      threadId: Option.orElse(Option.fromUndefinedOr(meta.value.threadId), () =>
        Arr.findFirst(events, (event) =>
          Option.fromUndefinedOr(event.session_id),
        ),
      ),
      lastResult,
    })
  })

  const inspectKnown = (runId: string) =>
    inspect(runId).pipe(
      Effect.flatMap(
        Option.match({
          onNone: () => fail(`Unknown runId: ${runId}`),
          onSome: Effect.succeed,
        }),
      ),
    )

  // The last assistant text of the thread in Amp's cloud, for attempts whose
  // local log has no result.
  const recoverFromCloud = Effect.fnUntraced(
    function* (threadId: string, account: string) {
      const { env } = yield* resolveAccount(account)
      const [stdout, stderr, exitCode] = yield* Effect.scoped(
        Effect.flatMap(
          spawner.spawn(
            ChildProcess.make(
              settings.ampBin,
              ['threads', 'export', threadId],
              {
                env,
                extendEnv: true,
                stdin: 'ignore',
              },
            ),
          ),
          (handle) =>
            Effect.all(
              [
                handle.stdout.pipe(Stream.decodeText, Stream.mkString),
                handle.stderr.pipe(Stream.decodeText, Stream.mkString),
                handle.exitCode,
              ],
              { concurrency: 'unbounded' },
            ),
        ),
      ).pipe(Effect.timeout(CLOUD_EXPORT_TIMEOUT))
      if (exitCode !== 0) {
        const message = Str.trim(stderr)
        return {
          recovered: false,
          error: message === '' ? `amp exited ${exitCode}` : message,
        }
      }
      const exported = yield* decodeExport(stdout)
      const text = Fn.pipe(
        Arr.findLast(
          exported.messages ?? [],
          (message) => message.role === 'assistant',
        ),
        Option.flatMap(({ content }) =>
          Arr.isArray(content)
            ? Option.some(
                Fn.pipe(
                  content,
                  Arr.filter(isText),
                  Arr.map((part) => part.text),
                  Arr.join('\n'),
                ),
              )
            : asString(content),
        ),
      )
      return { recovered: true, lastAssistantText: Option.getOrNull(text) }
    },
    Effect.catch((error) =>
      Effect.succeed({ recovered: false, error: error.message }),
    ),
  )

  // ---- launching

  // Runs `effect` holding the run's lock; while another call holds it, fails
  // instead of waiting. Attempt directories are claimed with an exclusive
  // mkdir, which also stops other pi processes.
  const withRunLock = <A, E, R>(
    runId: string,
    effect: Effect.Effect<A, E, R>,
  ) => {
    const lock = locks.get(runId) ?? Semaphore.makeUnsafe(1)
    locks.set(runId, lock)
    return lock
      .withPermitsIfAvailable(1)(effect)
      .pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => fail(`Run ${runId} is still active.`),
            onSome: Effect.succeed,
          }),
        ),
      )
  }

  const writeExit = Effect.fnUntraced(function* (
    attemptDir: string,
    error: string,
  ) {
    const now = yield* DateTime.now
    const text = yield* Schema.encodeEffect(ExitRecord)({
      exitCode: null,
      cancelled: false,
      error,
      finishedAt: DateTime.formatIso(now),
    })
    yield* writeAtomic(path.join(attemptDir, 'exit.json'), text)
  })

  const launchAttempt = Effect.fnUntraced(function* (options: {
    readonly runId: string
    readonly dir: string
    readonly attempt: number
    readonly args: ReadonlyArray<string>
    readonly prompt: string
    readonly env: Record<string, string | Redacted.Redacted>
    readonly cwd: string
  }) {
    const attempts = path.join(options.dir, 'attempts')
    const attemptDir = path.join(attempts, String(options.attempt))
    yield* fs.makeDirectory(attempts, { recursive: true, mode: 0o700 })
    yield* fs
      .makeDirectory(attemptDir, { mode: 0o700 })
      .pipe(
        Effect.catchReason('PlatformError', 'AlreadyExists', () =>
          fail(`Run ${options.runId} is still active.`),
        ),
      )
    yield* fs.writeFileString(
      path.join(attemptDir, 'prompt.txt'),
      options.prompt,
      { mode: 0o600 },
    )
    // The supervisor runs under the same runtime as pi. A pi binary compiled
    // with Bun acts as plain Bun when BUN_BE_BUN is set.
    const env =
      process.versions.bun === undefined
        ? options.env
        : { ...options.env, BUN_BE_BUN: '1' }
    yield* spawner
      .spawn(
        ChildProcess.make(
          process.execPath,
          [supervisorPath, attemptDir, settings.ampBin, ...options.args],
          {
            cwd: options.cwd,
            env,
            extendEnv: true,
            detached: true,
            stdin: 'ignore',
            stdout: 'ignore',
            stderr: 'ignore',
          },
        ),
      )
      .pipe(
        // An unreferenced child keeps running when the scope closes.
        Effect.flatMap((handle) => handle.unref),
        Effect.asVoid,
        Effect.scoped,
        Effect.tapError((error) =>
          Effect.ignore(writeExit(attemptDir, error.message)),
        ),
      )
    return attemptDir
  })

  const start = Effect.fnUntraced(function* (params: StartParams, cwd: string) {
    const account = yield* resolveAccount(params.account)
    const millis = yield* Clock.currentTimeMillis
    const suffix = yield* Random.nextIntBetween(0, 0xff_ff_ff)
    const runId = `orb_${millis.toString(36)}_${Fn.pipe(suffix.toString(16), Str.padStart(6, '0'))}`
    const project = params.project ?? account.profile.defaultProject
    const visibility = params.visibility ?? account.profile.visibility
    const flags: ReadonlyArray<readonly [string, string | undefined]> = [
      ['--project', project],
      ['--orb-size', params.orbSize],
      ['--model', params.model],
      ['--mode', params.mode],
      ['--effort', params.effort],
      ['--features', params.features],
      ['--visibility', visibility],
      ['--title', params.title],
    ]
    const args = [
      '-ox',
      '--stream-json',
      ...Arr.flatMap(flags, ([flag, value]) =>
        value === undefined ? [] : [flag, value],
      ),
      ...(params.keepUnarchived === true ? ['--no-archive-after-execute'] : []),
      ...Arr.flatMap(params.labels ?? [], (label) => ['--label', label]),
      ...Arr.flatMap(params.attach ?? [], (file) => ['--attach', file]),
    ]

    const dir = path.join(settings.stateRoot, runId)
    const now = yield* DateTime.now
    const meta: RunMeta = {
      runId,
      account: account.name,
      ...(project === undefined ? {} : { project }),
      ...(params.orbSize === undefined ? {} : { orbSize: params.orbSize }),
      ...(params.model === undefined ? {} : { model: params.model }),
      ...(params.mode === undefined ? {} : { mode: params.mode }),
      ...(params.effort === undefined ? {} : { effort: params.effort }),
      ...(visibility === undefined ? {} : { visibility }),
      ...(params.title === undefined ? {} : { title: params.title }),
      startedAt: DateTime.formatIso(now),
    }
    yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 })
    yield* writeMeta(dir, meta)
    knownDirs.set(runId, dir)
    const attemptDir = yield* launchAttempt({
      runId,
      dir,
      attempt: 1,
      args,
      prompt: params.prompt,
      env: account.env,
      cwd,
    })
    return {
      runId,
      account: account.name,
      dir,
      project: project ?? '(inferred)',
      orbSize: params.orbSize ?? '(default)',
      logPath: path.join(attemptDir, 'events.ndjson'),
    }
  })

  const continueRun = (runId: string, prompt: string, cwd: string) =>
    withRunLock(
      runId,
      Effect.gen(function* () {
        const view = yield* inspectKnown(runId)
        if (view.status === 'running') {
          return yield* fail(`Run ${runId} is still active.`)
        }
        if (Option.isNone(view.threadId)) {
          return yield* fail(`Run ${runId} has no Amp threadId yet.`)
        }
        const threadId = view.threadId.value
        const account = yield* resolveAccount(view.meta.account)
        if (view.meta.threadId === undefined) {
          yield* writeMeta(view.dir, { ...view.meta, threadId })
        }
        yield* launchAttempt({
          runId,
          dir: view.dir,
          attempt: view.attempt + 1,
          args: ['threads', 'continue', threadId, '-ox', '--stream-json'],
          prompt,
          env: account.env,
          cwd,
        })
        return {
          runId,
          threadId,
          account: view.meta.account,
          attempt: view.attempt + 1,
          status: 'continuing',
        }
      }),
    )

  // Asks the latest attempt's supervisor to stop amp. Works from any pi
  // process, and never signals a PID that may have been reused.
  const cancel = Effect.fnUntraced(function* (runId: string) {
    const view = yield* inspectKnown(runId)
    if (view.status !== 'running') {
      return yield* fail(`Run ${runId} is not running (${view.status}).`)
    }
    yield* createOnce(path.join(view.attemptDir, 'cancel'))
    return {
      runId,
      threadId: Option.getOrNull(view.threadId),
      attempt: view.attempt,
      status: 'cancelling',
    }
  })

  // ---- reporting

  const describe = Effect.fnUntraced(function* (view: RunView) {
    const cloud =
      view.status === 'lost' && Option.isSome(view.threadId)
        ? yield* Effect.asSome(
            recoverFromCloud(view.threadId.value, view.meta.account),
          )
        : Option.none()
    return {
      runId: view.runId,
      account: view.meta.account,
      project: view.meta.project ?? null,
      orbSize: view.meta.orbSize ?? null,
      threadId: Option.getOrNull(view.threadId),
      attempt: view.attempt,
      status: view.status,
      events: view.events.length,
      lastTools: Arr.takeRight(toolNames(view.events), 5),
      startedAt: view.meta.startedAt,
      finishedAt: Option.getOrNull(
        Option.map(view.exit, (exit) => exit.finishedAt),
      ),
      ...Option.match(cloud, {
        onNone: () => ({}),
        onSome: (cloudRecovery) => ({ cloudRecovery }),
      }),
    }
  })

  const listRunIds = fs.readDirectory(settings.stateRoot).pipe(
    Effect.catchReason('PlatformError', 'NotFound', () => Effect.succeed([])),
    Effect.map((names) =>
      Arr.dedupe([
        ...knownDirs.keys(),
        ...Arr.filter(names, Str.startsWith('orb_')),
      ]),
    ),
  )

  const status = Effect.fnUntraced(function* (runId: string | undefined) {
    if (runId !== undefined) {
      const view = yield* inspectKnown(runId)
      return yield* describe(view)
    }
    const ids = yield* listRunIds
    const views = yield* Effect.forEach(ids, inspect, { concurrency: 8 })
    const known = Arr.getSomes(views)
    const runs = yield* Effect.forEach(Arr.takeRight(known, 20), describe, {
      concurrency: 4,
    })
    return {
      activeCount: Arr.filter(known, (view) => view.status === 'running')
        .length,
      runs,
    }
  })

  const stderrTail = (attemptDir: string) =>
    readText(path.join(attemptDir, 'stderr.log')).pipe(
      Effect.map((text) =>
        Option.map(text, (value) => clip(Str.slice(-4000)(value), 4000)),
      ),
    )

  const result = Effect.fnUntraced(function* (
    runId: string,
    options: {
      readonly includeTools: boolean
      readonly includeStderr: boolean
    },
  ) {
    const view = yield* inspectKnown(runId)
    const local = Option.map(resultText(view.lastResult), (text) => clip(text))
    const cloud =
      Option.isNone(local) &&
      view.status !== 'running' &&
      Option.isSome(view.threadId)
        ? yield* recoverFromCloud(view.threadId.value, view.meta.account)
        : undefined
    const recovered = Fn.pipe(
      Option.fromUndefinedOr(cloud),
      Option.flatMap((recovery) =>
        'lastAssistantText' in recovery
          ? Option.fromNullOr(recovery.lastAssistantText)
          : Option.none(),
      ),
      Option.map((text) => clip(text)),
    )
    const stderr: Option.Option<string> = options.includeStderr
      ? yield* stderrTail(view.attemptDir)
      : Option.none()
    const accounts = yield* loadAccounts
    const baseUrl = Fn.pipe(
      Rec.get(accounts.accounts, view.meta.account),
      Option.flatMap((profile) => Option.fromUndefinedOr(profile.url)),
      Option.getOrElse(() => DEFAULT_URL),
      Str.replace(/\/$/, ''),
    )
    const recoveredFromCloud = Option.isSome(recovered)
    return {
      runId,
      account: view.meta.account,
      threadId: Option.getOrNull(view.threadId),
      url: Option.getOrNull(
        Option.map(view.threadId, (id) => `${baseUrl}/threads/${id}`),
      ),
      attempt: view.attempt,
      status:
        view.status === 'lost' && recoveredFromCloud
          ? 'recovered'
          : view.status,
      isError:
        isError(view.lastResult) ||
        Option.exists(view.exit, (exit) => exit.exitCode !== 0),
      result: Option.getOrNull(Option.orElse(local, () => recovered)),
      numTurns: Option.getOrUndefined(view.lastResult)?.num_turns,
      durationMs: Option.getOrUndefined(view.lastResult)?.duration_ms,
      usage: Option.getOrUndefined(view.lastResult)?.usage,
      permissionDenials: Option.getOrUndefined(view.lastResult)
        ?.permission_denials,
      eventCount: view.events.length,
      recoveredFromCloud,
      ...(options.includeTools ? { tools: toolNames(view.events) } : {}),
      ...Option.match(stderr, {
        onNone: () => ({}),
        onSome: (tail) => ({ stderrTail: tail }),
      }),
    }
  })

  // ---- wakes

  const attemptDirOf = (runId: string, attempt: number) =>
    path.join(runDir(runId), 'attempts', String(attempt))

  // The run's latest attempt, unless its ending was already handled.
  const unhandledAttempt = Effect.fnUntraced(function* (runId: string) {
    const attempt = yield* latestAttempt(runDir(runId))
    if (Option.isNone(attempt)) {
      return attempt
    }
    const handled = yield* fs.exists(
      path.join(attemptDirOf(runId, attempt.value), 'notified'),
    )
    return handled ? Option.none<number>() : attempt
  })

  // Whether `attempt` ended or is no longer the run's latest. Cheaper than
  // inspect: it reads no events.
  const isSettled = Effect.fnUntraced(function* (
    runId: string,
    attempt: number,
  ) {
    const latest = yield* latestAttempt(runDir(runId))
    if (!Option.contains(latest, attempt)) {
      return true
    }
    const attemptDir = attemptDirOf(runId, attempt)
    const ended = yield* fs.exists(path.join(attemptDir, 'exit.json'))
    return ended || !(yield* isAlive(attemptDir))
  })

  // The wake for an attempt that ended, unless it is no longer the run's
  // latest, it was cancelled, or a pi process already handled it. Handling
  // is claimed atomically, so only one caller gets the wake.
  const claimWake = Effect.fnUntraced(function* (
    runId: string,
    attempt: number,
  ) {
    const view = yield* inspect(runId)
    if (
      Option.isNone(view) ||
      view.value.attempt !== attempt ||
      view.value.status === 'running'
    ) {
      return Option.none<WakeItem>()
    }
    const claimed = yield* createOnce(
      path.join(view.value.attemptDir, 'notified'),
    )
    return claimed && view.value.status !== 'cancelled'
      ? Option.some(wakeItem(view.value))
      : Option.none<WakeItem>()
  })

  // Cancels this session's running attempts, as pi does when it closes a
  // session. Supervisors stop amp and record the cancellations.
  const cancelKnown = Effect.forEach(
    knownDirs.keys(),
    (runId) =>
      Effect.gen(function* () {
        const attempt = yield* unhandledAttempt(runId)
        if (
          Option.isSome(attempt) &&
          !(yield* isSettled(runId, attempt.value))
        ) {
          yield* createOnce(
            path.join(attemptDirOf(runId, attempt.value), 'cancel'),
          )
        }
      }).pipe(Effect.ignore),
    { concurrency: 8, discard: true },
  )

  return {
    knownDirs,
    cancelKnown,
    listAccounts,
    start,
    continueRun,
    cancel,
    status,
    result,
    inspect,
    unhandledAttempt,
    isSettled,
    claimWake,
  } as const
})

export class Runs extends Context.Service<Runs>()('@now/pi-ampctl/runs', {
  make,
}) {
  static readonly layer = Layer.effect(this)(this.make)
}
