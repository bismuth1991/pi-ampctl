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
// Only the latest attempt decides a run's status and output paths.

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
  threadId: Schema.optionalKey(Schema.String),
})
type RunMeta = typeof RunMeta.Type
const RunMetaJson = Schema.fromJsonString(RunMeta)
const decodeMeta = Schema.decodeUnknownOption(RunMetaJson)
const decodeExit = Schema.decodeUnknownOption(ExitRecord)
const decodeSupervisor = Schema.decodeUnknownOption(SupervisorRecord)

// The thread ID, from the first line of amp's output that names it. The rest
// of the output is left to the agent to read.
const decodeSession = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ session_id: Schema.String })),
)

// ---------------------------------------------------------------------------
// Views

// How the latest attempt ended, from its exit record alone: `completed` when
// amp exited 0, `error` when it exited otherwise or could not run, or `lost`
// when its supervisor died without a record. Amp's output is not read.
export type RunStatus = 'running' | 'completed' | 'error' | 'cancelled' | 'lost'

export interface RunView {
  readonly runId: string
  readonly dir: string
  readonly meta: RunMeta
  readonly attempt: number
  readonly attemptDir: string
  readonly status: RunStatus
  readonly exit: Option.Option<typeof ExitRecord.Type>
}

export interface WakeItem {
  readonly runId: string
  readonly attempt: number
  readonly threadId: string | null
  readonly status: RunStatus
  readonly exitCode: number | null
  readonly error: string | null
  readonly events: string
  readonly stderr: string
}

const statusOf = (
  exit: Option.Option<typeof ExitRecord.Type>,
  alive: boolean,
): RunStatus =>
  Option.match(exit, {
    onSome: (record): RunStatus => {
      if (record.cancelled) {
        return 'cancelled'
      }
      return record.exitCode === 0 ? 'completed' : 'error'
    },
    onNone: (): RunStatus => (alive ? 'running' : 'lost'),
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
          url: profile.url ?? null,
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
    const alive = Option.isNone(exit) ? yield* isAlive(attemptDir) : false
    return Option.some<RunView>({
      runId,
      dir,
      meta: meta.value,
      attempt: attempt.value,
      attemptDir,
      status: statusOf(exit, alive),
      exit,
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

  // Continues record the thread ID in meta.json; until then it is only in
  // the first attempt's output.
  const threadIdOf = (view: RunView) =>
    view.meta.threadId === undefined
      ? fs.stream(path.join(view.dir, 'attempts', '1', 'events.ndjson')).pipe(
          Stream.decodeText,
          Stream.splitLines,
          Stream.map((line) => decodeSession(line)),
          Stream.filter(Option.isSome),
          Stream.runHead,
          Effect.map((line) =>
            Option.map(Option.flatten(line), (session) => session.session_id),
          ),
          Effect.orElseSucceed(() => Option.none<string>()),
        )
      : Effect.succeedSome(view.meta.threadId)

  // Where the agent reads an attempt's output.
  const outputOf = (view: RunView) => ({
    events: path.join(view.attemptDir, 'events.ndjson'),
    stderr: path.join(view.attemptDir, 'stderr.log'),
  })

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
    yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 })
    yield* writeMeta(dir, { runId, account: account.name })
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
      attempt: 1,
      events: path.join(attemptDir, 'events.ndjson'),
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
        const found = yield* threadIdOf(view)
        if (Option.isNone(found)) {
          return yield* fail(`Run ${runId} has no Amp threadId yet.`)
        }
        const threadId = found.value
        const account = yield* resolveAccount(view.meta.account)
        if (view.meta.threadId === undefined) {
          yield* writeMeta(view.dir, { ...view.meta, threadId })
        }
        // `amp -ox` archives a thread when it finishes, and amp refuses to
        // continue an archived thread.
        const unarchived = yield* spawner
          .exitCode(
            ChildProcess.make(
              settings.ampBin,
              ['threads', 'archive', threadId, '--unarchive'],
              { cwd, env: account.env, extendEnv: true },
            ),
          )
          .pipe(
            Effect.timeout(Duration.seconds(30)),
            Effect.mapError((error) =>
              RunError.make({
                message: `Could not unarchive ${threadId}: ${error.message}`,
              }),
            ),
          )
        if (unarchived !== 0) {
          return yield* fail(
            `Could not unarchive ${threadId}: amp exited ${unarchived}.`,
          )
        }
        const attemptDir = yield* launchAttempt({
          runId,
          dir: view.dir,
          attempt: view.attempt + 1,
          args: ['threads', 'continue', threadId, '-ox', '--stream-json'],
          prompt,
          env: account.env,
          cwd,
        })
        // A run continued from another session now belongs to this one too.
        knownDirs.set(runId, view.dir)
        return {
          runId,
          threadId,
          dir: view.dir,
          attempt: view.attempt + 1,
          events: path.join(attemptDir, 'events.ndjson'),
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
    return { runId, attempt: view.attempt, status: 'cancelling' }
  })

  const status = Effect.fnUntraced(function* (runId: string) {
    const view = yield* inspectKnown(runId)
    const threadId = yield* threadIdOf(view)
    return {
      runId,
      attempt: view.attempt,
      threadId: Option.getOrNull(threadId),
      status: view.status,
      exitCode: Option.getOrNull(
        Option.flatMapNullishOr(view.exit, (exit) => exit.exitCode),
      ),
      error: Option.getOrNull(
        Option.flatMapNullishOr(view.exit, (exit) => exit.error),
      ),
      ...outputOf(view),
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
    if (!claimed || view.value.status === 'cancelled') {
      return Option.none<WakeItem>()
    }
    const ended = yield* status(runId)
    return Option.some<WakeItem>(ended)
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
