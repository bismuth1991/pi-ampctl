import type * as PlatformError from 'effect/PlatformError'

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
import * as Redacted from 'effect/Redacted'
import * as Schema from 'effect/Schema'
import * as Semaphore from 'effect/Semaphore'
import * as Stream from 'effect/Stream'
import * as Str from 'effect/String'

import { ExitRecord, HEARTBEAT_STALE_MS, SupervisorRecord } from './attempt.mjs'

export class RunError extends Schema.TaggedError<
  RunError,
  { readonly brand: unique symbol }
>()('RunError', {
  message: Schema.String,
}) {}

const fail = (message: string) => Effect.fail(RunError.make({ message }))

const AccountProfile = Schema.Struct({
  apiKey: Schema.NonEmptyString,
})

const AccountsFile = Schema.Struct({
  accounts: Schema.Record(Schema.String, AccountProfile),
})
const decodeAccounts = Schema.decodeUnknownEffect(
  Schema.fromJsonString(AccountsFile),
  { onExcessProperty: 'error', errors: 'all' },
)

const ProjectList = Schema.Struct({
  namespace: Schema.String,
  name: Schema.String,
}).pipe(Schema.Array, Schema.fromJsonString)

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

const decodeSession = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ session_id: Schema.String })),
)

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
  cancelRequested: boolean,
): RunStatus =>
  Option.match(exit, {
    onSome: (record): RunStatus => {
      if (record.cancelled) {
        return 'cancelled'
      }
      return record.exitCode === 0 ? 'completed' : 'error'
    },
    onNone: (): RunStatus => {
      if (alive) {
        return 'running'
      }
      return cancelRequested ? 'cancelled' : 'lost'
    },
  })

const absent = <A>(effect: Effect.Effect<A, PlatformError.PlatformError>) =>
  effect.pipe(
    Effect.asSome,
    Effect.catchReason('PlatformError', 'NotFound', () => Effect.succeedNone),
  )

const isPidAlive = (pid: number) =>
  Effect.try({
    try: () => process.kill(pid, 0),
    catch: String,
  }).pipe(
    Effect.as(true),
    Effect.catch((message) => Effect.succeed(Str.includes('EPERM')(message))),
  )

const isGroupAlive = (pgid: number) =>
  Effect.try({
    try: () => process.kill(-pgid, 0),
    catch: String,
  }).pipe(
    Effect.as(true),
    Effect.orElseSucceed(() => false),
  )

export const MODELS = {
  'opus-5.5-medium': ['anthropic/claude-opus-5-5', 'medium'],
  'opus-5.5-high': ['anthropic/claude-opus-5-5', 'high'],
  'haiku-5.5-medium': ['anthropic/claude-haiku-5-5', 'medium'],
  'fable-5.2-high': ['anthropic/claude-fable-5-2', 'high'],
  'gpt-6.1-sol-high': ['openai/gpt-6.1-sol', 'high'],
  'gpt-6-luna-medium': ['openai/gpt-6-luna', 'medium'],
  'gemini-4-neon-high': ['google-vertex/gemini-4-neon', 'high'],
} as const

export type ModelPreset = keyof typeof MODELS

export interface StartParams {
  readonly prompt: string
  readonly account: string
  readonly visibility?:
    | 'private'
    | 'unlisted'
    | 'workspace'
    | 'group'
    | undefined
  readonly project?: string | undefined
  readonly orbSize?: string | undefined
  readonly model?: ModelPreset | undefined
  readonly title?: string | undefined
  readonly attach?: ReadonlyArray<string> | undefined
}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
  const agentDir = yield* Config.String('PI_CODING_AGENT_DIR').pipe(
    Config.withDefault(getAgentDir()),
  )
  const accountsFile = path.join(agentDir, 'ampctl', 'settings.json')
  const stateRoot = path.join(agentDir, 'ampctl', 'runs')
  const supervisorPath = yield* path.fromFileUrl(
    new URL('supervisor.mjs', import.meta.url),
  )

  const knownDirs = new Map<string, string>()
  const locks = new Map<string, Semaphore.Semaphore>()

  const runDir = (runId: string) =>
    knownDirs.get(runId) ?? path.join(stateRoot, runId)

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

  const createOnce = (file: string) =>
    fs.writeFileString(file, '', { flag: 'wx', mode: 0o600 }).pipe(
      Effect.as(true),
      Effect.catchReason('PlatformError', 'AlreadyExists', () =>
        Effect.succeed(false),
      ),
    )

  const loadAccounts = Effect.gen(function* () {
    const file = accountsFile
    const text = yield* readText(file)
    if (Option.isNone(text)) {
      return yield* fail(`No Amp accounts: ${file} does not exist.`)
    }
    return yield* decodeAccounts(text.value).pipe(
      Effect.mapError((error) =>
        RunError.make({ message: `Invalid ${file}: ${error.message}` }),
      ),
    )
  })

  const resolveAccount = Effect.fnUntraced(function* (name: string) {
    const accounts = yield* loadAccounts
    const configured = Rec.keys(accounts.accounts)
    const found = Rec.get(accounts.accounts, name)
    if (Option.isNone(found)) {
      return yield* fail(
        `Unknown Amp account "${name}". Configured: ${Arr.isArrayNonEmpty(configured) ? Arr.join(configured, ', ') : 'none'}.`,
      )
    }
    const env: Record<string, string | Redacted.Redacted> = {
      AMP_API_KEY: Redacted.make(found.value.apiKey),
    }
    return { name, env }
  })

  const ampCli = Effect.fnUntraced(function* (
    env: Record<string, string | Redacted.Redacted>,
    args: ReadonlyArray<string>,
    cwd: string,
  ) {
    const command = `amp ${Arr.join(args, ' ')}`
    const done = yield* Effect.scoped(
      Effect.gen(function* () {
        const handle = yield* spawner.spawn(
          ChildProcess.make('amp', args, {
            cwd,
            env,
            extendEnv: true,
            stdin: 'ignore',
          }),
        )
        const [stdout, stderr, code] = yield* Effect.all(
          [
            handle.stdout.pipe(Stream.decodeText, Stream.mkString),
            handle.stderr.pipe(Stream.decodeText, Stream.mkString),
            handle.exitCode,
          ],
          { concurrency: 3 },
        )
        return { stdout, stderr: Str.trim(stderr), code }
      }),
    ).pipe(
      Effect.timeout(Duration.seconds(30)),
      Effect.mapError((error) =>
        RunError.make({ message: `${command}: ${error.message}` }),
      ),
    )
    if (done.code !== 0) {
      return yield* fail(
        `${command} failed: ${Str.isNonEmpty(done.stderr) ? done.stderr : `exit ${done.code}`}`,
      )
    }
    return done.stdout
  })

  const listProjects = Effect.fnUntraced(function* (name: string, cwd: string) {
    const account = yield* resolveAccount(name)
    const text = yield* ampCli(account.env, ['projects', 'list', '--json'], cwd)
    const projects = yield* Schema.decodeEffect(ProjectList)(text).pipe(
      Effect.mapError((error) =>
        RunError.make({
          message: `Unreadable project list for ${name}: ${error.message}`,
        }),
      ),
    )
    return Arr.map(
      projects,
      (project) => `${project.namespace}/${project.name}`,
    )
  })

  const listAccounts = Effect.fnUntraced(function* (cwd: string) {
    const accounts = yield* loadAccounts
    const listed = yield* Effect.forEach(
      Rec.toEntries(accounts.accounts),
      ([name]) =>
        Effect.map(listProjects(name, cwd), (projects) => ({ name, projects })),
      { concurrency: 4 },
    )
    return { configPath: accountsFile, accounts: listed }
  })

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

  const isSupervisorOf = (pid: number, attemptDir: string) =>
    spawner
      .string(ChildProcess.make('ps', ['-o', 'command=', '-p', String(pid)]))
      .pipe(
        Effect.map(Str.includes(attemptDir)),
        Effect.orElseSucceed(() => true),
      )

  const supervisorOf = (attemptDir: string) =>
    readText(path.join(attemptDir, 'supervisor.json')).pipe(
      Effect.map(Option.flatMap(decodeSupervisor)),
    )

  const isSupervisorAlive = Effect.fnUntraced(function* (
    pid: number,
    attemptDir: string,
  ) {
    if (!(yield* isPidAlive(pid))) {
      return false
    }
    const age = yield* ageMs(path.join(attemptDir, 'supervisor.json'))
    return age < HEARTBEAT_STALE_MS || (yield* isSupervisorOf(pid, attemptDir))
  })

  const isOrphaned = Effect.fnUntraced(function* (supervisorPid: number) {
    if (yield* isPidAlive(supervisorPid)) {
      return false
    }
    return yield* isGroupAlive(supervisorPid)
  })

  const isAlive = Effect.fnUntraced(function* (attemptDir: string) {
    const supervisor = yield* supervisorOf(attemptDir)
    if (Option.isNone(supervisor)) {
      const age = yield* ageMs(attemptDir)
      return age < HEARTBEAT_STALE_MS
    }
    const { pid } = supervisor.value
    if (yield* isSupervisorAlive(pid, attemptDir)) {
      return true
    }
    return yield* isOrphaned(pid)
  })

  const requestCancel = Effect.fnUntraced(function* (attemptDir: string) {
    yield* createOnce(path.join(attemptDir, 'cancel'))
    const supervisor = yield* supervisorOf(attemptDir)
    if (
      Option.isSome(supervisor) &&
      (yield* isOrphaned(supervisor.value.pid))
    ) {
      yield* Effect.try({
        try: () => process.kill(-supervisor.value.pid, 'SIGTERM'),
        catch: String,
      }).pipe(Effect.ignore)
    }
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
    const cancelRequested =
      Option.isNone(exit) && !alive
        ? yield* fs.exists(path.join(attemptDir, 'cancel'))
        : false
    return Option.some<RunView>({
      runId,
      dir,
      meta: meta.value,
      attempt: attempt.value,
      attemptDir,
      status: statusOf(exit, alive, cancelRequested),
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

  const outputOf = (view: RunView) => ({
    events: path.join(view.attemptDir, 'events.ndjson'),
    stderr: path.join(view.attemptDir, 'stderr.log'),
  })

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
    readonly sender: string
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
    yield* fs.writeFileString(path.join(attemptDir, 'sender'), options.sender, {
      mode: 0o600,
    })
    yield* fs.writeFileString(
      path.join(attemptDir, 'prompt.txt'),
      options.prompt,
      { mode: 0o600 },
    )
    const env =
      process.versions.bun === undefined
        ? options.env
        : { ...options.env, BUN_BE_BUN: '1' }
    yield* spawner
      .spawn(
        ChildProcess.make(
          process.execPath,
          [supervisorPath, attemptDir, 'amp', ...options.args],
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
        Effect.flatMap((handle) => handle.unref),
        Effect.asVoid,
        Effect.scoped,
        Effect.tapError((error) =>
          Effect.ignore(writeExit(attemptDir, error.message)),
        ),
      )
    return attemptDir
  })

  const start = Effect.fnUntraced(function* (
    params: StartParams,
    cwd: string,
    sender: string,
  ) {
    const account = yield* resolveAccount(params.account)
    const project = params.project
    if (project !== undefined) {
      yield* ampCli(account.env, ['projects', 'get', project, '--json'], cwd)
    }
    const millis = yield* Clock.currentTimeMillis
    const suffix = yield* Random.nextIntBetween(0, 0xff_ff_ff)
    const runId = `orb_${millis.toString(36)}_${Fn.pipe(suffix.toString(16), Str.padStart(6, '0'))}`
    const [model, effort] = MODELS[params.model ?? 'opus-5.5-medium']
    const flags: ReadonlyArray<readonly [string, string | undefined]> = [
      ['--project', project],
      ['--orb-size', params.orbSize],
      ['--model', model],
      ['--effort', effort],
      ['--visibility', params.visibility],
      ['--title', params.title],
    ]
    const args = [
      '-ox',
      '--stream-json',
      ...Arr.flatMap(flags, ([flag, value]) =>
        value === undefined ? [] : [flag, value],
      ),
      ...Arr.flatMap(params.attach ?? [], (file) => ['--attach', file]),
    ]

    const dir = path.join(stateRoot, runId)
    yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 })
    yield* writeMeta(dir, {
      runId,
      account: account.name,
    })
    knownDirs.set(runId, dir)
    const attemptDir = yield* launchAttempt({
      runId,
      dir,
      attempt: 1,
      args,
      prompt: params.prompt,
      env: account.env,
      cwd,
      sender,
    })
    return {
      runId,
      account: account.name,
      dir,
      attempt: 1,
      events: path.join(attemptDir, 'events.ndjson'),
    }
  })

  const continueRun = (
    runId: string,
    prompt: string,
    cwd: string,
    sender: string,
  ) =>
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
        yield* ampCli(
          account.env,
          ['threads', 'archive', threadId, '--unarchive'],
          cwd,
        )
        const attemptDir = yield* launchAttempt({
          runId,
          dir: view.dir,
          attempt: view.attempt + 1,
          args: ['threads', 'continue', threadId, '-ox', '--stream-json'],
          prompt,
          env: account.env,
          cwd,
          sender,
        })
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

  const cancel = Effect.fnUntraced(function* (runId: string) {
    const view = yield* inspectKnown(runId)
    if (view.status !== 'running') {
      return yield* fail(`Run ${runId} is not running (${view.status}).`)
    }
    yield* requestCancel(view.attemptDir)
    return { runId, attempt: view.attempt, status: 'cancelling' }
  })

  const describe = Effect.fnUntraced(function* (view: RunView) {
    const { runId } = view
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

  const status = (runId: string) =>
    Effect.flatMap(inspectKnown(runId), describe)

  const attemptDirOf = (runId: string, attempt: number) =>
    path.join(runDir(runId), 'attempts', String(attempt))

  const unhandledAttempt = Effect.fnUntraced(function* (
    runId: string,
    sender: string,
  ) {
    const attempt = yield* latestAttempt(runDir(runId))
    if (Option.isNone(attempt)) {
      return attempt
    }
    const attemptDir = attemptDirOf(runId, attempt.value)
    const handled = yield* fs.exists(path.join(attemptDir, 'notified'))
    const sentBy = yield* readText(path.join(attemptDir, 'sender'))
    return handled || !Option.contains(sentBy, sender)
      ? Option.none<number>()
      : attempt
  })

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
    const ended = yield* describe(view.value)
    return Option.some<WakeItem>(ended)
  })

  const cancelKnown = (sender: string) =>
    Effect.forEach(
      knownDirs.keys(),
      (runId) =>
        Effect.gen(function* () {
          const attempt = yield* unhandledAttempt(runId, sender)
          if (
            Option.isSome(attempt) &&
            !(yield* isSettled(runId, attempt.value))
          ) {
            yield* requestCancel(attemptDirOf(runId, attempt.value))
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
