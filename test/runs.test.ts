import type { StartParams } from '../src/runs.ts'
import type * as Scope from 'effect/Scope'

import * as NodeServices from '@effect/platform-node/NodeServices'
import { assert, describe, it } from '@effect/vitest'
import * as Arr from 'effect/Array'
import * as ConfigProvider from 'effect/ConfigProvider'
import * as Duration from 'effect/Duration'
import * as Effect from 'effect/Effect'
import * as FileSystem from 'effect/FileSystem'
import * as Option from 'effect/Option'
import * as ChildProcess from 'effect/process/ChildProcess'
import * as ChildProcessSpawner from 'effect/process/ChildProcessSpawner'
import * as Queue from 'effect/Queue'
import * as Ref from 'effect/Ref'
import * as Schedule from 'effect/Schedule'
import * as Schema from 'effect/Schema'
import * as Stream from 'effect/Stream'
import * as Str from 'effect/String'

import { SupervisorRecord } from '../src/attempt.mjs'
import { Runs } from '../src/runs.ts'

const FIXTURES = `${import.meta.dirname}/fixtures`

const Wake = Schema.Struct({
  runId: Schema.String,
  attempt: Schema.Int,
  status: Schema.String,
  events: Schema.String,
})

const Alive = Schema.Struct({
  args: Schema.Array(Schema.String),
  key: Schema.String,
})

const Reply = Schema.Struct({
  isError: Schema.Boolean,
  details: Schema.Record(Schema.String, Schema.Unknown),
})
type Reply = typeof Reply.Type

const HostMessage = Schema.Union([
  Schema.Struct({ ready: Schema.Boolean }),
  Schema.Struct({ wake: Wake.pipe(Schema.Array) }),
  Schema.Struct({ reply: Reply }),
])
const decodeMessage = Schema.decodeUnknownEffect(
  Schema.fromJsonString(HostMessage),
)
const encodeCommand = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))

const waitUntil = <E, R>(check: Effect.Effect<boolean, E, R>) =>
  check.pipe(
    Effect.repeat({
      schedule: Schedule.spaced(Duration.millis(20)),
      until: (done) => done,
    }),
    Effect.timeout(Duration.seconds(15)),
  )

const readOutput = Effect.fnUntraced(function* (file: string) {
  const fs = yield* FileSystem.FileSystem
  return yield* fs.readFileString(file)
})

const ME = { account: 'me', model: 'haiku-5.5-medium' } as const

const ACCOUNTS = {
  accounts: {
    me: {
      apiKey: 'personal-key',
    },
    ci: {
      apiKey: 'ws-key',
    },
  },
}

const makeWorld = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem
  const root = yield* fs.makeTempDirectoryScoped()
  const ampDir = `${root}/amp`
  yield* fs.makeDirectory(ampDir)
  yield* fs.makeDirectory(`${root}/ampctl`)
  const accountsFile = `${root}/ampctl/settings.json`
  const writeAccounts = (accounts: unknown) =>
    encodeCommand(accounts).pipe(
      Effect.flatMap((text) => fs.writeFileString(accountsFile, text)),
    )
  yield* writeAccounts(ACCOUNTS)
  const env = {
    PI_CODING_AGENT_DIR: root,
    FAKE_AMP_DIR: ampDir,
    PI_SESSION_FILE: `${root}/session.json`,
  }

  const amps = fs
    .readDirectory(ampDir)
    .pipe(
      Effect.map((names) =>
        Arr.flatMap(names, (name) =>
          Str.startsWith('alive-')(name) ? [Number(Str.slice(6)(name))] : [],
        ),
      ),
    )
  const release = (pid: number) =>
    fs.writeFileString(`${ampDir}/release-${pid}`, '')

  const supervisors = fs
    .readDirectory(`${root}/ampctl/runs`, { recursive: true })
    .pipe(
      Effect.map(Arr.filter(Str.endsWith('supervisor.json'))),
      Effect.flatMap(
        Effect.forEach(
          (file) =>
            fs
              .readFileString(`${root}/ampctl/runs/${file}`)
              .pipe(
                Effect.flatMap(Schema.decodeUnknownEffect(SupervisorRecord)),
              ),
          { concurrency: 1 },
        ),
      ),
      Effect.map(Arr.map((record) => record.pid)),
    )
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      const pids = [...(yield* supervisors), ...(yield* amps)]
      for (const pid of pids) {
        yield* Effect.try({
          try: () => process.kill(pid, 'SIGKILL'),
          catch: String,
        }).pipe(Effect.ignore)
      }
    }).pipe(Effect.ignore),
  )

  const waitForAmps = (count: number) =>
    waitUntil(Effect.map(amps, (pids) => pids.length === count)).pipe(
      Effect.andThen(amps),
    )

  return {
    env,
    ampDir,
    accountsFile,
    amps,
    release,
    waitForAmps,
    writeAccounts,
  } as const
})
type World = Effect.Success<typeof makeWorld>

const openPi = Effect.fnUntraced(function* (world: World, session = 'main') {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
  const input = yield* Queue.unbounded<Uint8Array>()
  const replies = yield* Queue.unbounded<Reply>()
  const ready = yield* Queue.unbounded<boolean>()
  const wakes = yield* Ref.make<ReadonlyArray<typeof Wake.Type>>([])
  const handle = yield* spawner.spawn(
    ChildProcess.make(process.execPath, [`${FIXTURES}/pi-host.mjs`], {
      env: {
        ...world.env,
        PI_SESSION_FILE: `${world.env.PI_SESSION_FILE}.${session}`,
      },
      extendEnv: true,
      stdin: Stream.fromQueue(input),
      forceKillAfter: Duration.seconds(1),
    }),
  )
  yield* handle.stdout.pipe(
    Stream.decodeText,
    Stream.splitLines,
    Stream.mapEffect((line) => decodeMessage(line)),
    Stream.runForEach((message) => {
      if ('reply' in message) {
        return Queue.offer(replies, message.reply)
      }
      if ('wake' in message) {
        return Ref.update(wakes, Arr.appendAll(message.wake))
      }
      return Queue.offer(ready, true)
    }),
    Effect.forkScoped,
  )
  yield* Queue.take(ready)

  const send = Effect.fnUntraced(function* (command: unknown) {
    const line = yield* encodeCommand(command)
    yield* Queue.offer(input, new TextEncoder().encode(`${line}\n`))
    return yield* Queue.take(replies)
  })
  const call = (tool: string, params: Record<string, unknown>) =>
    send({ cmd: 'call', tool, params })

  return {
    call,
    wakes: Ref.get(wakes),
    quit: send({ cmd: 'quit' }),
    crash: handle.kill({ killSignal: 'SIGKILL' }),
  } as const
})

const live = <A, E>(
  effect: Effect.Effect<A, E, NodeServices.NodeServices | Scope.Scope>,
) =>
  effect.pipe(
    Effect.scoped,
    // @effect-diagnostics-next-line strictEffectProvide:off
    Effect.provide(NodeServices.layer),
  )

const statusOf = (
  pi: Effect.Success<ReturnType<typeof openPi>>,
  runId: string,
) =>
  pi
    .call('amp_orb_status', { runId })
    .pipe(Effect.map((reply) => reply.details['status']))

const threadKnown = (
  pi: Effect.Success<ReturnType<typeof openPi>>,
  runId: string,
) =>
  pi
    .call('amp_orb_status', { runId })
    .pipe(Effect.map((reply) => reply.details['threadId'] !== null))

describe('runs across pi restarts', () => {
  it.live(
    'cancels, and refuses to continue, a run that outlived a pi crash',
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld
        const before = yield* openPi(world)
        const started = yield* before.call('amp_orb_start', {
          prompt: 'first',
          ...ME,
        })
        const runId = String(started.details['runId'])
        yield* world.waitForAmps(1)
        yield* before.crash

        const after = yield* openPi(world)
        const status = yield* statusOf(after, runId)
        assert.strictEqual(status, 'running')
        const continued = yield* after.call('amp_orb_continue', {
          runId,
          prompt: 'again',
        })
        assert.isTrue(continued.isError)
        const amps = yield* world.amps
        assert.lengthOf(amps, 1)

        const cancelled = yield* after.call('amp_orb_cancel', { runId })
        assert.isFalse(cancelled.isError, String(cancelled.details['error']))
        yield* world.waitForAmps(0)
        yield* waitUntil(
          Effect.map(
            statusOf(after, runId),
            (status) => status === 'cancelled',
          ),
        )
      }).pipe(live),
  )

  it.live(
    'wakes the next session, once, for a run that ended while pi was down',
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld
        const before = yield* openPi(world)
        const started = yield* before.call('amp_orb_start', {
          prompt: 'first',
          ...ME,
        })
        const runId = String(started.details['runId'])
        const [pid] = yield* world.waitForAmps(1)
        yield* before.crash
        yield* world.release(pid ?? 0)
        yield* world.waitForAmps(0)

        const after = yield* openPi(world)
        yield* waitUntil(Effect.map(after.wakes, Arr.isReadonlyArrayNonEmpty))
        const wakes = yield* after.wakes
        assert.deepStrictEqual(
          Arr.map(wakes, (wake) => [wake.runId, wake.status]),
          [[runId, 'completed']],
        )
        const output = yield* readOutput(wakes[0]?.events ?? '')
        assert.include(output, 'answer to: first')

        const later = yield* openPi(world)
        yield* Effect.sleep(Duration.seconds(1.5))
        const laterWakes = yield* later.wakes
        assert.lengthOf(laterWakes, 0)
      }).pipe(live),
  )

  it.live('keeps a run continued from another session in that session', () =>
    Effect.gen(function* () {
      const world = yield* makeWorld
      const first = yield* openPi(world)
      const started = yield* first.call('amp_orb_start', {
        prompt: 'first',
        ...ME,
      })
      const runId = String(started.details['runId'])
      const [one] = yield* world.waitForAmps(1)
      yield* world.release(one ?? 0)
      yield* waitUntil(Effect.map(first.wakes, Arr.isReadonlyArrayNonEmpty))
      yield* first.quit

      const other = yield* openPi(world, 'other')
      yield* other.call('amp_orb_continue', { runId, prompt: 'go on' })
      const [two] = yield* world.waitForAmps(1)
      yield* other.crash
      const reopened = yield* openPi(world, 'other')
      yield* world.release(two ?? 0)
      yield* waitUntil(Effect.map(reopened.wakes, Arr.isReadonlyArrayNonEmpty))
      const wakes = yield* reopened.wakes
      assert.deepStrictEqual(
        Arr.map(wakes, (wake) => [wake.runId, wake.attempt]),
        [[runId, 2]],
      )

      yield* reopened.call('amp_orb_continue', { runId, prompt: 'more' })
      yield* world.waitForAmps(1)
      yield* reopened.quit
      yield* world.waitForAmps(0)
      const last = yield* openPi(world, 'other')
      const status = yield* statusOf(last, runId)
      assert.strictEqual(status, 'cancelled')
    }).pipe(live),
  )

  it.live(
    'leaves an attempt another session sent alone on quit, and wakes only that session',
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld
        const a = yield* openPi(world, 'a')
        const started = yield* a.call('amp_orb_start', {
          prompt: 'first',
          ...ME,
        })
        const runId = String(started.details['runId'])
        yield* world.waitForAmps(1)
        yield* waitUntil(threadKnown(a, runId))
        yield* a.call('amp_orb_cancel', { runId })
        yield* world.waitForAmps(0)
        yield* waitUntil(
          Effect.map(statusOf(a, runId), (status) => status === 'cancelled'),
        )

        const b = yield* openPi(world, 'b')
        yield* b.call('amp_orb_continue', { runId, prompt: 'go on' })
        const [two] = yield* world.waitForAmps(1)
        yield* a.quit
        yield* Effect.sleep(Duration.seconds(1))
        const stillRunning = yield* world.amps
        assert.lengthOf(stillRunning, 1)

        yield* b.crash
        const reopenedA = yield* openPi(world, 'a')
        yield* world.release(two ?? 0)
        yield* world.waitForAmps(0)
        yield* Effect.sleep(Duration.seconds(1.5))
        const stolen = yield* reopenedA.wakes
        assert.lengthOf(stolen, 0)

        const reopenedB = yield* openPi(world, 'b')
        yield* waitUntil(
          Effect.map(reopenedB.wakes, Arr.isReadonlyArrayNonEmpty),
        )
        const wakes = yield* reopenedB.wakes
        assert.deepStrictEqual(
          Arr.map(wakes, (wake) => [wake.runId, wake.attempt, wake.status]),
          [[runId, 2, 'completed']],
        )
      }).pipe(live),
  )

  it.live(
    'still reports, blocks, and cancels amp after its supervisor dies',
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld
        const pi = yield* openPi(world)
        const started = yield* pi.call('amp_orb_start', {
          prompt: 'first',
          ...ME,
        })
        const runId = String(started.details['runId'])
        const record = `${String(started.details['dir'])}/attempts/1/supervisor.json`
        yield* world.waitForAmps(1)
        const fs = yield* FileSystem.FileSystem
        const supervisor = yield* fs
          .readFileString(record)
          .pipe(Effect.flatMap(Schema.decodeUnknownEffect(SupervisorRecord)))
        yield* Effect.try({
          try: () => process.kill(supervisor.pid, 'SIGKILL'),
          catch: String,
        })
        yield* waitUntil(
          Effect.try({
            try: () => process.kill(supervisor.pid, 0),
            catch: String,
          }).pipe(
            Effect.as(false),
            Effect.orElseSucceed(() => true),
          ),
        )

        const status = yield* statusOf(pi, runId)
        assert.strictEqual(status, 'running')
        const continued = yield* pi.call('amp_orb_continue', {
          runId,
          prompt: 'again',
        })
        assert.isTrue(continued.isError)
        const amps = yield* world.amps
        assert.lengthOf(amps, 1)

        const cancelled = yield* pi.call('amp_orb_cancel', { runId })
        assert.isFalse(cancelled.isError, String(cancelled.details['error']))
        yield* world.waitForAmps(0)
        yield* waitUntil(
          Effect.map(statusOf(pi, runId), (status) => status === 'cancelled'),
        )
      }).pipe(live),
  )

  it.live(
    "reports a continue stopped by quitting pi as cancelled, not the first prompt's answer",
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld
        const before = yield* openPi(world)
        const started = yield* before.call('amp_orb_start', {
          prompt: 'first',
          ...ME,
        })
        const runId = String(started.details['runId'])
        const [first] = yield* world.waitForAmps(1)
        yield* world.release(first ?? 0)
        yield* waitUntil(Effect.map(before.wakes, Arr.isReadonlyArrayNonEmpty))
        yield* before.call('amp_orb_continue', { runId, prompt: 'go on' })
        yield* world.waitForAmps(1)
        yield* before.quit
        yield* world.waitForAmps(0)

        const after = yield* openPi(world)
        yield* waitUntil(
          Effect.map(
            statusOf(after, runId),
            (status) => status === 'cancelled',
          ),
        )
        const status = yield* after.call('amp_orb_status', { runId })
        assert.strictEqual(status.details['attempt'], 2)
        const output = yield* readOutput(String(status.details['events']))
        assert.notInclude(output, 'answer to: first')
      }).pipe(live),
  )
})

describe('wakes', () => {
  it.live(
    'describes the claimed attempt even if a continue lands mid-claim',
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld
        const base = yield* FileSystem.FileSystem
        const onClaim = yield* Ref.make<Effect.Effect<void>>(Effect.void)
        const hooked: FileSystem.FileSystem = {
          ...base,
          writeFileString: (file, data, options) =>
            base
              .writeFileString(file, data, options)
              .pipe(
                Effect.tap(() =>
                  Str.endsWith('/attempts/1/notified')(file)
                    ? onClaim.pipe(Ref.get, Effect.flatten)
                    : Effect.void,
                ),
              ),
        }
        const runs = yield* Runs.make.pipe(
          Effect.provideService(
            ConfigProvider.ConfigProvider,
            ConfigProvider.fromUnknown(world.env),
          ),
          Effect.provideService(FileSystem.FileSystem, hooked),
        )
        const { runId } = yield* runs.start(
          { prompt: 'first', ...ME },
          world.ampDir,
          'main',
        )
        const [first] = yield* world.waitForAmps(1)
        yield* world.release(first ?? 0)
        yield* waitUntil(runs.isSettled(runId, 1))
        yield* Ref.set(
          onClaim,
          runs
            .continueRun(runId, 'go on', world.ampDir, 'main')
            .pipe(Effect.asVoid, Effect.orDie),
        )

        const wake = yield* runs.claimWake(runId, 1)
        yield* world.waitForAmps(1)
        assert.deepStrictEqual(
          Option.map(wake, (item) => [item.attempt, item.status]),
          Option.some([1, 'completed']),
        )
        const output = yield* readOutput(
          Option.match(wake, {
            onNone: () => '',
            onSome: (item) => item.events,
          }),
        )
        assert.include(output, 'answer to: first')
      }).pipe(live),
  )

  it.live('never claims a wake for an attempt that a continue replaced', () =>
    Effect.gen(function* () {
      const world = yield* makeWorld
      const runs = yield* Runs.make.pipe(
        Effect.provideService(
          ConfigProvider.ConfigProvider,
          ConfigProvider.fromUnknown(world.env),
        ),
      )
      const { runId } = yield* runs.start(
        { prompt: 'first', ...ME },
        world.ampDir,
        'main',
      )
      const [first] = yield* world.waitForAmps(1)
      yield* world.release(first ?? 0)
      yield* waitUntil(runs.isSettled(runId, 1))

      yield* runs.continueRun(runId, 'go on', world.ampDir, 'main')
      const [second] = yield* world.waitForAmps(1)
      const stale = yield* runs.claimWake(runId, 1)
      assert.isTrue(Option.isNone(stale))

      yield* world.release(second ?? 0)
      yield* waitUntil(runs.isSettled(runId, 2))
      const wake = yield* runs.claimWake(runId, 2)
      assert.deepStrictEqual(
        Option.map(wake, (item) => [item.attempt, item.status]),
        Option.some([2, 'completed']),
      )
      const output = yield* readOutput(
        Option.match(wake, { onNone: () => '', onSome: (item) => item.events }),
      )
      assert.include(output, 'answer to: go on')
      const again = yield* runs.claimWake(runId, 2)
      assert.isTrue(Option.isNone(again))
    }).pipe(live),
  )

  it.live('runs amp as the chosen account, and rejects bad config', () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem
      const world = yield* makeWorld
      const runs = yield* Runs.make.pipe(
        Effect.provideService(
          ConfigProvider.ConfigProvider,
          ConfigProvider.fromUnknown(world.env),
        ),
      )
      const launched = Effect.fnUntraced(function* (
        params: Omit<StartParams, 'prompt'>,
      ) {
        yield* runs.start({ prompt: 'go', ...params }, world.ampDir, 'main')
        const [pid] = yield* world.waitForAmps(1)
        const alive = yield* fs.readFileString(`${world.ampDir}/alive-${pid}`)
        yield* world.release(pid ?? 0)
        yield* world.waitForAmps(0)
        const seen = yield* Schema.decodeEffect(Schema.fromJsonString(Alive))(
          alive,
        )
        return { key: seen.key, args: Arr.join(seen.args, ' ') }
      })
      const rejects = Effect.fnUntraced(function* (
        params: Omit<StartParams, 'prompt'>,
        expected: string,
      ) {
        const error = yield* runs
          .start({ prompt: 'go', ...params }, world.ampDir, 'main')
          .pipe(Effect.flip)
        assert.include(error.message, expected)
      })

      const mine = yield* launched({
        ...ME,
        project: 'me/notes',
        visibility: 'unlisted',
      })
      assert.strictEqual(mine.key, 'personal-key')
      assert.include(mine.args, '--project me/notes')
      assert.include(mine.args, '--visibility unlisted')
      assert.include(
        mine.args,
        '--model anthropic/claude-haiku-5-5 --effort medium',
      )

      const ci = yield* launched({
        account: 'ci',
        model: 'gpt-6.1-sol-high',
        project: 'team/app',
      })
      assert.strictEqual(ci.key, 'ws-key')
      assert.include(ci.args, '--project team/app')
      assert.notInclude(ci.args, '--visibility')
      assert.include(ci.args, '--model openai/gpt-6.1-sol --effort high')

      const fallback = yield* launched({ account: 'ci', project: 'team/app' })
      assert.include(
        fallback.args,
        '--model anthropic/claude-opus-5-5 --effort medium',
      )

      yield* rejects(
        { ...ME, project: 'team/app' },
        'amp projects get team/app --json failed: Error: No accessible Amp project matches "team/app"',
      )
      const listed = yield* runs.listAccounts(world.ampDir)
      assert.deepStrictEqual(listed.accounts, [
        { name: 'me', projects: ['me/notes'] },
        { name: 'ci', projects: ['team/app'] },
      ])

      yield* world.writeAccounts({
        accounts: { default: { apiKey: 'k' }, me: { apiKey: 'k' } },
      })
      yield* rejects({ ...ME, account: 'you' }, 'Unknown Amp account "you"')

      for (const bad of [
        { accounts: { me: { apiKey: '' } } },
        { accounts: { me: {} } },
        { accounts: { me: { personal: { apiKey: 'k' } } } },
        { accounts: { me: { apiKey: 'k', projects: ['me/notes'] } } },
        { accounts: { me: { apiKey: 'k', url: 'https://ampcode.com' } } },
        { default: 'me', accounts: { me: { apiKey: 'k' } } },
      ]) {
        yield* world.writeAccounts(bad)
        yield* rejects(ME, 'Invalid')
      }
      yield* fs.remove(world.accountsFile)
      yield* rejects(ME, 'does not exist')
      const leftover = yield* world.amps
      assert.deepStrictEqual(leftover, [])
    }).pipe(live),
  )
})
