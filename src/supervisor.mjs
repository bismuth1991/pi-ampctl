// @ts-check
// Runs one amp attempt detached from pi, so the attempt keeps going and its
// ending is recorded even when pi crashes or quits.
//
// Usage: supervisor.mjs <attemptDir> <amp> [...args]
//
// Reads prompt.txt from the attempt directory and writes:
// - supervisor.json: its PID; its mtime is refreshed as a heartbeat
// - events.ndjson and stderr.log: amp's stdout and stderr
// - exit.json: how the attempt ended, written once, atomically
//
// Creating a file named `cancel` in the attempt directory, or SIGTERM, stops
// amp and records the attempt as cancelled.
//
// Plain JavaScript because Node refuses to strip TypeScript types under
// node_modules, where pi installs npm packages.
import * as NodeRuntime from '@effect/platform-node/NodeRuntime'
import * as NodeServices from '@effect/platform-node/NodeServices'
import * as DateTime from 'effect/DateTime'
import * as Duration from 'effect/Duration'
import * as Effect from 'effect/Effect'
import * as FileSystem from 'effect/FileSystem'
import * as ChildProcess from 'effect/process/ChildProcess'
import * as ChildProcessSpawner from 'effect/process/ChildProcessSpawner'
import * as Schedule from 'effect/Schedule'
import * as Schema from 'effect/Schema'
import * as Stream from 'effect/Stream'

import { ExitRecord, HEARTBEAT_MS, SupervisorRecord } from './attempt.mjs'

const CANCEL_POLL = Duration.millis(250)

/** @typedef {Omit<typeof ExitRecord.Type, 'finishedAt'>} Outcome */

const [dir = '.', bin = 'amp', ...args] = process.argv.slice(2)

/** @param {string} name */
const file = (name) => `${dir}/${name}`

const writeExit = Effect.fnUntraced(function* (/** @type {Outcome} */ outcome) {
  const fs = yield* FileSystem.FileSystem
  const now = yield* DateTime.now
  const text = yield* Schema.encodeEffect(ExitRecord)({
    ...outcome,
    finishedAt: DateTime.formatIso(now),
  })
  yield* fs.writeFileString(file('exit.json.tmp'), `${text}\n`, { mode: 0o600 })
  yield* fs.rename(file('exit.json.tmp'), file('exit.json'))
}, Effect.uninterruptible)

const heartbeat = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem
  const target = file('supervisor.json')
  const now = yield* DateTime.now
  yield* fs.utimes(target, DateTime.toDate(now), DateTime.toDate(now))
}).pipe(
  Effect.ignore,
  Effect.repeat(Schedule.spaced(Duration.millis(HEARTBEAT_MS))),
)

/** @type {Effect.Effect<Outcome, never, FileSystem.FileSystem | ChildProcessSpawner.ChildProcessSpawner>} */
const runAmp = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
  const prompt = yield* fs.readFileString(file('prompt.txt'))
  const amp = yield* spawner.spawn(
    ChildProcess.make(bin, args, {
      stdin: Stream.make(new TextEncoder().encode(`${prompt}\n`)),
      forceKillAfter: Duration.seconds(1),
    }),
  )
  const [exitCode] = yield* Effect.all(
    [
      // A signal-terminated amp has no exit code.
      amp.exitCode.pipe(
        Effect.map(Number),
        Effect.orElseSucceed(() => null),
      ),
      amp.stdout.pipe(
        Stream.run(fs.sink(file('events.ndjson'), { mode: 0o600 })),
      ),
      amp.stderr.pipe(Stream.run(fs.sink(file('stderr.log'), { mode: 0o600 }))),
    ],
    { concurrency: 'unbounded' },
  )
  return { exitCode, cancelled: false }
}).pipe(
  Effect.scoped,
  Effect.catch((error) =>
    Effect.succeed({ exitCode: null, cancelled: false, error: error.message }),
  ),
)

/** @type {Effect.Effect<Outcome, never, FileSystem.FileSystem>} */
const cancelRequested = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem
  return yield* fs.exists(file('cancel'))
}).pipe(
  Effect.orElseSucceed(() => false),
  Effect.repeat({
    schedule: Schedule.spaced(CANCEL_POLL),
    until: (requested) => requested,
  }),
  Effect.as({ exitCode: null, cancelled: true }),
)

const program = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem
  const record = yield* Schema.encodeEffect(SupervisorRecord)({
    pid: process.pid,
  })
  yield* fs.writeFileString(file('supervisor.json'), `${record}\n`, {
    mode: 0o600,
  })
  yield* Effect.forkScoped(heartbeat)
  // The loser is interrupted. Interrupting runAmp closes its scope, which
  // stops amp's process group: SIGTERM, then SIGKILL a second later.
  const outcome = yield* Effect.raceFirst(runAmp, cancelRequested)
  yield* writeExit(outcome)
}).pipe(
  Effect.scoped,
  // SIGTERM interrupts the program: record a cancellation unless the attempt
  // already ended.
  Effect.onInterrupt(() =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem
      const ended = yield* fs.exists(file('exit.json'))
      if (!ended) {
        yield* writeExit({ exitCode: null, cancelled: true })
      }
    }).pipe(Effect.ignore),
  ),
)

// oxlint-disable-next-line effecttsgo/strict-effect-provide -- entry point
NodeRuntime.runMain(program.pipe(Effect.provide(NodeServices.layer)))
