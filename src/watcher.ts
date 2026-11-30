import type { WakeItem } from './runs.ts'

import * as Arr from 'effect/Array'
import * as Context from 'effect/Context'
import * as Duration from 'effect/Duration'
import * as Effect from 'effect/Effect'
import * as FiberMap from 'effect/FiberMap'
import * as Layer from 'effect/Layer'
import * as Option from 'effect/Option'
import * as Queue from 'effect/Queue'
import * as Schedule from 'effect/Schedule'

import { Runs } from './runs.ts'

const POLL = Duration.millis(500)
const COALESCE = Duration.millis(250)

// Tells the agent that runs finished.
export class Wakes extends Context.Service<
  Wakes,
  {
    readonly deliver: (
      items: Arr.NonEmptyReadonlyArray<WakeItem>,
    ) => Effect.Effect<void>
  }
>()('@now/pi-ampctl/watcher/Wakes') {}

interface Ended {
  readonly runId: string
  readonly attempt: number
}

// Watches this session's runs until their latest attempt ends, then wakes
// the agent. Endings that arrive within 250 ms share one wake. Each ending is
// checked again when the wake goes out, so an attempt that a continue
// replaced in the meantime does not wake anyone. Closing the scope stops
// watching and drops wakes not yet sent.
const make = Effect.gen(function* () {
  const runs = yield* Runs
  const wakes = yield* Wakes
  const watchers = yield* FiberMap.make<string, void, never>()
  const ended = yield* Queue.unbounded<Ended>()

  const claim = ({ runId, attempt }: Ended) =>
    runs
      .claimWake(runId, attempt)
      .pipe(Effect.orElseSucceed(() => Option.none<WakeItem>()))

  yield* Effect.gen(function* () {
    const first = yield* Queue.take(ended)
    yield* Effect.sleep(COALESCE)
    const rest = yield* Queue.clear(ended)
    const claimed = yield* Effect.forEach([first, ...rest], claim, {
      concurrency: 1,
    })
    const items = Arr.getSomes(claimed)
    if (Arr.isArrayNonEmpty(items)) {
      yield* wakes.deliver(items)
    }
  }).pipe(Effect.forever, Effect.forkScoped)

  // Watching a run's new attempt replaces the watcher of its previous one.
  const watch = (runId: string, attempt: number) =>
    FiberMap.run(
      watchers,
      runId,
      runs.isSettled(runId, attempt).pipe(
        // A failed check counts as not settled; the next one may succeed.
        Effect.orElseSucceed(() => false),
        Effect.repeat({
          schedule: Schedule.spaced(POLL),
          until: (settled) => settled,
        }),
        Effect.andThen(Queue.offer(ended, { runId, attempt })),
        Effect.asVoid,
      ),
    ).pipe(Effect.asVoid)

  // Watches each run of this session whose latest attempt is still running
  // or ended without anyone handling it, such as while pi was down.
  const adopt = Effect.forEach(
    runs.knownDirs.keys(),
    (runId) =>
      runs.unhandledAttempt(runId).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => Effect.void,
            onSome: (attempt) => watch(runId, attempt),
          }),
        ),
        Effect.ignore,
      ),
    { concurrency: 8, discard: true },
  )

  return { watch, adopt } as const
})

export class Watcher extends Context.Service<Watcher>()(
  '@now/pi-ampctl/watcher',
  { make },
) {
  static readonly layer = Layer.effect(this)(this.make)
}
