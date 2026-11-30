import type { WakeItem } from './runs.ts'
import type {
  ExtensionAPI,
  ExtensionContext,
} from '@earendil-works/pi-coding-agent'

import * as NodeServices from '@effect/platform-node/NodeServices'
import * as Arr from 'effect/Array'
import * as Effect from 'effect/Effect'
import * as Layer from 'effect/Layer'
import * as ManagedRuntime from 'effect/ManagedRuntime'
import * as Schema from 'effect/Schema'
import { Type } from 'typebox'

import { Runs } from './runs.ts'
import { Wakes, Watcher } from './watcher.ts'

const ENTRY_TYPE = 'amp-orb-run'
const isRunEntry = Schema.is(
  Schema.Struct({ runId: Schema.String, dir: Schema.String }),
)

const toJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))

const ok = (data: unknown) =>
  Effect.map(toJson(data), (text) => ({
    content: [{ type: 'text' as const, text }],
    details: data,
  }))

const err = (message: string) => ({
  content: [{ type: 'text' as const, text: message }],
  details: { error: message },
  isError: true,
})

const wakeLine = (item: WakeItem) =>
  `- ${item.runId} attempt ${item.attempt}: ${item.status}${item.error === null ? '' : ` (${item.error})`}\n  output: ${item.events}\n  stderr: ${item.stderr}`

export default function ampOrbExtension(pi: ExtensionAPI): void {
  let closing = false
  let session = ''

  const deliver = (items: Arr.NonEmptyReadonlyArray<WakeItem>) =>
    Effect.sync(() => {
      if (closing) {
        return
      }
      pi.sendMessage(
        {
          customType: 'amp-orb-done',
          content: `Amp Orb run(s) finished:\n${Arr.join(Arr.map(items, wakeLine), '\n')}\nThe output is amp's stream JSON, one event per line; the final answer is the last line with type "result".`,
          display: true,
          details: { runs: items },
        },
        { triggerTurn: true, deliverAs: 'followUp' },
      )
    })

  const layer = Watcher.layer.pipe(
    Layer.provideMerge(Runs.layer),
    Layer.provide(Layer.succeed(Wakes)({ deliver })),
    Layer.provide(NodeServices.layer),
  )

  let runtime: ManagedRuntime.ManagedRuntime<Runs | Watcher, unknown> | null =
    null
  const getRuntime = () => {
    runtime ??= ManagedRuntime.make(layer)
    return runtime
  }

  const run = <A, E extends { readonly message: string }>(
    effect: Effect.Effect<A, E, Runs | Watcher>,
    signal?: AbortSignal,
  ) =>
    getRuntime().runPromise(
      effect.pipe(
        Effect.flatMap(ok),
        Effect.catch((error) => Effect.succeed(err(error.message))),
      ),
      { signal },
    )

  pi.on('session_start', (_event, ctx: ExtensionContext) => {
    closing = false
    session = ctx.sessionManager.getSessionId()
    const entries = Arr.flatMap(ctx.sessionManager.getEntries(), (entry) =>
      entry.type === 'custom' &&
      entry.customType === ENTRY_TYPE &&
      isRunEntry(entry.data)
        ? [entry.data]
        : [],
    )
    return getRuntime().runPromise(
      Effect.gen(function* () {
        const runs = yield* Runs
        for (const entry of entries) {
          runs.knownDirs.set(entry.runId, entry.dir)
        }
        const watcher = yield* Watcher
        yield* watcher.adopt(session)
      }),
    )
  })

  pi.on('session_shutdown', () => {
    closing = true
    const current = runtime
    runtime = null
    if (current === null) {
      return Promise.resolve()
    }
    return current
      .runPromise(
        Effect.gen(function* () {
          const runs = yield* Runs
          yield* runs.cancelKnown(session)
        }),
      )
      .finally(() => current.dispose())
  })

  pi.registerTool({
    name: 'amp_orb_accounts',
    label: 'Amp Orb Accounts',
    description:
      "List the Amp accounts in ~/.pi/agent/ampctl/settings.json and the projects each account's key can access (from `amp projects list`).",
    parameters: Type.Object({}),
    execute: (_id, _params, signal, _onUpdate, ctx) =>
      run(
        Effect.gen(function* () {
          const runs = yield* Runs
          return yield* runs.listAccounts(ctx.cwd)
        }),
        signal,
      ),
  })

  pi.registerTool({
    name: 'amp_orb_start',
    label: 'Start Amp Orb',
    description:
      'Launch an Amp Orb subagent in the background. Amp writes its stream JSON to the returned events file, and you are woken with the file path when it finishes.',
    promptGuidelines: [
      'Do not poll amp_orb_status in a loop after starting Orbs; continue other work and wait for the amp-orb-done wakeup.',
    ],
    parameters: Type.Object({
      prompt: Type.String({ description: 'Task prompt for the Amp Orb.' }),
      account: Type.String({
        description:
          'Account name from ampctl/settings.json (see amp_orb_accounts).',
      }),
      visibility: Type.Optional(
        Type.Union(
          [
            Type.Literal('private'),
            Type.Literal('unlisted'),
            Type.Literal('workspace'),
            Type.Literal('group'),
          ],
          { description: "Thread visibility. Omit to use Amp's default." },
        ),
      ),
      project: Type.Optional(
        Type.String({
          description:
            "Amp project (namespace/name or repository URL) the chosen account's key can access; checked with `amp projects get` before starting. Omit to run without a project.",
        }),
      ),
      orbSize: Type.Optional(
        Type.Union([
          Type.Literal('a1.tiny'),
          Type.Literal('a1.small'),
          Type.Literal('a1.medium'),
          Type.Literal('a1.large'),
          Type.Literal('a1.xxlarge'),
        ]),
      ),
      model: Type.Optional(
        Type.String({ description: 'Explicit Amp model ID.' }),
      ),
      mode: Type.Optional(
        Type.String({
          description: 'Agent mode (low, medium, high, ultra, or plugin mode).',
        }),
      ),
      effort: Type.Optional(
        Type.Union([
          Type.Literal('none'),
          Type.Literal('minimal'),
          Type.Literal('low'),
          Type.Literal('medium'),
          Type.Literal('high'),
          Type.Literal('xhigh'),
          Type.Literal('max'),
        ]),
      ),
      features: Type.Optional(
        Type.String({
          description: 'Comma-separated thread features (e.g. fast, plaid).',
        }),
      ),
      title: Type.Optional(Type.String()),
      labels: Type.Optional(Type.Array(Type.String())),
      attach: Type.Optional(
        Type.Array(
          Type.String({
            description: 'Local file paths to upload to the Orb.',
          }),
        ),
      ),
      keepUnarchived: Type.Optional(
        Type.Boolean({
          description: 'Pass --no-archive-after-execute (default false).',
        }),
      ),
    }),
    execute: (_id, params, signal, _onUpdate, ctx) =>
      run(
        Effect.gen(function* () {
          const runs = yield* Runs
          const watcher = yield* Watcher
          const started = yield* runs.start(params, ctx.cwd, session)
          pi.appendEntry(ENTRY_TYPE, {
            runId: started.runId,
            dir: started.dir,
          })
          yield* watcher.watch(started.runId, 1)
          return started
        }),
        signal,
      ),
  })

  pi.registerTool({
    name: 'amp_orb_continue',
    label: 'Continue Amp Orb',
    description:
      'Send a follow-up prompt to an existing Amp Orb run once its previous prompt has finished. Wakes you when complete.',
    parameters: Type.Object({ runId: Type.String(), prompt: Type.String() }),
    execute: (_id, params, signal, _onUpdate, ctx) =>
      run(
        Effect.gen(function* () {
          const runs = yield* Runs
          const watcher = yield* Watcher
          const known = runs.knownDirs.has(params.runId)
          const continued = yield* runs.continueRun(
            params.runId,
            params.prompt,
            ctx.cwd,
            session,
          )
          if (!known) {
            pi.appendEntry(ENTRY_TYPE, {
              runId: continued.runId,
              dir: continued.dir,
            })
          }
          yield* watcher.watch(params.runId, continued.attempt)
          return continued
        }),
        signal,
      ),
  })

  pi.registerTool({
    name: 'amp_orb_status',
    label: 'Amp Orb Status',
    description:
      "Check whether an Orb run's latest prompt is still running, and get its output file paths.",
    parameters: Type.Object({ runId: Type.String() }),
    execute: (_id, params, signal) =>
      run(
        Effect.gen(function* () {
          const runs = yield* Runs
          return yield* runs.status(params.runId)
        }),
        signal,
      ),
  })

  pi.registerTool({
    name: 'amp_orb_cancel',
    label: 'Cancel Amp Orb',
    description:
      'Stop an active Orb run, including one started before pi restarted (does not trigger a wakeup).',
    parameters: Type.Object({ runId: Type.String() }),
    execute: (_id, params, signal) =>
      run(
        Effect.gen(function* () {
          const runs = yield* Runs
          return yield* runs.cancel(params.runId)
        }),
        signal,
      ),
  })
}
