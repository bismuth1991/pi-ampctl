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

// Session entry that records a run started in the session, so later
// sessions and restarts find it.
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
  `- ${item.runId} (${item.account}${item.threadId === null ? '' : `, ${item.threadId}`}): ${item.status} (exit ${item.exitCode ?? '?'})${item.summary === null ? '' : ` — ${item.summary}`}`

export default function ampOrbExtension(pi: ExtensionAPI): void {
  // Set while the session closes, so no wake reaches it.
  let closing = false

  const deliver = (items: Arr.NonEmptyReadonlyArray<WakeItem>) =>
    Effect.sync(() => {
      if (closing) {
        return
      }
      pi.sendMessage(
        {
          customType: 'amp-orb-done',
          content: `Amp Orb run(s) finished:\n${Arr.join(Arr.map(items, wakeLine), '\n')}\nCall \`amp_orb_result\` for full output.`,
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

  // One runtime per session: it owns the watchers and the wake queue.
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
        yield* watcher.adopt
      }),
    )
  })

  // Closing a session cancels its running attempts, as pi always did. When
  // pi crashes instead, the attempts keep running and the next session_start
  // watches them again.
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
          yield* runs.cancelKnown
        }),
      )
      .finally(() => current.dispose())
  })

  pi.registerTool({
    name: 'amp_orb_accounts',
    label: 'Amp Orb Accounts',
    description:
      'List configured Amp account profiles (personal/workspace) without revealing API keys.',
    parameters: Type.Object({}),
    execute: (_id, _params, signal) =>
      run(
        Effect.gen(function* () {
          const runs = yield* Runs
          return yield* runs.listAccounts
        }),
        signal,
      ),
  })

  pi.registerTool({
    name: 'amp_orb_start',
    label: 'Start Amp Orb',
    description:
      'Launch an Amp Orb subagent asynchronously. Streams NDJSON to disk and wakes you when complete.',
    promptGuidelines: [
      'Do not poll amp_orb_status in a loop after starting Orbs; continue other work and wait for the amp-orb-done wakeup.',
    ],
    parameters: Type.Object({
      prompt: Type.String({ description: 'Task prompt for the Amp Orb.' }),
      account: Type.Optional(
        Type.String({
          description: 'Account profile name from accounts.json.',
        }),
      ),
      project: Type.Optional(
        Type.String({
          description: 'Amp project (@namespace/name, owner/repo, or URL).',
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
      visibility: Type.Optional(
        Type.Union([
          Type.Literal('private'),
          Type.Literal('unlisted'),
          Type.Literal('workspace'),
          Type.Literal('group'),
        ]),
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
          const started = yield* runs.start(params, ctx.cwd)
          pi.appendEntry(ENTRY_TYPE, {
            runId: started.runId,
            account: started.account,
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
          const continued = yield* runs.continueRun(
            params.runId,
            params.prompt,
            ctx.cwd,
          )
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
      'Check one runId or list recent Orb runs. Recovers remote state via amp threads export if the run was lost locally.',
    parameters: Type.Object({ runId: Type.Optional(Type.String()) }),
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
    name: 'amp_orb_result',
    label: 'Amp Orb Result',
    description:
      'Read the compact final result (and optional tool names/stderr) of the latest prompt of an Amp Orb run without polluting context.',
    parameters: Type.Object({
      runId: Type.String(),
      includeTools: Type.Optional(Type.Boolean()),
      includeStderr: Type.Optional(Type.Boolean()),
    }),
    execute: (_id, params, signal) =>
      run(
        Effect.gen(function* () {
          const runs = yield* Runs
          return yield* runs.result(params.runId, {
            includeTools: params.includeTools === true,
            includeStderr: params.includeStderr === true,
          })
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
