import { createRequire } from 'node:module'

import { NodeServices } from '@effect/platform-node'
import { expect, it } from '@effect/vitest'
import * as Effect from 'effect/Effect'
import * as FileSystem from 'effect/FileSystem'
import * as Path from 'effect/Path'
import * as ChildProcess from 'effect/process/ChildProcess'
import * as Schema from 'effect/Schema'
import * as Stream from 'effect/Stream'

const require = createRequire(import.meta.url)
const oxlintPackage = createRequire(
  require.resolve('vite-plus/package.json'),
).resolve('oxlint/package.json')

it.layer(NodeServices.layer)('manual runtime rule', (it) => {
  it.effect(
    'rejects manual runtimes in tests but accepts Effect tests and production boundaries',
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const directory = yield* fs.makeTempDirectoryScoped({
          prefix: 'now-oxlint-',
        })
        const config = path.join(directory, '.oxlintrc.json')
        const encoded = yield* Schema.encodeEffect(
          Schema.fromJsonString(Schema.Unknown),
        )({
          jsPlugins: [
            {
              name: 'now',
              specifier: path.resolve(import.meta.dirname, '../index.ts'),
            },
          ],
          rules: { 'now/no-manual-effect-runtime-in-tests': 'error' },
        })
        yield* fs.writeFileString(config, encoded)
        const check = (filename: string, source: string) =>
          Effect.gen(function* () {
            const fixture = path.join(directory, filename)
            yield* fs.writeFileString(fixture, source)
            const child = yield* ChildProcess.make(process.execPath, [
              path.join(path.dirname(oxlintPackage), 'bin/oxlint'),
              '-c',
              config,
              fixture,
            ])
            return yield* Effect.all(
              {
                status: child.exitCode,
                stdout: child.stdout.pipe(Stream.decodeText(), Stream.mkString),
                stderr: child.stderr.pipe(Stream.decodeText(), Stream.mkString),
              },
              { concurrency: 'unbounded' },
            )
          })
        const invalid = yield* check(
          'fixture.test.ts',
          'Effect.runPromise(Effect.void)',
        )
        expect(invalid.status).toBe(1)
        expect(invalid.stdout + invalid.stderr).toContain(
          'now(no-manual-effect-runtime-in-tests)',
        )
        expect(
          (yield* check(
            'fixture.test.ts',
            'it.effect("example", () => Effect.void)',
          )).status,
        ).toBe(0)
        expect(
          (yield* check('fixture.ts', 'Effect.runPromise(Effect.void)')).status,
        ).toBe(0)
      }),
  )
})
