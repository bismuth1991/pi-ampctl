import { createRequire } from 'node:module'

import { NodeServices } from '@effect/platform-node'
import { expect, it } from '@effect/vitest'
import * as Effect from 'effect/Effect'
import * as FileSystem from 'effect/FileSystem'
import * as Path from 'effect/Path'
import * as ChildProcess from 'effect/process/ChildProcess'
import * as Record from 'effect/Record'
import * as Schema from 'effect/Schema'
import * as Stream from 'effect/Stream'

const require = createRequire(import.meta.url)
const oxlintPackage = createRequire(
  require.resolve('vite-plus/package.json'),
).resolve('oxlint/package.json')

const VIOLATIONS = {
  'an object literal key': "const a = { _tag: 'Placed', placed: 1 }",
  'a quoted object literal key': "const a = { '_tag': 'Placed' }",
  'a computed object literal key': "const a = { ['_tag']: 'Placed' }",
  'a class field': "class A { readonly _tag = 'A' }",
  'a member read': "if (found._tag === 'Marked') {}",
  'an optional member read': 'const t = found?._tag',
  'a computed member read': "const t = found['_tag']",
  'a destructured read': 'const { _tag } = found',
  'an aliased destructured read': 'const { _tag: tag } = found',
  'a parameter destructured read': 'const f = ({ _tag }) => _tag',
  'an in check': "const b = '_tag' in found",
  'a switch on the tag': 'switch (body._tag) { default: }',
}

const ALLOWED = {
  'a Schema.TaggedError definition':
    "class NoAccount extends Schema.TaggedError<NoAccount>()('NoAccount', {}) {}",
  'a Data.TaggedClass definition':
    "class Retry extends Data.TaggedClass('Retry')<{}> {}",
  'a Data.taggedEnum type and value':
    'type Found = Data.TaggedEnum<{ Unmarked: {} }>\nconst Found = Data.taggedEnum<Found>()\nconst f = Found.Unmarked()\nFound.$match(f, { Unmarked: () => 1 })',
  'a catchTag': "effect.pipe(Effect.catchTag('NoAccount', () => Effect.void))",
  'a Predicate.isTagged': "Predicate.isTagged(error, 'NoAccount')",
  'a tag in a string': "const s = 'the _tag field'",
  'a lookalike name': 'const a = { tag: 1, _tags: 2 }; a.tag; a._tags',
}

it.layer(NodeServices.layer)('manual tag rule', (it) => {
  it.effect(
    'rejects hand-written _tag keys and reads and accepts Effect tagged APIs',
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
          rules: { 'now/no-manual-tag': 'error' },
        })
        yield* fs.writeFileString(config, encoded)
        const check = (source: string) =>
          Effect.gen(function* () {
            const fixture = path.join(directory, 'fixture.ts')
            yield* fs.writeFileString(fixture, source)
            const child = yield* ChildProcess.make(process.execPath, [
              path.join(path.dirname(oxlintPackage), 'bin/oxlint'),
              '-c',
              config,
              fixture,
            ])
            const { status, stdout, stderr } = yield* Effect.all(
              {
                status: child.exitCode,
                stdout: child.stdout.pipe(Stream.decodeText(), Stream.mkString),
                stderr: child.stderr.pipe(Stream.decodeText(), Stream.mkString),
              },
              { concurrency: 'unbounded' },
            )
            return { status, output: stdout + stderr }
          })

        for (const [name, source] of Record.toEntries(VIOLATIONS)) {
          const { status, output } = yield* check(source)
          expect(status, name).toBe(1)
          expect(output, name).toContain('now(no-manual-tag)')
          for (const replacement of [
            'Data.taggedEnum',
            '$match',
            '$is',
            'Match.valueTags',
            'Effect.catchTag',
            'tapErrorTag',
            'Option.match',
          ]) {
            expect(output, name).toContain(replacement)
          }
        }

        for (const [name, source] of Record.toEntries(ALLOWED)) {
          const { status, output } = yield* check(source)
          expect(status, `${name}\n${output}`).toBe(0)
        }
      }),
  )
})
