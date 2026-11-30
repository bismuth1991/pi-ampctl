import type { ESTree } from '@oxlint/plugins'

import { defineRule } from '@oxlint/plugins'
import * as Option from 'effect/Option'

import { getPropertyName } from '../utils.ts'

const TAG = '_tag'

const MESSAGE =
  'Do not write or read `_tag` by hand. Build tagged values with Data.taggedEnum constructors (or a Schema/Data tagged class `make`); match them with `$match`/`$is`, `Match.valueTags` or `Predicate.isTagged`; handle tagged errors with `Effect.catchTag(s)`, `Effect.catchReason`, `Effect.tapErrorTag` or `Stream.tapErrorTag`; read Options with `Option.match`/`Option.isSome`/`Option.isNone`.'

const namesTag = (key: unknown): boolean =>
  Option.contains(getPropertyName(key), TAG)

export default defineRule({
  meta: {
    type: 'problem',
    docs: {
      description:
        'Disallow hand-written `_tag` keys and reads; use the tagged APIs Effect ships.',
    },
    schema: [],
  },
  create(context) {
    const report = (node: ESTree.Node) =>
      context.report({ node, message: MESSAGE })

    return {
      // Object literal keys and destructuring patterns are both `Property`.
      Property(node) {
        if (namesTag(node.key)) {
          report(node.key)
        }
      },
      PropertyDefinition(node) {
        if (namesTag(node.key)) {
          report(node.key)
        }
      },
      MemberExpression(node) {
        if (namesTag(node.property)) {
          report(node.property)
        }
      },
      BinaryExpression(node) {
        if (
          node.operator === 'in' &&
          node.left.type === 'Literal' &&
          node.left.value === TAG
        ) {
          report(node.left)
        }
      },
    }
  },
})
