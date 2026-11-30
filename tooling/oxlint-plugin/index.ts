import noManualEffectRuntimeInTests from './rules/no-manual-effect-runtime-in-tests.ts'
import noManualTag from './rules/no-manual-tag.ts'

export default {
  meta: { name: 'now' },
  rules: {
    'no-manual-effect-runtime-in-tests': noManualEffectRuntimeInTests,
    'no-manual-tag': noManualTag,
  },
}
