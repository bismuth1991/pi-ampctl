import * as EffectTsgo from '@effect/tsgo/oxlint-presets'
import { defineConfig } from 'vite-plus'

export default defineConfig({
  staged: {
    '*': 'vp check --fix',
  },
  run: {
    cache: false,
  },
  test: {
    include: ['{src,test,tooling}/**/*.{test,spec}.ts'],
    exclude: ['**/node_modules/**'],
    testTimeout: 30_000,
    env: {
      // oxlint-disable-next-line effecttsgo/process-env -- build config, not Effect code
      PATH: `${import.meta.dirname}/test/fixtures/bin:${process.env['PATH']}`,
    },
  },
  fmt: {
    printWidth: 80,
    semi: false,
    quoteProps: 'consistent',
    singleQuote: true,
    sortImports: {
      newlinesBetween: true,
      groups: [
        [
          'type-external',
          'type-internal',
          'type-parent',
          'type-sibling',
          'type-index',
        ],
        ['builtin'],
        ['external'],
        ['internal'],
        ['parent'],
        ['sibling'],
        ['index'],
      ],
    },
    ignorePatterns: ['.amp', '.cache', 'dist', 'node_modules'],
  },
  lint: {
    options: {
      typeAware: true,
      typeCheck: true,
      denyWarnings: true,
    },
    extends: [
      EffectTsgo.effectNative,
      EffectTsgo.recommended,
      EffectTsgo.style,
    ],
    plugins: ['typescript', 'import', 'oxc', 'eslint', 'unicorn'],
    jsPlugins: [{ name: 'now', specifier: './tooling/oxlint-plugin/index.ts' }],
    categories: {
      correctness: 'error',
      suspicious: 'error',
      perf: 'error',
    },
    rules: {
      'now/no-manual-effect-runtime-in-tests': 'error',
      'now/no-manual-tag': 'error',

      'effecttsgo/lazy-effect': 'off',
      'effecttsgo/missing-pipeable-signature': 'off',
      'effecttsgo/unstable-api-usage': 'off',

      'typescript/consistent-type-imports': [
        'error',
        {
          fixStyle: 'separate-type-imports',
        },
      ],
      'import/consistent-type-specifier-style': ['error', 'prefer-top-level'],
      'typescript/no-import-type-side-effects': 'error',
      'import/no-duplicates': 'error',
      'import/no-self-import': 'error',
      'import/no-empty-named-blocks': 'error',

      'typescript/no-unnecessary-type-assertion': 'error',
      'typescript/no-unnecessary-type-constraint': 'error',
      'typescript/no-useless-empty-export': 'error',

      'curly': 'error',
      'eslint/no-console': 'error',
      'eslint/no-var': 'error',
      'eslint/no-useless-constructor': 'error',
      'eslint/no-unneeded-ternary': 'error',
      'eslint/no-useless-concat': 'error',
      'oxc/misrefactored-assign-op': 'error',

      'unicorn/prefer-array-flat-map': 'error',
      'unicorn/no-accessor-recursion': 'error',
      'typescript/array-type': [
        'error',
        {
          default: 'generic',
          readonly: 'generic',
        },
      ],
      'typescript/no-unused-vars': [
        'error',
        {
          argsIgnorePattern: '^_',
          varsIgnorePattern: '^_',
        },
      ],

      'no-underscore-dangle': 'off',
      'eslint/no-shadow': 'off',
      'typescript/no-unsafe-type-assertion': 'off',
      'typescript/restrict-template-expressions': 'off',
    },
    ignorePatterns: ['.amp', '.cache', 'dist', 'node_modules'],
  },
})
