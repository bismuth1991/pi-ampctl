#!/usr/bin/env node
// oxlint-disable -- stands in for the amp CLI; plain Node on purpose
// @ts-nocheck
// Stands in for `amp ... --stream-json`. Prints a session line at once, then
// waits until the test creates `release-<pid>` in FAKE_AMP_DIR before it
// prints a result and exits 0. SIGTERM makes it exit 143 without a result.
// `alive-<pid>` exists while it runs.
import fs from 'node:fs'
import path from 'node:path'

const ctl = process.env.FAKE_AMP_DIR ?? '.'
const alive = path.join(ctl, `alive-${process.pid}`)
const args = process.argv.slice(2)
const continued = args[0] === 'threads'
const threadId = continued ? args[2] : `T-fake-${process.pid}`

fs.writeFileSync(alive, JSON.stringify(args))
const line = (value) => process.stdout.write(`${JSON.stringify(value)}\n`)

let prompt = ''
process.stdin.on('data', (chunk) => (prompt += chunk))
line({ type: 'system', subtype: 'init', session_id: threadId })

process.on('SIGTERM', () => {
  fs.rmSync(alive, { force: true })
  process.exit(143)
})

const release = path.join(ctl, `release-${process.pid}`)
const timer = setInterval(() => {
  if (!fs.existsSync(release)) {
    return
  }
  clearInterval(timer)
  line({
    type: 'assistant',
    session_id: threadId,
    message: { content: [{ type: 'tool_use', name: 'Bash' }] },
  })
  line({
    type: 'result',
    session_id: threadId,
    is_error: false,
    result: `answer to: ${prompt.trim()}`,
    num_turns: 1,
  })
  fs.rmSync(alive, { force: true })
  process.exit(0)
}, 20)
