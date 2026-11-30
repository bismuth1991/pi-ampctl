#!/usr/bin/env node
// oxlint-disable -- stands in for the amp CLI; plain Node on purpose
// @ts-nocheck
import fs from 'node:fs'
import path from 'node:path'

const ctl = process.env.FAKE_AMP_DIR ?? '.'
const alive = path.join(ctl, `alive-${process.pid}`)
const args = process.argv.slice(2)
const archived = (id) => path.join(ctl, `archived-${id}`)

const PROJECTS = {
  'personal-key': [{ namespace: 'me', name: 'notes' }],
  'ws-key': [{ namespace: 'team', name: 'app' }],
}

if (args[0] === 'projects') {
  const visible = PROJECTS[process.env.AMP_API_KEY] ?? []
  if (args[1] === 'list') {
    process.stdout.write(JSON.stringify(visible))
    process.exit(0)
  }
  const found = visible.find((p) => `${p.namespace}/${p.name}` === args[2])
  if (found === undefined) {
    process.stderr.write(
      `Error: No accessible Amp project matches "${args[2]}"\n`,
    )
    process.exit(1)
  }
  process.stdout.write(JSON.stringify(found))
  process.exit(0)
}

if (args[0] === 'threads' && args[1] === 'archive') {
  if (args.includes('--unarchive')) {
    fs.rmSync(archived(args[2]), { force: true })
  } else {
    fs.writeFileSync(archived(args[2]), '')
  }
  process.exit(0)
}

const continued = args[0] === 'threads'
const threadId = continued ? args[2] : `T-fake-${process.pid}`
if (continued && fs.existsSync(archived(threadId))) {
  process.stderr.write(
    'Error: This thread is archived and cannot be continued.\n',
  )
  process.exit(1)
}

fs.writeFileSync(
  alive,
  JSON.stringify({ args, key: process.env.AMP_API_KEY ?? null }),
)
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
  if (!args.includes('--no-archive-after-execute')) {
    fs.writeFileSync(archived(threadId), '')
  }
  process.exit(0)
}, 20)
