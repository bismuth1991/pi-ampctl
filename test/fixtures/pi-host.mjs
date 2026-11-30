#!/usr/bin/env node
// oxlint-disable -- stands in for pi; plain Node on purpose
// @ts-nocheck
import fs from 'node:fs'
import readline from 'node:readline'

const ext = await import('../../src/extension.ts')

const sessionFile = process.env.PI_SESSION_FILE
const entries = fs.existsSync(sessionFile)
  ? JSON.parse(fs.readFileSync(sessionFile, 'utf8'))
  : []
const tools = {}
const handlers = {}
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`)

ext.default({
  registerTool: (tool) => {
    tools[tool.name] = tool
  },
  on: (event, handler) => {
    handlers[event] = handler
  },
  sendMessage: (message) => send({ wake: message.details.runs }),
  appendEntry: (customType, data) => {
    entries.push({ type: 'custom', customType, data })
    fs.writeFileSync(sessionFile, JSON.stringify(entries))
  },
})

await handlers.session_start(
  { reason: 'startup' },
  {
    sessionManager: {
      getEntries: () => entries,
      getSessionId: () => sessionFile,
    },
  },
)
send({ ready: true })

for await (const line of readline.createInterface({ input: process.stdin })) {
  const command = JSON.parse(line)
  if (command.cmd === 'call') {
    const result = await tools[command.tool].execute(
      'call',
      command.params,
      undefined,
      undefined,
      { cwd: process.cwd() },
    )
    send({
      reply: { isError: result.isError === true, details: result.details },
    })
  } else if (command.cmd === 'quit') {
    await handlers.session_shutdown({ reason: 'quit' })
    send({ reply: { isError: false, details: {} } })
    process.exit(0)
  }
}
