#!/usr/bin/env node
// oxlint-disable -- stands in for pi; plain Node on purpose
// @ts-nocheck
// Stands in for one pi process with one session. Loads the extension, starts
// the session with the entries saved in PI_SESSION_FILE, then takes one JSON
// command per stdin line and prints one JSON message per stdout line:
//
//   {"cmd":"call","tool":"amp_orb_start","params":{...}}
//     -> {"reply":{"isError":false,"details":{...}}}
//   {"cmd":"quit"} -> runs session_shutdown, replies, then exits like pi
//
// Wakes print as {"wake":[...]} whenever they arrive. Killing the process
// with SIGKILL stands in for pi crashing.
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
  { sessionManager: { getEntries: () => entries } },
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
