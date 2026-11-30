// @ts-check
// Files of one attempt that supervisor.mjs writes and pi reads. Plain
// JavaScript because supervisor.mjs imports it.
import * as Schema from 'effect/Schema'

// supervisor.json: the supervisor's PID. Its mtime is the heartbeat.
export const SupervisorRecord = Schema.fromJsonString(
  Schema.Struct({ pid: Schema.Int }),
)

// exit.json: how the attempt ended. `exitCode` is null when amp did not exit
// on its own: it was stopped, killed by a signal, or never started.
export const ExitRecord = Schema.fromJsonString(
  Schema.Struct({
    exitCode: Schema.NullOr(Schema.Int),
    cancelled: Schema.Boolean,
    error: Schema.optionalKey(Schema.String),
    finishedAt: Schema.String,
  }),
)

// How long between heartbeats, and how old a heartbeat may be before pi
// treats the supervisor as dead and its PID as possibly reused.
export const HEARTBEAT_MS = 5000
export const HEARTBEAT_STALE_MS = 60_000
