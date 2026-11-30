// @ts-check
import * as Schema from 'effect/Schema'

export const SupervisorRecord = Schema.fromJsonString(
  Schema.Struct({ pid: Schema.Int }),
)

export const ExitRecord = Schema.fromJsonString(
  Schema.Struct({
    exitCode: Schema.NullOr(Schema.Int),
    cancelled: Schema.Boolean,
    error: Schema.optionalKey(Schema.String),
    finishedAt: Schema.String,
  }),
)

export const HEARTBEAT_MS = 5000
export const HEARTBEAT_STALE_MS = 60_000
