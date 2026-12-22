export * as McpProactive from "./mcp-proactive.js"

import { Schema } from "effect"
import { Rpc } from "./rpc.js"

/** A background MCP task (SEP-1686) a connected server is running for this Location, or ran recently. */
export const Task = Schema.Struct({
  server: Schema.String,
  taskId: Schema.String,
  tool: Schema.optional(Schema.String),
  /** The Session whose tool call started it. */
  sessionID: Schema.optional(Schema.String),
  /** `working` and `input_required` are live; `completed`, `failed` and `cancelled` are final. */
  status: Schema.String,
  statusMessage: Schema.optional(Schema.String),
  startedAt: Schema.Number,
  /** What a final task reported: its result's text, or why it didn't finish. */
  summary: Schema.optional(Schema.String),
}).annotate({ identifier: "McpProactive.Task" })
export type Task = typeof Task.Type

/** A proactive event a server pushed, and the Session it woke. */
export const Alert = Schema.Struct({
  server: Schema.String,
  title: Schema.String,
  sessionID: Schema.optional(Schema.String),
}).annotate({ identifier: "McpProactive.Alert" })
export type Alert = typeof Alert.Type

/**
 * The MCP proactive plugin's RPC. Clients read the tasks with `tasks` and keep them current from `task`, which fires on
 * every status change in the Location, including the final one. `alert` says a pushed event started a turn.
 */
export const Definition = Rpc.define({
  id: "opencode.mcp.proactive",
  methods: {
    tasks: {
      input: Schema.toStandardSchemaV1(Schema.Struct({})),
      output: Schema.toStandardSchemaV1(Schema.Array(Task)),
    },
  },
  events: {
    task: { schema: Schema.toStandardSchemaV1(Task) },
    alert: { schema: Schema.toStandardSchemaV1(Alert) },
  },
})
