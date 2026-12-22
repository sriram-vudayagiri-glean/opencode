export * as McpTasks from "./tasks.js"

import { ephemeral } from "@opencode/schema/event"
import type { Session } from "@opencode/schema/session"
import { Clock, Effect, Option, Schema } from "effect"
import type { Bus } from "../bus.js"
import type { McpClient } from "./client.js"

/**
 * A background MCP task (SEP-1686) changed state. `summary` carries what the task reported once it is final: its result's
 * text when it completed, or why it did not.
 */
export const Changed = ephemeral({
  type: "mcp.task.changed",
  schema: {
    server: Schema.String,
    taskId: Schema.String,
    tool: Schema.optional(Schema.String),
    sessionID: Schema.optional(Schema.String),
    status: Schema.String,
    statusMessage: Schema.optional(Schema.String),
    startedAt: Schema.Number,
    summary: Schema.optional(Schema.String),
  },
})

/** A server pushed a proactive event, such as `notifications/events/alert`, outside any request. */
export const Alerted = ephemeral({
  type: "mcp.alert",
  schema: {
    server: Schema.String,
    method: Schema.String,
    params: Schema.Json,
  },
})

export interface Info {
  readonly server: string
  readonly taskId: string
  readonly tool?: string
  readonly sessionID?: string
  readonly status: string
  readonly statusMessage?: string
  readonly startedAt: number
  readonly summary?: string
}

const DEFAULT_POLL = 1_000
const MIN_POLL = 250
const MAX_POLL = 30_000
const DEFAULT_TTL = 60 * 60 * 1_000
// A task the server stops answering for is given up on instead of polled forever.
const MAX_POLL_FAILURES = 5
const MAX_SUMMARY = 2_000

type Entry = {
  readonly server: string
  readonly tool?: string
  readonly sessionID?: string
  readonly startedAt: number
  task: McpClient.Task
  final: boolean
  summary?: string
}

const TERMINAL: ReadonlyArray<string> = ["completed", "failed", "cancelled"]
/** `completed`, `failed` and `cancelled` are final; `working` and `input_required` are live. */
export const isTerminalTask = (task: Pick<McpClient.Task, "status">) => TERMINAL.includes(task.status)
// Reported tasks stay listed for a while so a client that connects late still sees how they ended.
const KEEP_FINAL = 50

const key = (server: string, taskId: string) => `${server}\0${taskId}`

const textOf = (result: McpClient.CallToolResult) => {
  const text = result.content
    .flatMap((part) => (part.type === "text" ? [part.text] : []))
    .join("\n")
    .trim()
  const body = text || (result.structured === undefined ? "" : JSON.stringify(result.structured))
  return body.length > MAX_SUMMARY ? `${body.slice(0, MAX_SUMMARY - 1)}…` : body
}

export interface Interface {
  /** Follows a task the server accepted for a call, until it is final. */
  readonly track: (input: {
    readonly server: string
    readonly task: McpClient.Task
    readonly tool?: string
    readonly sessionID?: Session.ID
  }) => Effect.Effect<void>
  /** A status the server pushed. Tasks that aren't followed are ignored. */
  readonly update: (server: string, task: McpClient.Task) => Effect.Effect<void>
  /** Follows the tasks a server lists as still live, such as ones a previous connection started. */
  readonly adopt: (server: string) => Effect.Effect<void>
  readonly list: () => Effect.Effect<ReadonlyArray<Info>>
}

/**
 * Follows MCP tasks to their end. A server that pushes `notifications/tasks/status` is believed at once; every
 * followed task is also polled with `tasks/get`, so a server that never pushes still ends up reported.
 */
export const make = (input: {
  readonly bus: Bus.Interface
  /** The server's live connection, which changes when it reconnects. */
  readonly client: (server: string) => McpClient.Connection | undefined
  readonly fork: (effect: Effect.Effect<void>) => unknown
}) => {
  const entries = new Map<string, Entry>()

  const info = (entry: Entry): Info => ({
    server: entry.server,
    taskId: entry.task.taskId,
    tool: entry.tool,
    sessionID: entry.sessionID,
    status: entry.task.status,
    statusMessage: entry.task.statusMessage,
    startedAt: entry.startedAt,
    summary: entry.summary,
  })

  const publish = (entry: Entry) => {
    const view = info(entry)
    return input.bus.publish(Changed, {
      server: view.server,
      taskId: view.taskId,
      tool: view.tool,
      sessionID: view.sessionID,
      status: view.status,
      statusMessage: view.statusMessage,
      startedAt: view.startedAt,
      summary: view.summary,
    })
  }

  const describe = Effect.fnUntraced(function* (entry: Entry) {
    const fallback = entry.task.statusMessage ?? `Task ${entry.task.status}`
    if (entry.task.status === "cancelled") return fallback
    const tasks = input.client(entry.server)?.tasks
    if (!tasks) return fallback
    // `tasks/result` answers a failed task with the error it would have returned, so both outcomes read it.
    return yield* tasks.result(entry.task.taskId).pipe(
      Effect.map((result) => textOf(result) || fallback),
      Effect.catch((error) =>
        Effect.succeed(entry.task.status === "failed" ? fallback : `${fallback} (${error.message})`),
      ),
    )
  })

  const settle = (entry: Entry, task: McpClient.Task) =>
    Effect.gen(function* () {
      if (entry.final) return
      const moved = task.status !== entry.task.status || task.statusMessage !== entry.task.statusMessage
      entry.task = { ...entry.task, ...task }
      if (isTerminalTask(task)) {
        // Claimed before the result is awaited, so a push and a poll that both see the end report it once.
        entry.final = true
        entry.summary = yield* describe(entry)
        yield* publish(entry)
        const done = Array.from(entries).filter(([, other]) => other.final)
        for (const [id] of done.slice(0, Math.max(0, done.length - KEEP_FINAL))) entries.delete(id)
        return
      }
      if (moved) yield* publish(entry)
    })

  const poll = (entry: Entry) =>
    Effect.gen(function* () {
      let failures = 0
      while (!entry.final) {
        const wait = Math.min(Math.max(entry.task.pollInterval ?? DEFAULT_POLL, MIN_POLL), MAX_POLL)
        yield* Effect.sleep(wait)
        if (entry.final) return
        const now = yield* Clock.currentTimeMillis
        const ttl = entry.task.ttl ?? DEFAULT_TTL
        if (now - entry.startedAt > ttl) {
          yield* settle(entry, {
            ...entry.task,
            status: "failed",
            statusMessage: "The task expired before it finished.",
          })
          return
        }
        const tasks = input.client(entry.server)?.tasks
        const polled = tasks ? yield* tasks.get(entry.task.taskId).pipe(Effect.option) : Option.none<McpClient.Task>()
        if (Option.isSome(polled)) {
          failures = 0
          yield* settle(entry, polled.value)
          continue
        }
        if (++failures >= MAX_POLL_FAILURES)
          yield* settle(entry, {
            ...entry.task,
            status: "failed",
            statusMessage: "The server no longer answers for this task.",
          })
      }
    })

  const track: Interface["track"] = (request) =>
    Effect.gen(function* () {
      const id = key(request.server, request.task.taskId)
      if (entries.has(id)) return
      const entry: Entry = {
        server: request.server,
        tool: request.tool,
        sessionID: request.sessionID,
        startedAt: yield* Clock.currentTimeMillis,
        task: request.task,
        final: false,
      }
      entries.set(id, entry)
      yield* publish(entry)
      // A task the server already ended is reported without waiting for a poll.
      if (isTerminalTask(request.task)) return yield* settle(entry, request.task)
      input.fork(poll(entry))
    })

  return {
    track,
    update: (server, task) =>
      Effect.suspend(() => {
        const entry = entries.get(key(server, task.taskId))
        return entry ? settle(entry, task) : Effect.void
      }),
    adopt: (server) =>
      Effect.gen(function* () {
        const tasks = input.client(server)?.tasks
        if (!tasks) return
        const listed = yield* tasks.list().pipe(Effect.orElseSucceed((): ReadonlyArray<McpClient.Task> => []))
        for (const task of listed) {
          if (!isTerminalTask(task)) yield* track({ server, task })
        }
      }),
    list: () => Effect.sync(() => Array.from(entries.values(), info)),
  } satisfies Interface
}
