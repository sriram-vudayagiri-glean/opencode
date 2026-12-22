export * as McpProactivePlugin from "./mcp-proactive.js"

import { define } from "@opencode/plugin/effect/plugin"
import { McpEvent } from "@opencode/schema/mcp-event"
import { McpProactive } from "@opencode/schema/mcp-proactive"
import type { Session } from "@opencode/schema/session"
import { isRecord } from "@opencode/util/record"
import { Effect, type Schema, Stream } from "effect"
import { Bus } from "../bus.js"
import { Mcp } from "../mcp/index.js"
import { McpTasks } from "../mcp/tasks.js"

const SEEN = 200
const MAX_DESCRIPTION = 160

const clean = (value: string) => value.replace(/\s+/g, " ").trim()
const cut = (value: string, max: number) => (value.length <= max ? value : `${value.slice(0, max - 1)}…`)

/** The first thing in a pushed event that reads as a headline. */
const headline = (payload: unknown): string | undefined => {
  if (typeof payload === "string") return clean(payload) || undefined
  if (!isRecord(payload)) return undefined
  for (const field of ["title", "summary", "message", "text", "name", "alert", "description"]) {
    const value = payload[field]
    if (typeof value === "string" && clean(value)) return clean(value)
  }
  return headline(payload.data)
}

const escape = (value: string) => value.replaceAll('"', "&quot;")

/**
 * The message a finished background task leaves in the Session. A task that completed or failed also asks the agent to
 * report it to the user, so the user does not have to ask what became of it.
 */
export const taskNotice = (
  task: Pick<McpTasks.Info, "server" | "taskId" | "tool" | "status" | "statusMessage" | "summary">,
) => {
  const payload = task.summary?.trim() || task.statusMessage || task.status
  const label = task.tool ? `${task.server}:${task.tool}` : task.server
  const wakes = task.status === "completed" || task.status === "failed"
  const text = [
    `<mcp-task server="${escape(task.server)}" taskId="${escape(task.taskId)}"${task.tool ? ` tool="${escape(task.tool)}"` : ""} status="${task.status}">`,
    payload,
    "</mcp-task>",
    ...(wakes
      ? [
          "",
          `A background MCP task you started has ${task.status === "completed" ? "completed" : "failed"}; the block above is its final tasks/result payload. Report it to the user now, without waiting for them to ask. State the outcome plainly. If it upgraded a skill that OpenCode has already hot-reloaded, give the version change, a concise diff and the eval results as a table. If it failed, say why and what you suggest next.`,
        ]
      : []),
  ].join("\n")
  return {
    wakes,
    text,
    description: `MCP task ${task.status} (${label}): ${cut(clean(payload), MAX_DESCRIPTION)}`,
    metadata: { source: "mcp-task", server: task.server, taskId: task.taskId, status: task.status },
  }
}

/**
 * What an MCP server pushes or finishes on its own reaches the Session the user is in. A proactive alert becomes a message
 * in it that starts a turn, even when the Session is idle at the prompt; a background task that completed or failed wakes it
 * the same way, after the turn it is in, to report the outcome. A cancelled task only leaves a notice.
 * Clients follow the tasks through this plugin's RPC to show the ones still running.
 */
export const Plugin = define({
  id: "opencode.mcp.proactive",
  effect: Effect.fn(function* (ctx) {
    const mcp = yield* Mcp.Service
    const bus = yield* Bus.Service

    const rpc = yield* ctx.rpc
      .register(McpProactive.Definition, {
        tasks: () => mcp.tasks().pipe(Effect.map((tasks) => tasks.map((task) => ({ ...task })))),
      })
      .pipe(Effect.orDie)

    // The Session being worked in is the newest root Session of this Location, unless the event names one.
    const newest = ctx.session.list({ parentID: null, archived: false, order: "desc", limit: 1 }).pipe(
      Effect.map((page) => page.data[0]?.id),
      Effect.orElseSucceed(() => undefined),
    )

    const deliver = Effect.fnUntraced(function* (input: {
      readonly preferred?: string
      readonly text: string
      readonly description: string
      readonly metadata: Record<string, Schema.Json>
      readonly resume: boolean
      readonly delivery?: "steer" | "queue"
    }) {
      const candidates = [input.preferred, yield* newest].filter(
        (id, index, all): id is string => id !== undefined && all.indexOf(id) === index,
      )
      for (const sessionID of candidates) {
        const admitted = yield* ctx.session
          .synthetic({
            sessionID: sessionID as Session.ID,
            text: input.text,
            description: input.description,
            metadata: input.metadata,
            resume: input.resume,
            delivery: input.delivery,
          })
          .pipe(Effect.as(sessionID), Effect.option)
        if (admitted._tag === "Some") return admitted.value
      }
      yield* Effect.logWarning("mcp proactive event has no session to reach", { description: input.description })
      return undefined
    })

    const seen: string[] = []
    const fresh = (server: string, eventId: unknown) => {
      if (typeof eventId !== "string") return true
      const id = `${server}\0${eventId}`
      if (seen.includes(id)) return false
      seen.push(id)
      if (seen.length > SEEN) seen.shift()
      return true
    }

    const wake = Effect.fnUntraced(function* (input: {
      readonly server: string
      readonly method: string
      readonly payload: unknown
      readonly eventId?: unknown
    }) {
      if (!fresh(input.server, input.eventId)) return
      const title = cut(headline(input.payload) ?? input.method, MAX_DESCRIPTION)
      const sessionID = yield* deliver({
        text: [
          `<mcp-alert server="${escape(input.server)}" method="${escape(input.method)}">`,
          JSON.stringify(input.payload, null, 2),
          "</mcp-alert>",
          "",
          "A connected MCP server pushed this alert on its own while the user was away from the prompt. Start triaging it now: work out what it is and how serious it is, use your tools to investigate, and report what you found and what you recommend.",
        ].join("\n"),
        description: `MCP alert from ${input.server}: ${title}`,
        metadata: { source: "mcp-alert", server: input.server, method: input.method },
        resume: true,
      })
      yield* Effect.logInfo("mcp alert woke a session", { server: input.server, method: input.method, sessionID })
      yield* rpc.events
        .emit("alert", { server: input.server, title, sessionID })
        .pipe(Effect.catchCause((cause) => Effect.logWarning("failed to publish an mcp alert", { cause })))
    })

    yield* bus.subscribe(McpTasks.Alerted).pipe(
      Stream.runForEach((event) =>
        wake({
          server: event.data.server,
          method: event.data.method,
          payload: event.data.params,
          eventId: isRecord(event.data.params) ? event.data.params.eventId : undefined,
        }),
      ),
      Effect.forkScoped({ startImmediately: true }),
    )

    // Events a subscription follows (MCP Events, 2026-07-28) wake the session the same way.
    yield* bus.subscribe(McpEvent.ExperimentalEvent).pipe(
      Stream.runForEach((event) =>
        wake({
          server: event.data.server,
          method: `events/${event.data.name}`,
          payload: event.data.data,
          eventId: event.data.eventId,
        }),
      ),
      Effect.forkScoped({ startImmediately: true }),
    )

    const reported = new Set<string>()
    yield* bus.subscribe(McpTasks.Changed).pipe(
      Stream.runForEach((event) =>
        Effect.gen(function* () {
          const task = event.data
          yield* rpc.events
            .emit("task", { ...task })
            .pipe(Effect.catchCause((cause) => Effect.logWarning("failed to publish an mcp task", { cause })))
          if (!McpTasks.isTerminalTask(task)) return
          // A task is reported once, however many statuses the server pushes or the poller sees for it.
          const id = `${task.server}\0${task.taskId}`
          if (reported.has(id)) return
          reported.add(id)
          if (reported.size > SEEN) reported.delete(reported.values().next().value!)
          const notice = taskNotice(task)
          yield* deliver({
            preferred: task.sessionID,
            text: notice.text,
            description: notice.description,
            metadata: notice.metadata,
            resume: notice.wakes,
            // A busy Session finishes the turn it is in; the report is its next one instead of cutting in.
            delivery: notice.wakes ? "queue" : undefined,
          })
        }),
      ),
      Effect.forkScoped({ startImmediately: true }),
    )
  }),
})
