import { describe, expect } from "bun:test"
import { InMemoryTransport, type JSONRPCMessage } from "@modelcontextprotocol/client"
import type { Bus } from "@opencode/core/bus"
import { McpClient } from "@opencode/core/mcp/client"
import { McpTasks } from "@opencode/core/mcp/tasks"
import { Effect, Fiber } from "effect"
import { TestClock } from "effect/testing"
import { hostEnvironmentLayer } from "../fixture/environment"
import { serveModernTasks } from "./fixture/modern-tasks"
import { testEffect } from "../lib/effect"

const it = testEffect(hostEnvironmentLayer)

const task = (status: McpClient.Task["status"], extra: Partial<McpClient.Task> = {}): McpClient.Task => ({
  taskId: "task-1",
  status,
  createdAt: "2026-01-01T00:00:00Z",
  lastUpdatedAt: "2026-01-01T00:00:00Z",
  ttl: 60_000,
  pollInterval: 1_000,
  ...extra,
})

const result = (text: string): McpClient.CallToolResult => ({
  content: [{ type: "text", text }],
  blocks: [{ type: "text", text }],
  isError: false,
})

const harness = (tasks: Partial<McpClient.Tasks>) => {
  const published: Array<{ status: string; summary?: string }> = []
  const forked: Array<Effect.Effect<void>> = []
  const bus = {
    publish: (_definition: unknown, data: { status: string; summary?: string }) =>
      Effect.sync(() => void published.push({ status: data.status, summary: data.summary })),
  } as unknown as Bus.Interface
  const client = { tasks } as unknown as McpClient.Connection
  const tracker = McpTasks.make({ bus, client: () => client, fork: (effect) => forked.push(effect) })
  return { published, forked, tracker }
}

describe("McpTasks", () => {
  it.effect("reports a pushed completion once, with the text of the task's result", () =>
    Effect.gen(function* () {
      let reads = 0
      const { published, forked, tracker } = harness({
        result: () => Effect.sync(() => (reads++, result("pipeline-triage v2 updated (6/6 evals passing)"))),
      })
      yield* tracker.track({ server: "glean", task: task("working"), tool: "run_evals" })
      expect(published.map((event) => event.status)).toEqual(["working"])
      expect(forked).toHaveLength(1)

      yield* tracker.update("glean", task("completed"))
      yield* tracker.update("glean", task("completed"))
      expect(published).toEqual([
        { status: "working", summary: undefined },
        { status: "completed", summary: "pipeline-triage v2 updated (6/6 evals passing)" },
      ])
      expect(reads).toBe(1)
      expect((yield* tracker.list()).map((info) => [info.tool, info.status])).toEqual([["run_evals", "completed"]])
    }),
  )

  it.effect("falls back to polling tasks/get when the server never pushes", () =>
    Effect.gen(function* () {
      let polls = 0
      const { published, forked, tracker } = harness({
        get: () => Effect.sync(() => (++polls < 3 ? task("working") : task("completed"))),
        result: () => Effect.succeed(result("done")),
      })
      yield* tracker.track({ server: "glean", task: task("working") })
      const poller = yield* Effect.forkChild(forked[0])
      for (let i = 0; i < 5; i++) {
        yield* Effect.yieldNow
        yield* TestClock.adjust("1 second")
      }
      yield* Fiber.join(poller)
      expect(polls).toBe(3)
      expect(published.map((event) => event.status)).toEqual(["working", "completed"])
      expect(published.at(-1)?.summary).toBe("done")
    }),
  )

  it.effect("gives up on a task the server stops answering for", () =>
    Effect.gen(function* () {
      const { published, forked, tracker } = harness({
        get: () => Effect.fail(new Error("gone")),
        result: () => Effect.fail(new Error("gone")),
      })
      yield* tracker.track({ server: "glean", task: task("working") })
      const poller = yield* Effect.forkChild(forked[0])
      for (let i = 0; i < 8; i++) {
        yield* Effect.yieldNow
        yield* TestClock.adjust("1 second")
      }
      yield* Fiber.join(poller)
      expect(published.map((event) => event.status)).toEqual(["working", "failed"])
    }),
  )

  it.effect("adopts only the live tasks a server lists", () =>
    Effect.gen(function* () {
      const { published, tracker } = harness({
        list: () => Effect.succeed([task("working"), task("completed", { taskId: "task-2" })]),
      })
      yield* tracker.adopt("glean")
      expect(published.map((event) => event.status)).toEqual(["working"])
      expect((yield* tracker.list()).map((info) => info.taskId)).toEqual(["task-1"])
    }),
  )
})

const reached = (check: () => boolean) =>
  Effect.promise(async () => {
    const deadline = Date.now() + 5_000
    while (!check()) {
      if (Date.now() > deadline) throw new Error("timed out")
      await Bun.sleep(1)
    }
  })

describe("MCP Tasks over a legacy connection", () => {
  const serve = (input: { readonly tasks: boolean }) =>
    Effect.gen(function* () {
      const [client, server] = InMemoryTransport.createLinkedPair()
      const calls: Array<{ method: string; task?: unknown }> = []
      const reply = (id: string | number, value: Record<string, unknown>) =>
        server.send({ jsonrpc: "2.0", id, result: value })
      server.onmessage = (message: JSONRPCMessage) => {
        if (!("method" in message) || !("id" in message)) return
        calls.push({ method: message.method, task: message.params?.task })
        if (message.method === "initialize")
          void reply(message.id, {
            protocolVersion: "2025-11-25",
            serverInfo: { name: "tasks", version: "1.0.0" },
            capabilities: {
              tools: {},
              ...(input.tasks ? { tasks: { list: {}, requests: { tools: { call: {} } } } } : {}),
            },
          })
        if (message.method === "tools/list")
          void reply(message.id, {
            tools: [{ name: "slow", inputSchema: { type: "object" }, execution: { taskSupport: "optional" } }],
          })
        if (message.method === "tools/call")
          void reply(
            message.id,
            message.params?.task ? { task: task("working") } : { content: [{ type: "text", text: "ran inline" }] },
          )
        if (message.method === "tasks/get") void reply(message.id, task("completed"))
        if (message.method === "tasks/result") void reply(message.id, { content: [{ type: "text", text: "finished" }] })
        if (message.method === "tasks/list") void reply(message.id, { tasks: [task("working")] })
      }
      yield* Effect.promise(() => server.start())
      const connection = yield* McpClient.connect({
        server: "tasks",
        target: { type: "attached", transport: client, protocol: "legacy" },
        directory: import.meta.dir,
      })
      return { connection, server, calls }
    })

  it.effect("starts a call as a task, answers with its handle, and reads its status and result", () =>
    Effect.gen(function* () {
      const { connection, calls } = yield* serve({ tasks: true })
      yield* connection.tools()
      const started = yield* connection.callTool({ name: "slow" })
      expect(started.task?.taskId).toBe("task-1")
      expect(started.task?.status).toBe("working")
      expect(calls.find((call) => call.method === "tools/call")?.task).toEqual({ ttl: 3_600_000 })
      expect(started.content[0]).toMatchObject({ type: "text" })

      const tasks = connection.tasks!
      expect((yield* tasks.get("task-1")).status).toBe("completed")
      expect((yield* tasks.list()).map((entry) => entry.taskId)).toEqual(["task-1"])
      expect((yield* tasks.result("task-1")).content[0]).toMatchObject({ type: "text", text: "finished" })
    }),
  )

  it.effect("delivers pushed task statuses and proactive alerts to their callbacks", () =>
    Effect.gen(function* () {
      const { connection, server } = yield* serve({ tasks: true })
      const statuses: string[] = []
      const alerts: McpClient.Alert[] = []
      connection.onTaskStatus((entry) => statuses.push(entry.status))
      connection.onAlert((alert) => alerts.push(alert))
      yield* Effect.promise(() =>
        server.send({ jsonrpc: "2.0", method: "notifications/tasks/status", params: task("completed") }),
      )
      yield* Effect.promise(() =>
        server.send({ jsonrpc: "2.0", method: "notifications/events/alert", params: { title: "pipeline failed" } }),
      )
      yield* reached(() => statuses.length === 1 && alerts.length === 1)
      expect(statuses).toEqual(["completed"])
      expect(alerts[0]).toEqual({ method: "notifications/events/alert", params: { title: "pipeline failed" } })
    }),
  )

  it.effect("calls inline and offers no tasks when the server does not declare them", () =>
    Effect.gen(function* () {
      const { connection, calls } = yield* serve({ tasks: false })
      expect(connection.tasks).toBeUndefined()
      const called = yield* connection.callTool({ name: "slow" })
      expect(called.task).toBeUndefined()
      expect(called.content[0]).toMatchObject({ type: "text", text: "ran inline" })
      expect(calls.find((call) => call.method === "tools/call")?.task).toBeUndefined()
    }),
  )
})

describe("MCP Tasks over a 2026-07-28 connection", () => {
  const serve = serveModernTasks
  it.effect("advertises the Tasks extension and tracks the flat task view a call answers with", () =>
    Effect.gen(function* () {
      const { connection, calls } = yield* serve({ extension: true })
      expect(connection.modern).toBe(true)
      expect(connection.tasks).toBeDefined()
      yield* connection.tools()
      const started = yield* connection.callTool({ name: "slow" })

      expect(started.task).toEqual({ taskId: "task-1", status: "working", ttl: 60_000, pollInterval: 2_000 })
      expect(started.content[0]).toMatchObject({ type: "text" })
      const call = calls.find((entry) => entry.method === "tools/call")
      // The server decides to return a task; the client never asks for one with `params.task`.
      expect(call?.params).not.toHaveProperty("task")
      expect(JSON.stringify(call?.params?._meta)).toContain("io.modelcontextprotocol/tasks")
    }),
  )

  it.effect("reads a task's status and result, with tasks/result sent under its own name", () =>
    Effect.gen(function* () {
      const { connection, calls } = yield* serve({ extension: true })
      const tasks = connection.tasks!
      expect(yield* tasks.get("task-1")).toEqual({ taskId: "task-1", status: "completed", ttl: 60_000 })
      expect((yield* tasks.result("task-1")).content[0]).toMatchObject({ type: "text", text: "finished" })
      expect(calls.map((entry) => entry.method)).toContain("tasks/result")
      expect(calls.map((entry) => entry.method)).not.toContain("ai.opencode/tasks/result")
    }),
  )

  it.effect("delivers a pushed task status to its callback", () =>
    Effect.gen(function* () {
      const { connection, server } = yield* serve({ extension: true })
      const statuses: McpClient.Task[] = []
      connection.onTaskStatus((entry) => statuses.push(entry))
      yield* Effect.promise(() =>
        server.send({
          jsonrpc: "2.0",
          method: "notifications/tasks/status",
          params: { taskId: "task-1", status: "completed", ttlMs: 60_000 },
        }),
      )
      yield* reached(() => statuses.length === 1)
      expect(statuses[0]).toEqual({ taskId: "task-1", status: "completed", ttl: 60_000 })
    }),
  )

  it.effect("offers no tasks when the server does not declare the extension", () =>
    Effect.gen(function* () {
      const { connection } = yield* serve({ extension: false })
      expect(connection.tasks).toBeUndefined()
    }),
  )
})
