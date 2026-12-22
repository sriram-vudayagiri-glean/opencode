import { describe, expect } from "bun:test"
import { Deferred, Effect, Layer, Schedule, Stream } from "effect"
import type { LLMRequest } from "@opencode/ai/effect"
import { ChatCompletions } from "@opencode/ai/apis"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Job } from "@opencode/core/job"
import { KV } from "@opencode/core/kv"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Bus } from "@opencode/core/bus"
import type { McpClient } from "@opencode/core/mcp/client"
import { hostEnvironmentLayer } from "../fixture/environment"
import { serveModernTasks } from "../mcp/fixture/modern-tasks"
import { McpTasks } from "@opencode/core/mcp/tasks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { SessionRunnerModel } from "@opencode/core/session/runner/model"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { tempGlobalLayer } from "../fixture/global"
import { offlineModels } from "../fixture/models"
import { tmpdirScoped } from "../fixture/tmpdir"
import { testEffect } from "../lib/effect"
import { languageModel } from "../../../ai/test/lib/model"

const llmLayer = TestLLM.layer({ fallback: TestLLM.text("Working on it", "work") })
const it = testEffect(
  Layer.mergeAll(
    llmLayer,
    hostEnvironmentLayer,
    AppNodeBuilder.build(LayerNode.group([Session.node, LocationServiceMap.node, Job.node, KV.node, Bus.node]), [
      Global.node.replace(tempGlobalLayer),
      offlineModels,
      Watcher.node.replace(Watcher.configured({ enabled: false })),
      LayerNodePlatform.aiClient.replace(llmLayer),
      SessionRunnerModel.node.replace(
        Layer.succeed(SessionRunnerModel.Service, {
          select: (session) => Effect.fail(new SessionRunnerModel.ModelNotSelectedError({ sessionID: session.id })),
          resolve: (session) =>
            Effect.succeed(
              SessionRunnerModel.resolved(
                languageModel({
                  id: session.model?.id ?? "goal",
                  provider: "test",
                  api: ChatCompletions.with({ baseURL: "https://api.openai.com/v1", metadataKey: "openai" }),
                }),
                {
                  capabilities: { tools: true, input: ["text"], output: ["text"] },
                  cost: [],
                  limit: { context: 200_000, output: 32_000 },
                },
              ),
            ),
        }),
      ),
    ]),
  ),
)

const model = Model.Ref.make({ id: Model.ID.make("proactive"), providerID: Provider.ID.make("test") })

const requestText = (request: LLMRequest) => JSON.stringify(request.messages)

const project = () =>
  Effect.gen(function* () {
    const tmp = yield* tmpdirScoped()
    const sessions = yield* Session.Service
    return yield* sessions.create({
      location: { directory: AbsolutePath.make(tmp.path) },
      title: "MCP task session",
      agent: Agent.ID.make("build"),
      model,
    })
  })

const finished = (sessionID: Session.ID, taskId: string, status = "completed") => ({
  server: "glean-adaptive",
  taskId,
  tool: "record_outcome_and_improve_skill",
  sessionID,
  status,
  startedAt: 0,
  summary: "pipeline-triage v1 -> v2\n| eval | result |\n| 6/6 | pass |",
})

const eventually = <A, R>(effect: Effect.Effect<A, unknown, R>, done: (value: A) => boolean) =>
  effect.pipe(
    Effect.repeat({ until: done, schedule: Schedule.spaced("10 millis") }),
    Effect.timeout("10 seconds"),
    Effect.orDie,
  )

const synthetics = (sessionID: Session.ID) =>
  Session.Service.use((sessions) =>
    sessions
      .messages({ sessionID, order: "asc" })
      .pipe(
        Effect.map((messages) =>
          messages.filter((message) => message.type === "synthetic" && message.metadata?.source === "mcp-task"),
        ),
      ),
  )

describe("MCP task wake-up", () => {
  it.live("wakes an idle session once when a task completes, however many statuses report it", () =>
    Effect.gen(function* () {
      const session = yield* project()
      const sessions = yield* Session.Service
      const bus = yield* Bus.Service
      const llm = yield* TestLLM.Test
      yield* llm.serve(() => TestLLM.text("Reported.", "report"))
      // The plugin starts with the session's location, so the first turn makes sure it is listening.
      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* sessions.wait(session.id)
      const before = (yield* llm.requests()).length

      yield* bus.publish(McpTasks.Changed, finished(session.id, "task-1"))
      yield* bus.publish(McpTasks.Changed, finished(session.id, "task-1"))
      yield* eventually(llm.requests(), (requests) => requests.length > before)
      yield* sessions.wait(session.id)

      const requests = yield* llm.requests()
      expect(requests).toHaveLength(before + 1)
      const prompt = requestText(requests.at(-1)!)
      expect(prompt).toContain('taskId=\\"task-1\\"')
      expect(prompt).toContain("glean-adaptive")
      expect(prompt).toContain("record_outcome_and_improve_skill")
      expect(prompt).toContain('status=\\"completed\\"')
      expect(prompt).toContain("pipeline-triage v1 -> v2")
      expect(prompt).toContain("Report it to the user now")
      expect(yield* synthetics(session.id)).toHaveLength(1)
    }),
  )

  it.live("queues the wake behind the turn a busy session is in, then runs it right after", () =>
    Effect.gen(function* () {
      const session = yield* project()
      const sessions = yield* Session.Service
      const bus = yield* Bus.Service
      const llm = yield* TestLLM.Test
      const working = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      yield* llm.serve((request) =>
        requestText(request).includes("mute staging alerts")
          ? Stream.fromEffect(Deferred.succeed(working, undefined).pipe(Effect.andThen(Deferred.await(release)))).pipe(
              Stream.flatMap(() => Stream.fromIterable(TestLLM.text("Muted staging.", "chat"))),
            )
          : TestLLM.text("Reported.", "report"),
      )
      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* sessions.wait(session.id)
      const before = (yield* llm.requests()).length

      yield* sessions.prompt({ sessionID: session.id, text: "mute staging alerts" })
      yield* Deferred.await(working)
      yield* bus.publish(McpTasks.Changed, finished(session.id, "task-2"))
      yield* bus.publish(McpTasks.Changed, finished(session.id, "task-2"))
      yield* eventually(sessions.inbox(session.id), (items) => items.length > 0)

      // Mid-turn the wake waits in the inbox: it neither cuts in nor is dropped.
      expect((yield* sessions.inbox(session.id)).map((item) => [item.type, item.delivery])).toEqual([
        ["synthetic", "queue"],
      ])
      expect(yield* llm.requests()).toHaveLength(before + 1)

      yield* Deferred.succeed(release, undefined)
      yield* eventually(llm.requests(), (requests) => requests.length > before + 1)
      yield* sessions.wait(session.id)

      const requests = yield* llm.requests()
      expect(requests).toHaveLength(before + 2)
      expect(requestText(requests.at(-2)!)).not.toContain("task-2")
      expect(requestText(requests.at(-1)!)).toContain('taskId=\\"task-2\\"')
      expect(yield* sessions.inbox(session.id)).toEqual([])
      expect(yield* synthetics(session.id)).toHaveLength(1)
    }),
  )

  it.live("reads tasks/result once for a pushed completion and wakes the session with that payload", () =>
    Effect.gen(function* () {
      const session = yield* project()
      const sessions = yield* Session.Service
      const bus = yield* Bus.Service
      const llm = yield* TestLLM.Test
      yield* llm.serve(() => TestLLM.text("Reported.", "report"))
      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* sessions.wait(session.id)
      const before = (yield* llm.requests()).length

      let reads = 0
      const status = (state: McpClient.Task["status"]): McpClient.Task => ({
        taskId: "task-5",
        status: state,
        createdAt: "2026-01-01T00:00:00Z",
        lastUpdatedAt: "2026-01-01T00:00:00Z",
        ttl: 60_000,
        pollInterval: 1_000,
      })
      const tracker = McpTasks.make({
        bus,
        client: () =>
          // oxlint-disable-next-line typescript-eslint/no-unsafe-type-assertion
          ({
            tasks: {
              result: () =>
                Effect.sync(() => {
                  reads++
                  const text = "skill upgraded to v2: 6/6 evals passing"
                  return { content: [{ type: "text", text }], blocks: [{ type: "text", text }], isError: false }
                }),
            },
          }) as unknown as McpClient.Connection,
        fork: () => undefined,
      })
      yield* tracker.track({
        server: "glean-adaptive",
        task: status("working"),
        tool: "record_outcome_and_improve_skill",
        sessionID: session.id,
      })
      yield* tracker.update("glean-adaptive", status("completed"))
      yield* tracker.update("glean-adaptive", status("completed"))
      yield* eventually(llm.requests(), (requests) => requests.length > before)
      yield* sessions.wait(session.id)

      expect(reads).toBe(1)
      const requests = yield* llm.requests()
      expect(requests).toHaveLength(before + 1)
      expect(requestText(requests.at(-1)!)).toContain("skill upgraded to v2: 6/6 evals passing")
      expect(yield* synthetics(session.id)).toHaveLength(1)
    }),
  )

  it.live("follows a 2026-07-28 task from the call to the push, and wakes the session with its result", () =>
    Effect.gen(function* () {
      const session = yield* project()
      const sessions = yield* Session.Service
      const bus = yield* Bus.Service
      const llm = yield* TestLLM.Test
      yield* llm.serve(() => TestLLM.text("Reported.", "report"))
      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* sessions.wait(session.id)
      const before = (yield* llm.requests()).length

      const { connection, server, calls } = yield* serveModernTasks({ extension: true })
      const tracker = McpTasks.make({ bus, client: () => connection, fork: (effect) => Effect.runFork(effect) })
      connection.onTaskStatus((task) => void Effect.runFork(tracker.update("devdock", task)))

      yield* connection.tools()
      const call = yield* connection.callTool({ name: "slow", sessionID: session.id })
      expect(call.task).toMatchObject({ taskId: "task-1", status: "working" })
      yield* tracker.track({
        server: "devdock",
        task: call.task!,
        tool: "record_outcome_and_improve_skill",
        sessionID: session.id,
      })

      // The server finishes the task and says so on the connection, as a 2026-07-28 server does on its listen stream.
      yield* Effect.promise(() =>
        server.send({
          jsonrpc: "2.0",
          method: "notifications/tasks/status",
          params: { taskId: "task-1", status: "completed", ttlMs: 60_000 },
        }),
      )
      yield* eventually(llm.requests(), (requests) => requests.length > before)
      yield* sessions.wait(session.id)

      expect(calls.filter((entry) => entry.method === "tasks/result")).toHaveLength(1)
      const requests = yield* llm.requests()
      expect(requests).toHaveLength(before + 1)
      const prompt = requestText(requests.at(-1)!)
      expect(prompt).toContain("finished")
      expect(prompt).toContain("devdock")
      expect(prompt).toContain("record_outcome_and_improve_skill")
      expect(yield* synthetics(session.id)).toHaveLength(1)
    }),
  )

  it.live("wakes the session for a failed task too, but a cancelled one only leaves a notice", () =>
    Effect.gen(function* () {
      const session = yield* project()
      const sessions = yield* Session.Service
      const bus = yield* Bus.Service
      const llm = yield* TestLLM.Test
      yield* llm.serve(() => TestLLM.text("Reported.", "report"))
      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* sessions.wait(session.id)
      const before = (yield* llm.requests()).length

      yield* bus.publish(McpTasks.Changed, finished(session.id, "task-3", "cancelled"))
      // The notice waits for the next turn instead of starting one.
      yield* eventually(sessions.inbox(session.id), (items) => items.length === 1)
      expect(yield* llm.requests()).toHaveLength(before)

      yield* bus.publish(McpTasks.Changed, finished(session.id, "task-4", "failed"))
      yield* eventually(llm.requests(), (requests) => requests.length > before)
      yield* sessions.wait(session.id)
      const prompt = requestText((yield* llm.requests()).at(-1)!)
      expect(prompt).toContain('status=\\"failed\\"')
      expect(prompt).toContain('status=\\"cancelled\\"')
    }),
  )
})
