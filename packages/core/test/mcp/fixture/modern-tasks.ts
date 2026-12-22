import { InMemoryTransport, type JSONRPCMessage } from "@modelcontextprotocol/client"
import { McpClient } from "@opencode/core/mcp/client"
import { Effect } from "effect"

/**
 * A 2026-07-28 MCP server over an in-memory transport that offers the Tasks extension. A call from a client that
 * advertises it answers with a flat task view; `tasks/get` says the task completed and `tasks/result` has its result.
 */
const CAPABILITIES = "io.modelcontextprotocol/clientCapabilities"
export const serveModernTasks = (input: { readonly extension: boolean }) =>
  Effect.gen(function* () {
    const [client, server] = InMemoryTransport.createLinkedPair()
    const calls: Array<{ method: string; params?: Record<string, unknown> }> = []
    const reply = (id: string | number, value: Record<string, unknown>) =>
      server.send({ jsonrpc: "2.0", id, result: { resultType: "complete", ...value } })
    server.onmessage = (message: JSONRPCMessage) => {
      if (!("method" in message) || !("id" in message)) return
      calls.push({ method: message.method, params: message.params })
      if (message.method === "server/discover")
        void reply(message.id, {
          _meta: { "io.modelcontextprotocol/serverInfo": { name: "tasks", version: "1.0.0" } },
          supportedVersions: ["2026-07-28"],
          capabilities: {
            tools: {},
            ...(input.extension ? { extensions: { "io.modelcontextprotocol/tasks": {} } } : {}),
          },
        })
      if (message.method === "tools/list")
        void reply(message.id, {
          tools: [{ name: "slow", inputSchema: { type: "object" } }],
          ttlMs: 0,
          cacheScope: "private",
        })
      if (message.method === "tools/call") {
        const meta = message.params?._meta as Record<string, { extensions?: Record<string, unknown> }> | undefined
        const follows = meta?.[CAPABILITIES]?.extensions?.["io.modelcontextprotocol/tasks"] !== undefined
        void (follows
          ? server.send({
              jsonrpc: "2.0",
              id: message.id,
              result: {
                resultType: "task",
                taskId: "task-1",
                status: "working",
                ttlMs: 60_000,
                pollIntervalMs: 2_000,
              },
            })
          : reply(message.id, { content: [{ type: "text", text: "ran inline" }] }))
      }
      if (message.method === "tasks/get")
        void server.send({
          jsonrpc: "2.0",
          id: message.id,
          result: { resultType: "task", taskId: "task-1", status: "completed", ttlMs: 60_000 },
        })
      if (message.method === "tasks/result") void reply(message.id, { content: [{ type: "text", text: "finished" }] })
    }
    yield* Effect.promise(() => server.start())
    const connection = yield* McpClient.connect({
      server: "tasks",
      target: { type: "attached", transport: client, protocol: "2026-07-28" },
      directory: import.meta.dir,
    })
    return { connection, server, calls }
  })
