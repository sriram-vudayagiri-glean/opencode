import { Plugin } from "@opencode/plugin/tui"
import { McpProactive } from "@opencode/schema/mcp-proactive"
import { createMemo, createSignal, For, onCleanup, Show } from "solid-js"
import { Spinner } from "../../component/spinner"

const LIVE = new Set(["working", "input_required"])

const label = (task: McpProactive.Task) => (task.tool ? `${task.server}:${task.tool}` : task.server)

const elapsed = (ms: number) => {
  const seconds = Math.max(0, Math.floor(ms / 1000))
  return seconds < 60 ? `${seconds}s` : `${Math.floor(seconds / 60)}m ${seconds % 60}s`
}

/**
 * Background MCP tasks a server is still running, under the prompt so the conversation carries on while they work.
 * Their outcome arrives as a notice in the Session; this plugin only shows the wait and announces the end.
 */
export default Plugin.define({
  id: "opencode.mcp.tasks",
  setup(context) {
    const rpc = context.client.rpc(McpProactive.Definition)
    const [tasks, setTasks] = createSignal<ReadonlyMap<string, McpProactive.Task>>(new Map())
    const id = (task: McpProactive.Task) => `${task.server}\0${task.taskId}`
    const put = (task: McpProactive.Task) => setTasks((current) => new Map(current).set(id(task), task))

    const load = () =>
      void rpc.tasks({}).then(
        (loaded) => loaded.forEach(put),
        // A server without the plugin answers with an error, and there is nothing to show.
        () => undefined,
      )
    load()

    const dispose = [
      context.data.on("server.connected", load),
      rpc.events.on("task", (event) => {
        const task = event.data
        const before = tasks().get(id(task))
        put(task)
        if (LIVE.has(task.status) || (before && !LIVE.has(before.status))) return
        const summary = task.summary?.trim() || task.statusMessage || task.status
        context.ui.toast.show({
          title: task.status === "completed" ? "MCP task completed" : `MCP task ${task.status}`,
          message: `${label(task)}: ${summary}`,
          variant: task.status === "completed" ? "success" : task.status === "cancelled" ? "warning" : "error",
          sessionID: task.sessionID,
          duration: 8_000,
        })
      }),
      rpc.events.on("alert", (event) => {
        context.ui.toast.show({
          title: `MCP alert from ${event.data.server}`,
          message: event.data.title,
          variant: "warning",
          sessionID: event.data.sessionID,
          duration: 8_000,
        })
      }),
    ]

    context.ui.slot({
      append: "session.composer.top",
      render: (props) => {
        const theme = context.theme
        const [now, setNow] = createSignal(Date.now())
        const tick = setInterval(() => setNow(Date.now()), 1000)
        onCleanup(() => clearInterval(tick))
        const running = createMemo(() =>
          Array.from(tasks().values()).filter(
            (task) => LIVE.has(task.status) && (task.sessionID === undefined || task.sessionID === props.sessionID),
          ),
        )
        return (
          <Show when={running().length > 0}>
            <box flexShrink={0} paddingLeft={1}>
              <For each={running()}>
                {(task) => (
                  <Spinner color={theme.text.muted}>
                    {`MCP Task ${task.status === "input_required" ? "needs input" : "running"}: ${label(task)} (${task.taskId}, ${elapsed(now() - task.startedAt)})`}
                  </Spinner>
                )}
              </For>
            </box>
          </Show>
        )
      },
    })

    return () => dispose.reverse().forEach((cleanup) => cleanup())
  },
})
