import type { Transport } from "@modelcontextprotocol/client"
import { isRecord } from "@opencode/util/record"

/** The 2026-07-28 Tasks extension, advertised by the client in `extensions` and by a server that offers tasks. */
export const TASKS_EXTENSION = "io.modelcontextprotocol/tasks"

/** Where a `tools/call` result that was a task view carries the task once it has passed the SDK. */
export const TASK_META = "ai.opencode/task"

// The SDK refuses to send `tasks/result` and `tasks/list` on a 2026-07-28 connection because the core spec dropped them
// there, yet servers that keep them for the extension still answer. These names are not spec methods, so the SDK sends
// them as they are, and the transport wrapper puts the real name on the wire.
export const TASK_RESULT_METHOD = "ai.opencode/tasks/result"
export const TASK_LIST_METHOD = "ai.opencode/tasks/list"
// A 2026-07-28 client drops `notifications/tasks/status` as a notification from the era before it, so it is renamed on
// the way in and the handler listens under this name.
export const TASK_STATUS_METHOD = "ai.opencode/notifications/tasks/status"
const WIRE_METHODS: Readonly<Record<string, string>> = {
  [TASK_RESULT_METHOD]: "tasks/result",
  [TASK_LIST_METHOD]: "tasks/list",
}
const ADAPTED_METHODS = new Set(["tools/call", "tasks/get", "tasks/cancel", ...Object.keys(WIRE_METHODS)])

/** A task as a server reports it: `working` and `input_required` are live; `completed`, `failed` and `cancelled` are final. */
export type Task = {
  readonly taskId: string
  readonly status: string
  readonly statusMessage?: string
  readonly createdAt?: string
  readonly lastUpdatedAt?: string
  readonly ttl?: number | null
  readonly pollInterval?: number
}

const text = (value: unknown) => (typeof value === "string" ? value : undefined)
const duration = (...values: ReadonlyArray<unknown>) =>
  values.find((value): value is number => typeof value === "number" && Number.isFinite(value))

/**
 * Reads a task from either wire shape: the 2025-11-25 object (`ttl`, `pollInterval`) or the 2026-07-28 flat view
 * (`ttlMs`, `pollIntervalMs`), normalizing the latter to the former.
 */
export const taskOf = (value: unknown): Task | undefined => {
  if (!isRecord(value)) return undefined
  const taskId = text(value.taskId)
  const status = text(value.status)
  if (taskId === undefined || status === undefined) return undefined
  const ttl = value.ttl === null || value.ttlMs === null ? null : duration(value.ttl, value.ttlMs)
  return {
    taskId,
    status,
    ...(text(value.statusMessage) === undefined ? {} : { statusMessage: text(value.statusMessage) }),
    ...(text(value.createdAt) === undefined ? {} : { createdAt: text(value.createdAt) }),
    ...(text(value.lastUpdatedAt) === undefined ? {} : { lastUpdatedAt: text(value.lastUpdatedAt) }),
    ...(ttl === undefined ? {} : { ttl }),
    ...(duration(value.pollInterval, value.pollIntervalMs) === undefined
      ? {}
      : { pollInterval: duration(value.pollInterval, value.pollIntervalMs) }),
  }
}

/**
 * The task a `tools/call` answered with, if it answered with one: a 2025-11-25 `CreateTaskResult` (`{ task }`), a
 * 2026-07-28 flat task view (`{ resultType: "task", taskId, status }`), or one the transport wrapper already unwrapped.
 */
export const taskHandle = (value: unknown): Task | undefined => {
  if (!isRecord(value)) return undefined
  const created = taskOf(value.task)
  if (created) return created
  if (isRecord(value._meta)) {
    const unwrapped = taskOf(value._meta[TASK_META])
    if (unwrapped) return unwrapped
  }
  if (value.resultType === "task" || (value.content === undefined && value.taskId !== undefined)) return taskOf(value)
  return undefined
}

const adapt = (method: string, result: unknown) => {
  if (!isRecord(result)) return result
  const type = result.resultType
  if (method === "tools/call") {
    const task = type === "task" ? taskOf(result) : undefined
    if (!task) return result
    // The SDK knows no `task` result type, so it gets an empty complete result that carries the task in its metadata.
    const meta = isRecord(result._meta) ? result._meta : {}
    return { resultType: "complete", content: [], _meta: { ...meta, [TASK_META]: task } }
  }
  // Task views and extension-era task results state a result type the SDK has no entry for, or none at all.
  return type === undefined || type === "task" ? { ...result, resultType: "complete" } : result
}

type Message = { readonly id?: unknown; readonly method?: unknown; readonly result?: unknown }

/**
 * Wraps a transport so 2026-07-28 Tasks work with an SDK that predates them: it renames the two request methods the SDK
 * will not send on that era, and lets a task view answer a call or task request instead of failing as an unknown
 * result type. Everything else passes through untouched, so a connection with no tasks is unaffected.
 */
export const taskAware = (transport: Transport): Transport => {
  const pending = new Map<unknown, string>()
  let receive: Transport["onmessage"]
  const inbound: NonNullable<Transport["onmessage"]> = (message, extra) => {
    if ((message as Message).method === "notifications/tasks/status") {
      receive?.({ ...message, method: TASK_STATUS_METHOD } as typeof message, extra)
      return
    }
    const reply = message as Message
    const method = reply.id === undefined || reply.method !== undefined ? undefined : pending.get(reply.id)
    if (method !== undefined) pending.delete(reply.id)
    receive?.(
      method === undefined || reply.result === undefined
        ? message
        : ({ ...message, result: adapt(method, reply.result) } as typeof message),
      extra,
    )
  }
  // A proxy rather than a wrapper object, so the SDK still sees the transport it was given, such as a stdio one.
  const members = (target: Transport): Record<PropertyKey, unknown> => target as unknown as Record<PropertyKey, unknown>
  const send = (target: Transport) => (message: Message, options?: unknown) => {
    const method = typeof message.method === "string" ? message.method : undefined
    const wire =
      method === undefined || message.id === undefined || !ADAPTED_METHODS.has(method)
        ? message
        : { ...message, method: WIRE_METHODS[method] ?? method }
    if (wire !== message && method !== undefined) pending.set(message.id, method)
    return target.send(wire as Parameters<Transport["send"]>[0], options as Parameters<Transport["send"]>[1])
  }
  return new Proxy(transport, {
    get(target, property) {
      if (property === "onmessage") return receive
      if (property === "send") return send(target)
      const value = members(target)[property]
      return typeof value === "function" ? value.bind(target) : value
    },
    set(target, property, value) {
      if (property === "onmessage") {
        receive = value as Transport["onmessage"]
        target.onmessage = receive === undefined ? undefined : inbound
        return true
      }
      members(target)[property] = value
      return true
    },
  })
}
