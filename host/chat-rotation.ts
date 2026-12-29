import {
  workspaceModelDriver,
  workspaceModelFor,
} from "@hutian-device/protocol/workspace-model";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";

// Keep headroom for the next user message and tools in the 1536 KiB callback.
const defaults = {
  softMessages: 800,
  hardMessages: 2000,
  softBytes: 1024 * 1024,
  hardBytes: 1280 * 1024,
  idleMinutes: 30,
  ageDays: 30,
  minAgeMessages: 40,
  hardTokens: 100_000,
};

export function rotationPolicy(provider: unknown, model: unknown, raw: string) {
  if (provider !== workspaceModelDriver || !workspaceModelFor(provider, model))
    return;
  if (!raw) return defaults;
  const values = JSON.parse(raw);
  if (
    !values ||
    typeof values !== "object" ||
    Array.isArray(values) ||
    Object.entries(values).some(
      ([key, v]) =>
        !Object.hasOwn(defaults, key) ||
        typeof v !== "number" ||
        !Number.isSafeInteger(v) ||
        v < (["idleMinutes", "hardTokens"].includes(key) ? 0 : 1),
    )
  )
    throw Error("invalid_chat_rotation");
  const limits: typeof defaults = { ...defaults, ...values };
  if (
    limits.softMessages > limits.hardMessages ||
    limits.softBytes > limits.hardBytes ||
    limits.hardBytes >= 1536 * 1024
  )
    throw Error("invalid_chat_rotation");
  return limits;
}

// A driver with native compaction owns its own window. This check runs only
// after the preceding delivery is confirmed, under the existing dispatch lock.
export function rotationReason(
  limits: ReturnType<typeof rotationPolicy>,
  window:
    | { messages: number; bytes: number; tokens?: number; startedAt: number }
    | undefined,
  deliveredAt: number | undefined,
  now = Date.now(),
) {
  if (!limits || !window) return;
  if (limits.hardTokens && window.tokens && window.tokens >= limits.hardTokens)
    return "tokens";
  if (
    window.messages >= limits.hardMessages ||
    window.bytes >= limits.hardBytes
  )
    return "hard";
  if (!deliveredAt || now - deliveredAt < limits.idleMinutes * 60_000) return;
  if (
    window.messages >= limits.softMessages ||
    window.bytes >= limits.softBytes
  )
    return "idle";
  if (
    window.messages >= limits.minAgeMessages &&
    now - window.startedAt >= limits.ageDays * 86400_000
  )
    return "age";
}

type Event = {
  event_id: string;
  sender: string;
  content: {
    body?: unknown;
    "m.relates_to"?: { "m.in_reply_to"?: { event_id?: string } };
  };
};

function excerpt(text: string) {
  const chars = Array.from(text);
  return chars.length <= 800
    ? text
    : chars.slice(0, 480).join("") + "…[节选]…" + chars.slice(-300).join("");
}

// Intersect readable room history with delivered jobs. A reply edge by
// itself neither proves delivery by this host nor identifies its audience.
export async function confirmedExcerpts(
  events: Event[],
  user: string,
  agent: string,
  handoffScope: string,
  locate: (id: string) => { directory: string; scope: string },
) {
  const turns: {
    input: string;
    reply: string;
    question: string;
    answer: string;
  }[] = [];
  let bytes = 0;
  for (const [index, reply] of [...events.entries()].reverse()) {
    if (reply.sender !== agent || typeof reply.content.body !== "string")
      continue;
    const id = reply.content["m.relates_to"]?.["m.in_reply_to"]?.event_id;
    if (!id) continue;
    const input = events
      .slice(0, index)
      .find((e) => e.event_id === id && e.sender === user);
    if (!input || typeof input.content.body !== "string") continue;
    const { directory, scope } = locate(id);
    const job = await readFile(resolve(directory, "job.json"), "utf8")
      .then((text) => JSON.parse(text))
      .catch(() => null);
    if (
      !job?.deliveredAt ||
      job.scope !== scope ||
      job.handoffScope !== handoffScope ||
      job.replyEventId !== reply.event_id
    )
      continue;
    const turn = {
      input: id,
      reply: reply.event_id,
      question: excerpt(input.content.body),
      answer: excerpt(reply.content.body),
    };
    bytes += Buffer.byteLength(JSON.stringify(turn)) + 1;
    if (bytes > 12 * 1024) break;
    turns.unshift(turn);
    if (turns.length === 6) break;
  }
  return turns;
}
