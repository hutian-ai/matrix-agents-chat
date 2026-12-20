import { MsgType, type MatrixClient } from "matrix-js-sdk";
import { readHistory, threadOf } from "../../src/message.js";
import { readHostActivity } from "../host-activity.js";
import type { AgentProfile } from "../agents.js";

type Hit = {
  eventId: string;
  thread: string | undefined;
  timestamp: number;
  author: string;
  title: string;
  file?: { kind: "attachment" | "output"; id: string };
};

export async function searchRoom(
  human: MatrixClient,
  agents: Map<string, AgentProfile>,
  roomId: string,
  query: string,
  from?: string,
  signal?: AbortSignal,
) {
  const page = await readHistory(human, {
    roomId,
    limit: 60,
    ...(from ? { from } : {}),
  });
  const hits: Hit[] = [];
  let incomplete = false;
  for (const event of page.events) {
    signal?.throwIfAborted();
    const content = event.content;
    if (
      content?.msgtype !== MsgType.Text ||
      typeof content.body !== "string" ||
      content["m.relates_to"]?.rel_type === "m.replace"
    )
      continue;
    const agent = agents.get(event.sender);
    const base = {
      eventId: event.event_id,
      thread: threadOf(event),
      author:
        event.sender === human.getSafeUserId()
          ? "你"
          : (agent?.name ?? event.sender),
      timestamp: event.origin_server_ts,
    };
    const body = content.body.replace(/\s+/gu, " ").trim();
    const match = body.toLowerCase().indexOf(query);
    if (match !== -1) {
      const start = Math.max(0, match - 12);
      hits.push({
        ...base,
        title:
          (start ? "…" : "") + body.slice(start, match + query.length + 84),
      });
    }
    const addFile = (
      kind: "output" | "attachment",
      id: unknown,
      name: unknown,
    ) => {
      if (
        typeof id === "string" &&
        typeof name === "string" &&
        name.toLowerCase().includes(query)
      )
        hits.push({ ...base, title: name, file: { kind, id } });
    };
    const attachments = content["org.hutian.agents-chat.attachments"];
    if (Array.isArray(attachments))
      for (const file of attachments)
        addFile("attachment", file?.id, file?.name);
    const requestId = content["m.relates_to"]?.["m.in_reply_to"]?.event_id;
    if (agent && typeof requestId === "string") {
      try {
        const activity = await readHostActivity(
          agent.client,
          roomId,
          requestId,
        );
        for (const file of activity?.outputs ?? [])
          addFile("output", file.reference, file.name);
      } catch {
        incomplete = true;
      }
    }
  }
  return {
    hits,
    incomplete,
    next: page.nextCursor !== from ? page.nextCursor : null,
  };
}
