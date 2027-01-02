import {
  ClientPrefix,
  Direction,
  EventType,
  MatrixError,
  Method,
  MsgType,
  RelationType,
  type IRoomEvent,
  type IThreadBundledRelationship,
  type MatrixClient,
} from "matrix-js-sdk";
import { readHistory, threadOf } from "../../src/message.js";
import type { DirectoryRoom } from "./room-directory.js";

// Per-user room account data. The old m.fully_read is a legacy lower bound
// shared by every scope. Never advance it past another topic's unseen replies.
export const groupReadType = "org.hutian.agents-chat.discussion_reads";

export function supportsTopics(room: DirectoryRoom) {
  return (
    (room.kind === "group" || room.kind === "direct") &&
    !room.parentRoomId &&
    !room.externalWorkScope
  );
}

export function previewText(text: string) {
  return text
    .replace(
      /!?\[([^\]\r\n]*)\]\((<[^>\r\n]+>|(?:[^()\r\n]|\([^()\r\n]*\))+)\)/g,
      (_: string, label: string) => label || "附件",
    )
    .replace(/\s+/gu, " ")
    .trim()
    .slice(0, 200);
}

function textEvent(event: IRoomEvent) {
  return (
    event.type === EventType.RoomMessage &&
    event.content?.msgtype === MsgType.Text &&
    typeof event.content.body === "string" &&
    !!event.content.body.trim() &&
    event.content["m.relates_to"]?.rel_type !== "m.replace"
  );
}

interface Topic {
  rootId: string;
  title: string;
  author: string;
  authorAgentId?: string;
  replyCount: number;
  latestText: string;
  latestAuthor: string;
  latestAgentId?: string;
  latestAt: number;
  latestEventId: string;
  unread: number;
  firstUnreadId?: string;
}

type History = ReturnType<typeof readHistory>;

interface Reads {
  main?: string;
  topics?: Record<string, string>;
}

// /threads returns root events with bundled replies, independently of the
// currently loaded /messages page. Limits apply to one request, not one room.
async function roots(client: MatrixClient, roomId: string) {
  const all = new Map<string, IRoomEvent>();
  let from: string | undefined;
  do {
    const page = await client.http.authedRequest<{
      chunk: IRoomEvent[];
      next_batch?: string;
    }>(
      Method.Get,
      `/rooms/${encodeURIComponent(roomId)}/threads`,
      { limit: 100, include: "all", ...(from ? { from } : {}) },
      undefined,
      { prefix: ClientPrefix.V1 },
    );
    for (const root of page.chunk) {
      if (textEvent(root) && !threadOf(root)) all.set(root.event_id, root);
    }
    if (from && page.next_batch === from) throw Error("CHAT_INVALID_CURSOR");
    from = page.next_batch;
  } while (from);
  return all;
}

export function roomTopics(
  client: MatrixClient,
  agent: (id: string) => { id: string; name: string } | undefined,
) {
  const user = client.getSafeUserId();
  const display = (id: string) =>
    id === user ? "你" : (agent(id)?.name ?? id);
  const path = (id: string, type: string) =>
    `/user/${encodeURIComponent(user)}/rooms/${encodeURIComponent(id)}/account_data/${type}`;

  async function account<T>(room: string, type: string) {
    try {
      return await client.http.authedRequest<T>(Method.Get, path(room, type));
    } catch (error) {
      if (error instanceof MatrixError && error.errcode === "M_NOT_FOUND")
        return;
      throw error;
    }
  }

  // The end of the legacy event's zero-width context is an exclusive
  // lower bound for backward relation pages, including timestamp ties.
  async function afterLegacy(roomId: string, eventId: string) {
    try {
      const legacy = await client.http.authedRequest<{ end?: string }>(
        Method.Get,
        `/rooms/${encodeURIComponent(roomId)}/context/${encodeURIComponent(eventId)}`,
        { limit: 0, filter: JSON.stringify({ lazy_load_members: true }) },
      );
      return legacy.end;
    } catch (error) {
      if (error instanceof MatrixError && error.errcode === "M_NOT_FOUND")
        return;
      throw error;
    }
  }

  async function snapshot(room: DirectoryRoom, pageRead?: History) {
    const [index, reads, legacy, head] = await Promise.all([
      roots(client, room.id),
      account<Reads>(room.id, groupReadType),
      account<{ event_id: string }>(room.id, EventType.FullyRead),
      pageRead ?? readHistory(client, { roomId: room.id, limit: 24 }),
    ]);
    const topics = new Map<string, Topic>();
    const pending = new Set<string>();
    for (const root of index.values()) {
      const bundled: IThreadBundledRelationship | undefined =
        root.unsigned?.["m.relations"]?.["m.thread"];
      if (!bundled || !Number.isSafeInteger(bundled.count) || bundled.count < 1)
        continue;
      const latest = bundled.latest_event;
      if (!latest || !textEvent(latest) || threadOf(latest) !== root.event_id)
        continue;
      const rootId = root.event_id;
      const author = agent(root.sender);
      const responder = agent(latest.sender);
      topics.set(rootId, {
        rootId,
        title: previewText(root.content.body),
        author: display(root.sender),
        ...(author ? { authorAgentId: author.id } : {}),
        replyCount: bundled.count,
        latestText: previewText(latest.content.body),
        latestAuthor: display(latest.sender),
        ...(responder ? { latestAgentId: responder.id } : {}),
        latestAt: latest.origin_server_ts,
        latestEventId: latest.event_id,
        unread: 0,
      });
      if (latest.sender !== user && latest.event_id !== reads?.topics?.[rootId])
        pending.add(rootId);
    }

    // A coalesced directory change may end with an unrelated newer message.
    // Only consider events already classified as unread in their own scope.
    // Timestamps select among those hits, including parallel relation pages.
    type UnreadEvent = { eventId: string; timestamp: number };
    let lastUnreadMessage: UnreadEvent | undefined;
    let lastUnreadMention: UnreadEvent | undefined;
    function considerUnread(event: IRoomEvent) {
      if (
        !lastUnreadMessage ||
        event.origin_server_ts > lastUnreadMessage.timestamp
      )
        lastUnreadMessage = {
          eventId: event.event_id,
          timestamp: event.origin_server_ts,
        };
      const ids = event.content["m.mentions"]?.user_ids;
      if (!Array.isArray(ids) || !ids.includes(user)) return;
      if (
        !lastUnreadMention ||
        event.origin_server_ts > lastUnreadMention.timestamp
      )
        lastUnreadMention = {
          eventId: event.event_id,
          timestamp: event.origin_server_ts,
        };
    }

    function countReply(root: string, event: IRoomEvent) {
      const topic = topics.get(root);
      if (!topic || !pending.has(root)) return;
      if (event.sender === user || reads?.topics?.[root] === event.event_id) {
        pending.delete(root);
      } else if (textEvent(event)) {
        considerUnread(event);
        topic.firstUnreadId = event.event_id;
        topic.unread++;
        if (topic.unread >= topic.replyCount) pending.delete(root);
      }
    }

    async function countOlder(root: string, from: string, to?: string) {
      while (pending.has(root)) {
        const replies = await client.fetchRelations(
          room.id,
          root,
          RelationType.Thread,
          EventType.RoomMessage,
          { dir: Direction.Backward, limit: 100, from, ...(to ? { to } : {}) },
        );
        for (const event of replies.chunk) {
          if (threadOf(event) === root) countReply(root, event);
        }
        if (!replies.next_batch) break;
        if (replies.next_batch === from) throw Error("CHAT_INVALID_CURSOR");
        from = replies.next_batch;
      }
    }

    // Scan once in Matrix order across unread scopes. An acknowledged or
    // self-authored event closes only its own scope. Neither wall-clock times
    // nor the relative order of event IDs establish which messages were read.
    let message: IRoomEvent | undefined;
    let mainEventId: string | undefined;
    let mainUnread = 0;
    let mainOpen = true;
    let page = head;
    scan: for (;;) {
      for (const event of page.events) {
        const id = event.event_id;
        const root = threadOf(event);
        const visible = textEvent(event);
        if (visible) {
          message ??= event;
          if (!root) mainEventId ??= id;
        }
        if (id === legacy?.event_id) {
          mainOpen = false;
          pending.clear();
        }
        if (!mainOpen && !pending.size && mainEventId) break scan;
        if (root) {
          countReply(root, event);
        } else {
          pending.delete(id);
          if (reads?.main === id) mainOpen = false;
          if (mainOpen && visible) {
            if (event.sender === user) mainOpen = false;
            else {
              considerUnread(event);
              if (++mainUnread >= 100) mainOpen = false;
            }
          }
        }
        if (!mainOpen && !pending.size && mainEventId) break scan;
      }
      if (!page.nextCursor || !page.events.length) break;
      if (!mainOpen && mainEventId && pending.size) {
        // One quiet topic may sit behind years of unrelated conversation.
        // Continue only its relation stream from this exact page boundary.
        const to = legacy?.event_id
          ? await afterLegacy(room.id, legacy.event_id)
          : undefined;
        const cursor = page.nextCursor;
        const ids = [...pending];
        for (let i = 0; i < ids.length; i += 4) {
          await Promise.all(
            ids.slice(i, i + 4).map((root) => countOlder(root, cursor, to)),
          );
        }
        break;
      }
      const previous = page.nextCursor;
      page = await readHistory(client, {
        roomId: room.id,
        from: previous,
        limit: 100,
      });
      if (previous === page.nextCursor) throw Error("CHAT_INVALID_CURSOR");
    }
    const list = [...topics.values()].sort((a, b) => b.latestAt - a.latestAt);
    const topicUnread = list.reduce((total, topic) => total + topic.unread, 0);
    return {
      topics: list,
      reads,
      message,
      mainEventId,
      mainUnread,
      topicUnread,
      unread: mainUnread + topicUnread,
      lastUnreadMessage,
      lastUnreadMention,
    };
  }

  const snapshots = new WeakMap<DirectoryRoom, ReturnType<typeof snapshot>>();
  function read(room: DirectoryRoom, pageRead?: History) {
    let pending = snapshots.get(room);
    if (!pending) {
      pending = snapshot(room, pageRead);
      snapshots.set(room, pending);
      pending.catch(() => snapshots.delete(room));
    }
    return pending;
  }

  // All attached clients of this account share the host. Serialize the
  // read/modify/write per room so simultaneous A and B receipts both survive.
  const writes = new Map<string, Promise<void>>();
  async function acknowledge(
    room: DirectoryRoom,
    root: string | undefined,
    id: string,
  ) {
    const marker = (await account<Reads>(room.id, groupReadType)) ?? {};
    const previous = root ? marker.topics?.[root] : marker.main;
    if (previous === id) return;
    // The clients only acknowledge the visible head. A delayed older tab must
    // not overwrite an acknowledgment already sent from another device.
    let current = await read(room);
    const observed = root ? current.reads?.topics?.[root] : current.reads?.main;
    if (observed !== previous) current = await snapshot(room);
    if (root) {
      if (current.topics.find((t) => t.rootId === root)?.latestEventId !== id)
        return;
      marker.topics = { ...marker.topics, [root]: id };
    } else {
      if (current.mainEventId !== id) return;
      marker.main = id;
    }
    await client.http.authedRequest(
      Method.Put,
      path(room.id, groupReadType),
      undefined,
      marker,
    );
    snapshots.delete(room);
  }
  return {
    read,
    async mark(room: DirectoryRoom, root: string | undefined, id: string) {
      const write = (writes.get(room.id) ?? Promise.resolve())
        .catch(() => {})
        .then(() => acknowledge(room, root, id));
      writes.set(room.id, write);
      try {
        await write;
      } finally {
        if (writes.get(room.id) === write) writes.delete(room.id);
      }
    },
  };
}
