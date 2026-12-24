import {
  Direction,
  EventType,
  Filter,
  MsgType,
  MatrixError,
  Method,
  RelationType,
  type IEvent,
  type MatrixClient,
} from "matrix-js-sdk";
import { assertPlaintextRoom } from "./room.js";

export function threadOf(event: Partial<Pick<IEvent, "content">>) {
  const relation = event.content?.["m.relates_to"];
  return relation?.rel_type === RelationType.Thread
    ? relation.event_id
    : undefined;
}

/** In channels a top-level request opens its own discussion. Ordinary rooms retain their timeline. */
export async function executionThread(
  client: MatrixClient,
  roomId: string,
  source: Partial<Pick<IEvent, "content" | "event_id">>,
): Promise<string | null> {
  const root = threadOf(source);
  if (root) return root;
  const creation = await client.getStateEvent(roomId, EventType.RoomCreate, "");
  if (creation["org.hutian.agents-chat.kind"] !== "channel") return null;
  if (!source.event_id) throw new Error("CHAT_INVALID_THREAD");
  return source.event_id;
}

/** Recover an old row's scope only from a readable original Matrix message. */
export async function readExecutionThread(
  client: MatrixClient,
  roomId: string,
  id: string,
) {
  try {
    const source = await client.fetchRoomEvent(roomId, id);
    if (
      source.event_id !== id ||
      source.type !== EventType.RoomMessage ||
      source.content?.msgtype !== MsgType.Text
    )
      return undefined;
    return await executionThread(client, roomId, source);
  } catch (error) {
    if (
      error instanceof MatrixError &&
      ["M_NOT_FOUND", "M_FORBIDDEN"].includes(error.errcode ?? "")
    )
      return undefined;
    throw error;
  }
}

async function readThreadRoot(
  client: MatrixClient,
  roomId: string,
  id: string,
) {
  const root = await client.fetchRoomEvent(roomId, id);
  if (
    typeof root.sender !== "string" ||
    typeof root.origin_server_ts !== "number" ||
    root.event_id !== id ||
    root.type !== EventType.RoomMessage ||
    root.content?.msgtype !== MsgType.Text ||
    typeof root.content.body !== "string" ||
    threadOf(root)
  )
    throw new Error("CHAT_INVALID_THREAD");
  return {
    ...root,
    type: root.type,
    event_id: id,
    content: root.content,
    sender: root.sender,
    origin_server_ts: root.origin_server_ts,
    unsigned: root.unsigned ?? {},
  };
}

export async function readThread(
  client: MatrixClient,
  roomId: string,
  id: string,
  limit: number,
  from?: string,
) {
  await assertPlaintextRoom(client, roomId);
  const [root, page] = await Promise.all([
    readThreadRoot(client, roomId, id),
    client.fetchRelations(
      roomId,
      id,
      RelationType.Thread,
      EventType.RoomMessage,
      { dir: Direction.Backward, limit, ...(from ? { from } : {}) },
    ),
  ]);
  return { events: [...page.chunk, root], nextCursor: page.next_batch ?? null };
}

type ContextMessage = Pick<
  IEvent,
  "type" | "event_id" | "content" | "sender" | "origin_server_ts"
>;

/** Read the original turn and its predecessors in Matrix order, oldest first. */
export async function readHistoryThrough(
  client: MatrixClient,
  roomId: string,
  eventId: string,
  threadRootId: string | null,
): Promise<ContextMessage[]> {
  const limit = 30;
  if (threadRootId === eventId) {
    await assertPlaintextRoom(client, roomId);
    return [await readThreadRoot(client, roomId, eventId)];
  }
  const inScope = (event: ContextMessage) =>
    event.type === EventType.RoomMessage &&
    event.content?.msgtype === MsgType.Text &&
    typeof event.content.body === "string" &&
    (event.event_id === threadRootId ||
      (threadOf(event) ?? null) === threadRootId);
  const latest = threadRootId
    ? await readThread(client, roomId, threadRootId, 100)
    : await readHistory(client, { roomId, limit: 100 });
  const start = latest.events.findIndex((event) => event.event_id === eventId);
  if (start >= 0) {
    if (!inScope(latest.events[start]!))
      throw new Error("CHAT_INVALID_CONTEXT");
    // readThread appends the root for display even when older replies are on the next page.
    const tail = latest.events
      .slice(start)
      .filter(
        (event) =>
          inScope(event) &&
          (!latest.nextCursor || event.event_id !== threadRootId),
      );
    if (tail.length >= limit || !latest.nextCursor)
      return tail.slice(0, limit).reverse();
  }
  // Requests can wait long enough to leave the latest page. Anchor pagination at
  // the exact event so later posts, even at the same millisecond, never enter the prompt.
  const path = `/rooms/${encodeURIComponent(roomId)}/context/${encodeURIComponent(eventId)}`;
  const window = await client.http.authedRequest<{
    event?: ContextMessage;
    events_before?: ContextMessage[];
    start?: string;
  }>(Method.Get, path, {
    limit: String(limit * 2),
    filter: JSON.stringify({
      types: [EventType.RoomMessage],
      lazy_load_members: true,
    }),
  });
  if (window.event?.event_id !== eventId || !inScope(window.event))
    throw new Error("CHAT_INVALID_CONTEXT");
  const history = new Map([[eventId, window.event]]);
  let events = window.events_before ?? [];
  let cursor = window.start;
  const seen = new Set<string>();
  for (;;) {
    for (const event of events) {
      if (inScope(event)) history.set(event.event_id, event);
      if (history.size === limit || event.event_id === threadRootId)
        return [...history.values()].reverse();
    }
    if (!cursor || seen.has(cursor)) return [...history.values()].reverse();
    seen.add(cursor);
    const page = await readHistory(client, {
      roomId,
      from: cursor,
      limit: 100,
    });
    events = page.events;
    cursor = page.nextCursor ?? undefined;
  }
}

// Use the executing identity's own Matrix response for both admission
// and the initial history page. Only the immutable creation event is used
// from context state. Current encryption and membership are independent.
async function dispatchPage(
  client: MatrixClient,
  room: string,
  anchor: string,
  limit: number,
  creation = false,
) {
  return client.http.authedRequest<{
    event?: ContextMessage;
    events_before?: ContextMessage[];
    start?: string;
    state?: Pick<IEvent, "type" | "state_key" | "content">[];
  }>(
    Method.Get,
    `/rooms/${encodeURIComponent(room)}/context/${encodeURIComponent(anchor)}`,
    {
      limit: String(limit),
      filter: JSON.stringify({
        types: creation
          ? [EventType.RoomMessage, EventType.RoomCreate]
          : [EventType.RoomMessage],
        lazy_load_members: true,
      }),
    },
  );
}

export async function readDispatchContext(
  client: MatrixClient,
  room: string,
  anchor: string,
) {
  const page = await dispatchPage(client, room, anchor, 8, true);
  const source = page.event;
  if (!source || source.event_id !== anchor)
    throw new Error("CHAT_INVALID_CONTEXT");
  const creation = page.state?.find(
    (e) => e.type === EventType.RoomCreate && e.state_key === "",
  )?.content;
  const root =
    threadOf(source) ??
    (creation
      ? creation["org.hutian.agents-chat.kind"] === "channel"
        ? anchor
        : null
      : await executionThread(client, room, source));
  const fetchedAt = performance.now();
  return {
    source,
    root,
    history: (previous: Checkpoint | null, includeRecent: boolean) =>
      dispatchHistory(
        client,
        room,
        anchor,
        root,
        previous,
        includeRecent,
        performance.now() - fetchedAt < 5000 ? page : undefined,
      ),
  };
}
type Checkpoint = { eventId: string; replyEventId: string };
/** Prove ordering against the triggering event; a late queue item must never
 * inherit a native turn from its future. Only a bounded tail is frozen.
 */
export async function readDispatchHistory(
  client: MatrixClient,
  room: string,
  anchor: string,
  root: string | null,
  previous: Checkpoint | null,
  includeRecent: boolean,
) {
  return dispatchHistory(client, room, anchor, root, previous, includeRecent);
}

async function dispatchHistory(
  client: MatrixClient,
  room: string,
  anchor: string,
  root: string | null,
  previous: Checkpoint | null,
  includeRecent: boolean,
  first?: Awaited<ReturnType<typeof dispatchPage>>,
) {
  const retained: ContextMessage[] = [];
  const limit = previous || includeRecent ? 29 : 1;
  let verifiedInput: string | undefined, verifiedReply: string | undefined;
  let older = false;
  if (anchor === root) return { retained, older, verifiedInput, verifiedReply };
  const window =
    first ??
    (await dispatchPage(
      client,
      room,
      anchor,
      previous ? 8 : includeRecent ? 60 : 2,
    ));
  const original = window.event;
  if (
    !original ||
    original.event_id !== anchor ||
    (threadOf(original) ?? null) !== root
  )
    throw new Error("CHAT_INVALID_CONTEXT");
  let events = window.events_before ?? [],
    next = window.start;
  const seen = new Set<string>();
  for (;;) {
    for (const event of events) {
      if (
        event.type === EventType.RoomMessage &&
        event.content?.msgtype === MsgType.Text &&
        typeof event.content.body === "string" &&
        (event.event_id === root || (threadOf(event) ?? null) === root)
      ) {
        if (retained.length < limit) retained.push(event);
        else older = true;
        if (event.event_id === previous?.replyEventId)
          verifiedReply = event.event_id;
        if (event.event_id === previous?.eventId)
          verifiedInput = event.event_id;
        if (
          verifiedInput ||
          (!previous && (!includeRecent || older)) ||
          event.event_id === root
        )
          return {
            retained: retained.reverse(),
            older,
            verifiedInput,
            verifiedReply,
          };
      }
    }
    // A stale pointer cannot cause an unlimited scan of a busy room.
    if (!next || seen.has(next) || seen.size >= 32) {
      return {
        retained: retained.reverse(),
        older: older || Boolean(next),
        verifiedInput,
        verifiedReply,
      };
    }
    seen.add(next);
    const page = await readHistory(client, {
      roomId: room,
      from: next,
      limit: previous ? 100 : 30,
    });
    events = page.events;
    next = page.nextCursor ?? undefined;
  }
}

export async function sendMessage(
  client: MatrixClient,
  options: {
    roomId: string;
    text: string;
    transactionId: string;
    replyTo?: string;
    threadRootId?: string;
    mentionedUserIds?: readonly string[];
    attachments?: readonly {
      id: string;
      name: string;
      mime: string;
      size: number;
      sha256: string;
      uri: string;
    }[];
  },
) {
  const { roomId, text, transactionId, replyTo } = options;
  if (!text.trim()) throw new Error("CHAT_EMPTY_MESSAGE");
  if (!transactionId.trim()) throw new Error("CHAT_EMPTY_TRANSACTION");
  await assertPlaintextRoom(client, roomId);
  let threadRootId = options.threadRootId;
  if (threadRootId) await readThreadRoot(client, roomId, threadRootId);
  if (replyTo !== undefined) {
    if (!replyTo) throw new Error("CHAT_INVALID_REPLY");
    const target = await client.fetchRoomEvent(roomId, replyTo);
    const targetThread = threadOf(target);
    if (
      threadRootId &&
      replyTo !== threadRootId &&
      threadRootId !== targetThread
    )
      throw new Error("CHAT_INVALID_THREAD_REPLY");
    threadRootId ??= targetThread;
    if (
      target.event_id !== replyTo ||
      target.type !== EventType.RoomMessage ||
      target.content?.msgtype !== MsgType.Text ||
      typeof target.content.body !== "string"
    ) {
      throw new Error("CHAT_INVALID_REPLY");
    }
  }
  return client.sendMessage(
    roomId,
    {
      msgtype: MsgType.Text,
      body: text,
      ...(options.mentionedUserIds?.length
        ? { "m.mentions": { user_ids: [...new Set(options.mentionedUserIds)] } }
        : {}),
      ...(options.attachments?.length
        ? { "org.hutian.agents-chat.attachments": options.attachments }
        : {}),
      ...(threadRootId
        ? {
            "m.relates_to": {
              rel_type: RelationType.Thread,
              event_id: threadRootId,
              is_falling_back: !replyTo,
              "m.in_reply_to": { event_id: replyTo ?? threadRootId },
            },
          }
        : replyTo === undefined
          ? {}
          : {
              "m.relates_to": { "m.in_reply_to": { event_id: replyTo } },
            }),
    },
    transactionId,
  );
}

export async function readHistory(
  client: MatrixClient,
  options: {
    roomId: string;
    limit?: number;
    from?: string;
  },
) {
  const limit = options.limit ?? 20;
  if (!Number.isInteger(limit) || limit < 1 || limit > 100) {
    throw new Error("CHAT_INVALID_LIMIT");
  }
  await assertPlaintextRoom(client, options.roomId);
  const filter = new Filter(client.getSafeUserId());
  filter.setDefinition({
    room: { timeline: { types: [EventType.RoomMessage] } },
  });
  const page = await client.createMessagesRequest(
    options.roomId,
    options.from ?? null,
    limit,
    Direction.Backward,
    filter,
  );
  return { events: page.chunk, nextCursor: page.end ?? null };
}
