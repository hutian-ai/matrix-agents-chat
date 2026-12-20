import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import {
  EventType,
  Method,
  MsgType,
  type IEvent,
  type MatrixClient,
} from "matrix-js-sdk";
import { executionThread, readHistory, threadOf } from "./message.js";

const ephemeralKey = randomBytes(32);
function signature(scope: Buffer, token: string) {
  return createHmac("sha256", scope).update(token).digest("base64url");
}

type HistoryEvent = Pick<
  IEvent,
  "event_id" | "type" | "content" | "sender" | "origin_server_ts"
>;
function historyCursor(scope: Buffer, value: object) {
  const token = Buffer.from(JSON.stringify(value)).toString("base64url");
  return signature(scope, token) + "." + token;
}

/** The cursor is scoped to the viewer, room, discussion and original upper bound. */
export async function readContextPage(
  client: MatrixClient,
  room: string,
  anchor: string,
  options: {
    cursor?: string;
    query?: string;
    messageId?: string;
    offset?: number;
    since?: number;
    until?: number;
    purpose?: "current" | "source";
  },
  namedSource?: { requestRoom: string; requestEvent: string; before?: number },
) {
  const original = await client.fetchRoomEvent(room, anchor);
  if (
    original.event_id !== anchor ||
    original.type !== EventType.RoomMessage ||
    original.content?.msgtype !== MsgType.Text
  )
    throw new Error("CHAT_CONTEXT_ANCHOR_UNAVAILABLE");
  const root = await executionThread(client, room, original);
  // A host restart keeps the existing Matrix session. A different login or
  // principal cannot replay its cursors. No credential is sent in the cursor.
  const scope = createHmac("sha256", client.getAccessToken?.() ?? ephemeralKey)
    .update(
      JSON.stringify([
        "hutian-chat-history-cursor-v1",
        client.getSafeUserId(),
        room,
        anchor,
        root,
        namedSource?.requestRoom,
        namedSource?.requestEvent,
        namedSource?.before,
      ]),
    )
    .digest();
  const inDiscussion = (event: HistoryEvent) =>
    (namedSource?.before === undefined ||
      event.origin_server_ts < namedSource.before) &&
    event.type === EventType.RoomMessage &&
    event.content?.msgtype === MsgType.Text &&
    typeof event.content.body === "string" &&
    (event.event_id === root || (threadOf(event) ?? null) === root);
  async function pageBefore(from: string | undefined, limit: number) {
    if (from) {
      const page = await readHistory(client, { roomId: room, from, limit });
      return {
        events: page.events as HistoryEvent[],
        next: page.nextCursor ?? undefined,
      };
    }
    const page = await client.http.authedRequest<{
      event?: IEvent;
      events_before?: IEvent[];
      start?: string;
    }>(
      Method.Get,
      `/rooms/${encodeURIComponent(room)}/context/${encodeURIComponent(anchor)}`,
      {
        limit: String(limit * 2),
        filter: JSON.stringify({ types: [EventType.RoomMessage] }),
      },
    );
    if (page.event?.event_id !== anchor)
      throw new Error("CHAT_CONTEXT_ANCHOR_UNAVAILABLE");
    return {
      events: [page.event, ...(page.events_before ?? [])] as HistoryEvent[],
      next: page.start,
    };
  }
  // A lexical match proves the quotation. Later discussion, including messages
  // with entirely different wording, is needed to decide whether it still holds.
  type TimelinePage = Awaited<ReturnType<typeof pageBefore>>;
  async function reviewLater(
    stop: string,
    from?: string,
    knownPage?: TimelinePage,
  ) {
    const page = knownPage ?? (await pageBefore(from, 24));
    const index = page.events.findIndex((e) => e.event_id === stop);
    const later = (
      index >= 0 ? page.events.slice(0, index) : page.events
    ).filter((e) => inDiscussion(e) && (namedSource || e.event_id !== anchor));
    const excerpt = Math.min(400, Math.floor(3200 / Math.max(1, later.length)));
    const messages = later
      .map((e) => ({
        id: e.event_id,
        author: e.sender,
        time: e.origin_server_ts,
        text: e.content.body.slice(0, excerpt),
        length: e.content.body.length,
        truncated: e.content.body.length > excerpt,
      }))
      .reverse();
    const next =
      index < 0 &&
      page.next &&
      page.next !== from &&
      !page.events.some((e) => e.event_id === root)
        ? historyCursor(scope, { review: stop, from: page.next })
        : null;
    return {
      afterMessageId: stop,
      throughMessageId: anchor,
      messages,
      reachedSource: index >= 0,
      nextCursor: next,
    };
  }
  let cursor: string | undefined;
  if (options.cursor) {
    const [mac, token, rest] = options.cursor.split(".");
    if (
      rest !== undefined ||
      !mac ||
      !token ||
      mac.length !== 43 ||
      !/^[\w-]+$/.test(mac) ||
      !timingSafeEqual(Buffer.from(signature(scope, token)), Buffer.from(mac))
    )
      throw new Error("CHAT_CONTEXT_CURSOR_INVALID");
    const continuation = JSON.parse(Buffer.from(token, "base64url").toString());
    if (continuation.review && !options.messageId) {
      const review = await reviewLater(continuation.review, continuation.from);
      const { messages, ...coverage } = review;
      return { messages, pagesRead: 1, nextCursor: null, review: coverage };
    }
    cursor = continuation.from;
    // Providers often continue with just the cursor. Preserve the original search.
    if (options.query === undefined && options.messageId === undefined)
      options = { ...continuation.filter, ...options };
  }
  const query = options.query?.trim().toLocaleLowerCase();
  const locating = Boolean(
    query || options.messageId || options.since || options.until,
  );
  let newestPage: TimelinePage | undefined;
  for (let pagesRead = 1; ; pagesRead++) {
    const firstPage = !cursor;
    const { events, next: pageEnd } = await pageBefore(cursor, 24);
    if (firstPage) newestPage = { events, next: pageEnd };
    let next = pageEnd;
    const inRoom = events.filter(inDiscussion);
    const hits = inRoom.map(
      (e) =>
        (!options.messageId || e.event_id === options.messageId) &&
        (!query ||
          ((namedSource || e.event_id !== anchor) &&
            e.content.body.toLocaleLowerCase().includes(query))) &&
        (options.since === undefined || e.origin_server_ts >= options.since) &&
        (options.until === undefined || e.origin_server_ts <= options.until),
    );
    const messages = inRoom
      .filter((_, i) => hits[i] || hits[i + 1] || hits[i - 1])
      .map((e) => {
        const hit = query
          ? e.content.body.toLocaleLowerCase().indexOf(query)
          : -1;
        const start =
          options.messageId === e.event_id
            ? (options.offset ?? 0)
            : Math.max(0, hit - 100);
        const end = start + (options.messageId === e.event_id ? 5000 : 600);
        return {
          id: e.event_id,
          author: e.sender,
          time: e.origin_server_ts,
          text: e.content.body.slice(start, end),
          length: e.content.body.length,
          offset: start,
          truncated: start > 0 || end < e.content.body.length,
        };
      })
      .reverse();
    if (next === cursor || (root && events.some((e) => e.event_id === root)))
      next = undefined;
    if (locating && !messages.length && next && pagesRead < 4) {
      cursor = next;
      continue;
    }
    const filter = {
      query: options.query,
      messageId: options.messageId,
      since: options.since,
      until: options.until,
      purpose: options.purpose,
    };
    const firstMatch =
      query && !options.messageId && options.purpose !== "source"
        ? inRoom.find((_, i) => hits[i])
        : undefined;
    const review = firstMatch
      ? await reviewLater(firstMatch.event_id, undefined, newestPage)
      : undefined;
    if (review && !newestPage) pagesRead++;
    return {
      messages,
      pagesRead,
      nextCursor: next ? historyCursor(scope, { from: next, filter }) : null,
      ...(review ? { review } : {}),
    };
  }
}
