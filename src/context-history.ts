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
    /** Optional words from the query. Omit to keep literal-only search. */
    queryTerms?: string[];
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
  // Keep the strongest page in the existing scan window. A nearby word hit
  // must not hide an exact phrase on an older page or trigger a second scan.
  const terms =
    query && !options.messageId && Array.isArray(options.queryTerms)
      ? [
          ...new Set(
            options.queryTerms
              .slice(0, 6)
              .filter(
                (t) =>
                  typeof t === "string" &&
                  t.length >= 2 &&
                  t.length <= 80 &&
                  query.includes(t),
              ),
          ),
        ]
      : [];
  const matchAt = (e: HistoryEvent) => {
    if (
      (options.messageId && e.event_id !== options.messageId) ||
      (options.since !== undefined && e.origin_server_ts < options.since) ||
      (options.until !== undefined && e.origin_server_ts > options.until)
    )
      return null;
    if (!query) return { rank: 3, at: -1 };
    if (!namedSource && e.event_id === anchor) return null;
    const body = e.content.body.toLocaleLowerCase();
    const at = body.indexOf(query);
    if (at >= 0) return { rank: 3, at };
    if (terms.length < 2) return null;
    const offsets = terms.map((t) => body.indexOf(t)).filter((i) => i >= 0);
    if (!offsets.length) return null;
    return {
      rank: offsets.length === terms.length ? 2 : 1,
      at: Math.min(...offsets),
    };
  };
  let newestPage: TimelinePage | undefined;
  let best:
    | {
        inRoom: HistoryEvent[];
        matches: ReturnType<typeof matchAt>[];
        rank: number;
        next: string | undefined;
      }
    | undefined;
  let pagesRead = 0;
  for (;;) {
    const page = await pageBefore(cursor, 24);
    pagesRead++;
    if (!cursor) newestPage = page;
    const { events } = page;
    const inRoom = events.filter(inDiscussion);
    const matches = inRoom.map(matchAt);
    const rank = Math.max(0, ...matches.map((hit) => hit?.rank ?? 0));
    const next =
      page.next !== cursor && !(root && events.some((e) => e.event_id === root))
        ? page.next
        : undefined;
    if (!best || rank > best.rank || best.rank === 0) {
      best = { inRoom, matches, rank, next };
    } else if (rank === 0 && best.next === cursor) {
      // Skip only the consecutive pages already checked with no matches.
      best.next = next;
    }
    if (!locating || rank === 3 || !next || pagesRead >= 4) break;
    cursor = next;
  }
  const { inRoom, matches, rank, next } = best;
  const hits = matches.map((hit) => hit?.rank === rank);
  const messages = inRoom
    .flatMap((e, i) => {
      if (
        !(hits[i] || hits[i + 1] || hits[i - 1]) ||
        (query && !namedSource && e.event_id === anchor)
      )
        return [];
      const hit = matches[i]?.at ?? -1;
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
  const filter = {
    query: options.query,
    ...(terms.length >= 2 ? { queryTerms: terms } : {}),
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
    ...(query && rank
      ? {
          match: rank === 3 ? "phrase" : rank === 2 ? "all" : "any",
          matchIds: inRoom
            .filter((_, i) => hits[i])
            .map((e) => e.event_id)
            .reverse(),
        }
      : {}),
    nextCursor: next ? historyCursor(scope, { from: next, filter }) : null,
    ...(review ? { review } : {}),
  };
}
