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

// Only a plain, segmented topic can match a spelling variant. Quoted text,
// identifiers and literal-only SDK requests keep their exact search semantics.
function topicSpelling(query: string, terms: string[]) {
  if (
    terms.length < 2 ||
    terms.join(" ") !== query.replace(/[ \t]+/gu, " ") ||
    !terms.every((word) => /^[\p{L}\p{N}]+$/u.test(word))
  )
    return;
  // Search the original string so returned offsets also work for messageId.
  return new RegExp(
    `(?<![a-z0-9])${terms.join("[ \\t_‐‑–—-]+")}(?![a-z0-9])`,
    "u",
  );
}

// Prefer a real reply over an arbitrary neighbour. Only resolve edges inside
// the already visible discussion, never fetch another event by a quoted ID.
function sourceContext(
  events: HistoryEvent[],
  hits: boolean[],
  exclude?: string,
) {
  const ids = new Map(events.map((e, i) => [e.event_id, i]));
  const pairs = new Map<number, number>();
  for (const [i, event] of events.entries()) {
    const relation = event.content["m.relates_to"];
    const target = relation?.["m.in_reply_to"]?.event_id;
    if (!target || relation?.is_falling_back || event.event_id === exclude)
      continue;
    const parent = ids.get(target);
    if (parent === undefined || parent <= i) continue;
    pairs.set(i, parent);
    if (!pairs.has(parent)) pairs.set(parent, i);
  }
  const context = new Set<number>();
  let exchanges = 0;
  for (const [i, hit] of hits.entries()) {
    if (!hit) continue;
    const other = pairs.get(i);
    if (other !== undefined && context.has(i) && context.has(other)) continue;
    if (++exchanges > 2) break;
    context.add(i);
    if (other !== undefined) context.add(other);
    else {
      context.add(i - 1);
      context.add(i + 1);
    }
  }
  return context;
}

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
    /** Candidate IDs only. Membership, time, thread and original-message checks still apply. */
    semanticIds?: string[];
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
  const semantic = new Set(
    query &&
      !options.messageId &&
      !namedSource &&
      Array.isArray(options.semanticIds)
      ? options.semanticIds
          .slice(0, 16)
          .filter(
            (id) =>
              typeof id === "string" && id.startsWith("$") && id.length <= 500,
          )
      : [],
  );
  const spelling = query && topicSpelling(query, terms);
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
    const related = semantic.has(e.event_id) ? { rank: 1.5, at: 0 } : null;
    if (terms.length < 2) return related;
    // An adjacent name on the latest page beats an older spelling. Still
    // flag it as a candidate rather than claiming a literal quotation.
    if (spelling) {
      const variant = body.search(spelling);
      if (variant >= 0) return { rank: 3, at: variant, variant: true };
    }
    const offsets = terms.map((t) => body.indexOf(t)).filter((i) => i >= 0);
    if (!offsets.length) return related;
    if (related && offsets.length < terms.length) return related;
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
  const context =
    query &&
    !options.messageId &&
    options.since === undefined &&
    options.until === undefined &&
    options.purpose === "source" &&
    rank === 3
      ? sourceContext(inRoom, hits, namedSource ? undefined : anchor)
      : undefined;
  const messages = inRoom
    .flatMap((e, i) => {
      if (
        (!hits[i] &&
          !(context ? context.has(i) : hits[i + 1] || hits[i - 1])) ||
        (query && !namedSource && e.event_id === anchor)
      )
        return [];
      const hit = matches[i]?.at ?? -1;
      // Retain every older hit as a short lead, expandable by messageId.
      const brief = context && !context.has(i);
      const start =
        options.messageId === e.event_id
          ? (options.offset ?? 0)
          : Math.max(0, hit - (brief ? 40 : 100));
      const end =
        start + (options.messageId === e.event_id ? 5000 : brief ? 160 : 600);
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
    ...(semantic.size ? { semanticIds: [...semantic] } : {}),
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
          match:
            rank === 3 && !matches.some((m) => m?.variant)
              ? "phrase"
              : rank >= 2
                ? "all"
                : rank === 1.5
                  ? "semantic"
                  : "any",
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
