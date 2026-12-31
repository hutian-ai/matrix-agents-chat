import {
  Method,
  MsgType,
  type IRoomEvent,
  type ISyncResponse,
  type MatrixClient,
} from "matrix-js-sdk";
import { setTimeout as delay } from "node:timers/promises";
import { groupReadType, supportsTopics } from "./group-topics.js";
import { readHistory, readThread, threadOf } from "../../src/message.js";
import {
  archivedRoomTag,
  isRoomArchived,
  parentRoomField,
  externalWorkScopeField,
} from "../../src/room.js";

const metadata = [
  "m.room.create",
  "m.room.name",
  "m.room.encryption",
  "m.room.topic",
];
const events = [
  ...metadata,
  "m.room.member",
  "m.room.message",
  "m.room.redaction",
  "m.room.history_visibility",
  "m.room.power_levels",
  "m.room.join_rules",
  "m.room.encrypted",
];

const pageLimit = 100;
const pollDeadlineMs = 40000;
const identifiers = ["type", "state_key", "event_id"];
// event_fields applies to the whole sync. Only project the fields used by
// the open timeline, with literal dots escaped in Matrix content keys.
const messageFields = [
  ...identifiers,
  "room_id",
  "sender",
  "origin_server_ts",
  "content.msgtype",
  "content.body",
  "content.m\\.mentions",
  "content.m\\.relates_to",
  "content.org\\.hutian\\.agents-chat\\.attachments",
  "unsigned.m\\.relations.m\\.thread.count",
];

async function sync(
  client: MatrixClient,
  since?: string,
  fullState = false,
  signal?: AbortSignal,
  includeMessages = false,
) {
  const incremental = since && !fullState;
  const filter = JSON.stringify({
    ...(incremental
      ? { event_fields: includeMessages ? messageFields : identifiers }
      : {}),
    presence: { types: [] },
    to_device: { types: [] },
    account_data: { types: [] },
    room: {
      state: { types: incremental ? events : metadata },
      timeline: incremental
        ? { types: events, limit: 16 }
        : { types: [], limit: 0 },
      account_data: {
        types: incremental
          ? ["m.tag", "m.fully_read", groupReadType]
          : ["m.tag"],
      },
      ephemeral: { types: [] },
    },
  });
  const result: ISyncResponse = await client.http.authedRequest(
    Method.Get,
    "/sync",
    {
      ...(since ? { since } : {}),
      ...(fullState ? { full_state: true } : {}),
      filter,
      timeout: signal ? 30000 : 0,
      set_presence: "offline",
    },
    undefined,
    signal ? { abortSignal: signal, localTimeoutMs: pollDeadlineMs } : {},
  );
  if (!result.next_batch) throw new Error("ROOM_SYNC_INVALID");
  return result;
}

function directoryEntry(
  id: string,
  state: readonly {
    type: string;
    state_key?: string;
    content: Record<string, unknown>;
  }[],
  archived: boolean,
): DirectoryRoom | undefined {
  const field = (type: string) =>
    state.find((e) => e.type === type && e.state_key === "")?.content;
  const creation = field("m.room.create");
  if (!creation || state.some((e) => e.type === "m.room.encryption")) return;
  const parent = creation[parentRoomField];
  const externalWorkScope = creation[externalWorkScopeField];
  if (
    externalWorkScope !== undefined &&
    (typeof externalWorkScope !== "string" ||
      !/^[a-f0-9]{64}$/.test(externalWorkScope))
  )
    return;
  const name = field("m.room.name")?.name;
  const kind = creation["org.hutian.agents-chat.kind"];
  const topic = kind === "channel" && field("m.room.topic")?.topic;
  return {
    id,
    archived,
    ...(externalWorkScope ? { externalWorkScope } : {}),
    name: typeof name === "string" && name.trim() ? name : id,
    kind: kind === "direct" || kind === "channel" ? kind : "group",
    ...(typeof topic === "string" && topic ? { topic } : {}),
    ...(typeof parent === "string" && parent ? { parentRoomId: parent } : {}),
  };
}

function snapshot(batch: ISyncResponse) {
  const rows = new Map<string, DirectoryRoom>();
  for (const [id, room] of Object.entries(batch.rooms?.join ?? {})) {
    const state = room.state_after?.events ?? room.state?.events ?? [];
    const tags = room.account_data?.events.find((e) => e.type === "m.tag")
      ?.content.tags;
    const entry = directoryEntry(
      id,
      state,
      !!tags && Object.hasOwn(tags, archivedRoomTag),
    );
    if (entry) rows.set(id, entry);
  }
  return rows;
}

// Reconcile a small delta without rebuilding every room. A state request
// can also return a former member's last snapshot, so require a current join.
// The caller still invalidates the timeline and membership on every change.
async function changedRooms(
  client: MatrixClient,
  ids: Set<string>,
  cursor: string,
) {
  if (ids.size <= 4) {
    try {
      const rows = new Map<string, DirectoryRoom>();
      await Promise.all(
        Array.from(ids, async (id) => {
          const [state, archived] = await Promise.all([
            client.roomState(id),
            isRoomArchived(client, id),
          ]);
          const me = state.find(
            (e) =>
              e.type === "m.room.member" &&
              e.state_key === client.getSafeUserId(),
          );
          if (me?.content.membership !== "join") return;
          const entry = directoryEntry(id, state, archived);
          if (entry) rows.set(id, entry);
        }),
      );
      return rows;
    } catch {
      // A partial read must never carry an older audience forward.
    }
  }
  return snapshot(await sync(client, cursor, true));
}

export interface DirectoryRoom {
  id: string;
  externalWorkScope?: string;
  name: string;
  kind: "direct" | "group" | "channel";
  archived: boolean;
  topic?: string;
  parentRoomId?: string;
}

type Members = Awaited<ReturnType<MatrixClient["getJoinedRoomMembers"]>>;
type Timeline = ReturnType<typeof readHistory> | ReturnType<typeof readThread>;
type History = Awaited<ReturnType<typeof readHistory>>;
interface CachedPage {
  room: DirectoryRoom;
  expires: number;
  page: Timeline;
  history?: History;
}

// /sync orders new events oldest first. /messages?dir=b returns newest
// first. Never trim the old tail with an opaque Matrix pagination token.
function extendPage(
  roomId: string,
  page: History,
  incoming: IRoomEvent[],
): History | undefined {
  if (!incoming.length || page.events.length + incoming.length > pageLimit)
    return;
  const ids = new Set(page.events.map((event) => event.event_id));
  let latest = page.events[0]?.origin_server_ts ?? 0;
  for (const event of incoming) {
    const relation = event.content?.["m.relates_to"];
    const replyTo = relation?.["m.in_reply_to"]?.event_id;
    if (
      event.type !== "m.room.message" ||
      "state_key" in event ||
      (event.room_id !== undefined && event.room_id !== roomId) ||
      typeof event.event_id !== "string" ||
      !event.event_id.startsWith("$") ||
      ids.has(event.event_id) ||
      typeof event.sender !== "string" ||
      !event.sender.startsWith("@") ||
      !Number.isSafeInteger(event.origin_server_ts) ||
      event.origin_server_ts < latest ||
      event.content?.msgtype !== MsgType.Text ||
      typeof event.content.body !== "string" ||
      (relation !== undefined &&
        (relation?.rel_type !== undefined ||
          typeof replyTo !== "string" ||
          !replyTo.startsWith("$")))
    )
      return;
    ids.add(event.event_id);
    latest = event.origin_server_ts;
  }
  return {
    events: [...incoming].reverse().concat(page.events),
    nextCursor: page.nextCursor,
  };
}

// Exactly one authoritative sync cursor per signed-in Matrix client. The long
// poll can wait in parallel with foreground reads. Only the result for the
// current cursor may advance the index. All commits run in the same queue.
export function roomDirectory<T>(
  client: MatrixClient,
  preview: (room: DirectoryRoom, members: Promise<Members>) => Promise<T>,
  notify: (timelineIds?: string[], previewIds?: string[]) => void,
) {
  let rows = new Map<string, DirectoryRoom>();
  let since: string | undefined;
  let pending: Promise<Map<string, DirectoryRoom>> | undefined;
  let previous = Promise.resolve();
  const stop = new AbortController();
  const previews = new WeakMap<DirectoryRoom, Promise<T>>();
  const members = new WeakMap<DirectoryRoom, Promise<Members>>();
  const pages = new Map<string, CachedPage>();
  let observingUntil = 0;
  let reconciling = false;
  // Only count operations, never identities, cursors, room names or messages.
  // Attribute one shared sync to the first caller, count other readers separately.
  const foreground = {
    directory: 0,
    directoryWithPreviews: 0,
    previews: 0,
    room: 0,
    timeline: 0,
    activity: 0,
    status: 0,
    dispatch: 0,
    markRead: 0,
    message: 0,
    coordinator: 0,
    observer: 0,
  };
  const requested = { ...foreground };
  const watches = new Map<string, { epoch: number; expires: number }>();
  let epoch = 0;
  const stats = {
    watchHits: 0,
    watchMisses: 0,
    unobserved: 0,
    initial: 0,
    metadata: 0,
    longPoll: 0,
    coalesced: 0,
    timelineHits: 0,
    timelineMisses: 0,
    timelineAppends: 0,
    previewMisses: 0,
  };

  function invalidate(id: string) {
    for (const [key, entry] of pages) {
      if (entry.room.id === id) pages.delete(key);
    }
  }

  function incremental(cursor: string, signal?: AbortSignal) {
    const now = Date.now();
    const includeMessages = [...pages.values()].some(
      ({ history, expires }) =>
        history && expires > now && history.events.length < pageLimit,
    );
    return sync(client, cursor, false, signal, includeMessages);
  }

  function observedRooms() {
    if (
      !since ||
      stop.signal.aborted ||
      reconciling ||
      Date.now() >= observingUntil
    )
      return;
    return rows;
  }

  function observedRoom(id: string, expectedRow?: DirectoryRoom) {
    const room = observedRooms()?.get(id);
    return !expectedRow || room === expectedRow ? room : undefined;
  }

  // A timeline can move forward while the audience stays the same. Only a
  // messages-only delta carries over the verified member list. Metadata,
  // gaps, redactions, removals and a rebuilt index all break this identity.
  function observedTimeline(previous: DirectoryRoom) {
    const room = observedRoom(previous.id);
    if (!room || room === previous) return room;
    const membership = members.get(previous);
    return membership && membership === members.get(room) ? room : undefined;
  }

  async function apply(delta: ISyncResponse, initial = false) {
    const updates = delta.rooms;
    const changed = Object.entries(updates?.join ?? {}).filter(
      ([, room]) =>
        room.timeline?.limited ||
        room.timeline?.events?.length ||
        room.state?.events?.length ||
        room.state_after?.events?.length ||
        room.account_data?.events?.length,
    );
    const removed = new Set([
      ...Object.keys(updates?.leave ?? {}),
      ...Object.keys(updates?.invite ?? {}),
    ]);
    const timelines = [...removed];
    let previewIds: string[] | undefined;
    if (changed.length || removed.size) {
      const next = new Map(rows);
      for (const id of removed) {
        invalidate(id);
        next.delete(id);
      }
      const metadataChanged = new Set(
        changed
          .filter(
            ([id, room]) =>
              !rows.has(id) ||
              room.timeline?.limited ||
              room.state?.events?.length ||
              room.state_after?.events?.length ||
              room.timeline?.events?.some((e) => e.type !== "m.room.message") ||
              room.account_data?.events?.some(
                (e) => e.type !== "m.fully_read" && e.type !== groupReadType,
              ),
          )
          .map(([id]) => id),
      );
      // Always keep the delta cursor, including when a state read sees
      // later changes. The next sync must still invalidate those rooms.
      let current = rows;
      if (metadataChanged.size || removed.size) epoch++;
      if (metadataChanged.size) {
        reconciling = true;
        stats.metadata++;
        current = await changedRooms(client, metadataChanged, delta.next_batch);
      } else if (!removed.size) previewIds = changed.map(([id]) => id);
      for (const [id, deltaRoom] of changed) {
        if (removed.has(id)) continue;
        const old = rows.get(id);
        const metadata = metadataChanged.has(id);
        if (old && !metadata && !deltaRoom.timeline?.events?.length) {
          previews.delete(old);
          if (supportsTopics(old)) {
            // The main room projects per-topic counts even for unchanged
            // message pages. Keep the verified page, advance its read state.
            const updated = { ...old };
            const known = members.get(old);
            if (known) members.set(updated, known);
            for (const entry of pages.values())
              if (entry.room === old) entry.room = updated;
            next.set(id, updated);
            timelines.push(id);
          }
          continue;
        }
        timelines.push(id);
        const key = JSON.stringify([id, null]);
        const cached = pages.get(key);
        invalidate(id);
        const room = metadata ? current.get(id) : old;
        if (!room) {
          next.delete(id);
          continue;
        }
        const updated = { ...room };
        if (old && !metadata) {
          // A new message cannot change the member list.
          const known = members.get(old);
          if (known) members.set(updated, known);
          // A pending history read can overlap this batch. Reconcile from
          // Matrix in that case, or when a thread, edit or gap is present.
          if (
            cached?.room === old &&
            cached.history &&
            cached.expires > Date.now() &&
            deltaRoom.timeline?.limited === false
          ) {
            const history = extendPage(
              id,
              cached.history,
              deltaRoom.timeline.events,
            );
            if (history) {
              pages.set(key, {
                room: updated,
                expires: cached.expires,
                history,
                page: Promise.resolve(history),
              });
              stats.timelineAppends++;
            }
          }
        }
        next.set(id, updated);
      }
      rows = next;
    }
    since = delta.next_batch;
    reconciling = false;
    if (initial) return;
    // Read markers in rooms without topics affect only the directory.
    if (previewIds) notify(timelines, previewIds);
    else if (changed.length || removed.size) notify(timelines);
  }

  function enqueue(work: () => Promise<void>) {
    const result = previous.then(work);
    previous = result.catch(() => {
      epoch++;
      since = undefined;
      observingUntil = 0;
      reconciling = false;
      rows = new Map();
      pages.clear();
    });
    return result;
  }

  function read(source: keyof typeof foreground = "directory") {
    requested[source]++;
    if (pending) {
      stats.coalesced++;
      return pending;
    }
    // Only coalesce callers present before the live read starts. An action
    // completed during a read must be visible to the next request.
    pending = enqueue(async () => {
      await delay(24);
      pending = undefined;
      let cursor = since;
      const initial = !cursor;
      if (!cursor) {
        stats.initial++;
        const batch = await sync(client);
        rows = snapshot(batch);
        cursor = batch.next_batch;
      }
      // Synapse can replay a cached initial response followed by several
      // cached deltas after a host replacement. Even an empty delta can
      // advance the cursor. Publish only once after catching up.
      for (let batch = 0; ; batch++) {
        foreground[source]++;
        const delta = await incremental(cursor);
        await apply(delta, initial);
        if (!initial) return;
        if (delta.next_batch === cursor) break;
        cursor = delta.next_batch;
        if (batch === 7) {
          // A busy server may keep advancing. Bound the initial wait and
          // check current membership before exposing the partial index.
          const joined = new Set((await client.getJoinedRooms()).joined_rooms);
          for (const id of rows.keys()) if (!joined.has(id)) rows.delete(id);
          const missing = new Set([...joined].filter((id) => !rows.has(id)));
          if (missing.size) {
            const current = await changedRooms(client, missing, cursor);
            for (const [id, room] of current)
              if (missing.has(id)) rows.set(id, room);
          }
          break;
        }
      }
      notify();
    }).then(() => rows);
    return pending;
  }

  async function observe() {
    while (!stop.signal.aborted) {
      try {
        if (!since) {
          await read("observer");
          continue;
        }
        const cursor = since;
        stats.longPoll++;
        // Do not serve observed reads while disconnected, reconciling a
        // returned batch, or beyond the SDK request deadline after sleep.
        observingUntil = Date.now() + pollDeadlineMs;
        const delta = await incremental(cursor, stop.signal);
        observingUntil = 0;
        await enqueue(async () => {
          if (cursor === since && !stop.signal.aborted) await apply(delta);
        });
      } catch {
        epoch++;
        observingUntil = 0;
        if (stop.signal.aborted) return;
        // Preserve the last committed cursor across short network failures.
        // Foreground reads still require their own successful sync.
        await delay(2000, undefined, { signal: stop.signal });
        if (!stop.signal.aborted) await read("observer").catch(() => {});
      }
    }
  }
  void observe().catch(() => {});

  function membership(room: DirectoryRoom) {
    const cached = members.get(room);
    if (cached) return cached;
    const request = client.getJoinedRoomMembers(room.id);
    members.set(room, request);
    request.catch(() => {
      const current = rows.get(room.id);
      if (current && members.get(current) === request) members.delete(current);
      members.delete(room);
    });
    return request;
  }

  async function mainHistory(room: DirectoryRoom, cursor: string | null) {
    let page = await readHistory(client, {
      roomId: room.id,
      limit: pageLimit,
      ...(cursor ? { from: cursor } : {}),
    });
    // A busy discussion can fill an entire Matrix page. Continue past such
    // pages to keep a visible main row and the matching pagination cursor.
    if (!supportsTopics(room)) return page;
    const events = page.events;
    while (
      page.events.length &&
      page.nextCursor &&
      page.events.every((e) => threadOf(e))
    ) {
      const from = page.nextCursor;
      page = await readHistory(client, {
        roomId: room.id,
        limit: pageLimit,
        from,
      });
      if (page.nextCursor === from) throw Error("CHAT_INVALID_CURSOR");
      events.push(...page.events);
    }
    return { events, nextCursor: page.events.length ? page.nextCursor : null };
  }

  return {
    read,
    async readPreviews(watchId: unknown) {
      const key =
        typeof watchId === "string" && /^[a-f0-9-]{36}$/.test(watchId)
          ? watchId
          : undefined;
      const watch = key && watches.get(key);
      const live = observedRooms();
      if (
        watch &&
        live &&
        watch.epoch === epoch &&
        watch.expires > Date.now()
      ) {
        stats.watchHits++;
        return {
          rooms: live,
          valid: () =>
            watch.epoch === epoch &&
            !!observedRooms() &&
            watch.expires > Date.now(),
        };
      }
      if (key) stats.watchMisses++;
      else stats.unobserved++;
      const rooms = await read("directoryWithPreviews");
      if (key && rooms === rows) {
        watches.delete(key);
        watches.set(key, { epoch, expires: Date.now() + 30000 });
        if (watches.size > 64) watches.delete(watches.keys().next().value!);
      }
      return { rooms, valid: undefined };
    },
    observedRoom,
    observedTimeline,
    observedRooms,
    // Only call after authorizing this room. A lookup never grants access
    // and never follows a stale page across a room revision.
    cachedMessage(room: DirectoryRoom, id: string) {
      if (reconciling || rows.get(room.id) !== room) return;
      const cached = pages.get(JSON.stringify([room.id, null]));
      if (cached?.room !== room || cached.expires <= Date.now()) return;
      return cached.history?.events.find((event) => event.event_id === id);
    },
    diagnostics: () => ({
      ...stats,
      requested: { ...requested },
      foreground: { ...foreground },
    }),
    membership,
    close: () => stop.abort(),
    // Only cache the latest page of a small number of open views. Older
    // pages, anchors, mutable host jobs and authorization never enter it.
    async timeline(
      room: DirectoryRoom,
      thread: string | null,
      cursor: string | null,
    ) {
      const key = JSON.stringify([room.id, thread]);
      const cached = pages.get(key);
      if (!cursor && cached?.room === room && cached.expires > Date.now()) {
        stats.timelineHits++;
        pages.delete(key);
        pages.set(key, cached);
        // The caller supplied a row from the authorized sync index.
        // A leave, state change or limited timeline discards the page.
        return cached.page;
      }
      stats.timelineMisses++;
      const page = thread
        ? readThread(client, room.id, thread, pageLimit, cursor ?? undefined)
        : mainHistory(room, cursor);
      if (!cursor && rows.get(room.id) === room) {
        const cached: CachedPage = { room, expires: Date.now() + 120000, page };
        pages.set(key, cached);
        if (pages.size > 16) pages.delete(pages.keys().next().value!);
        page.then(
          (result) => {
            if (!thread) cached.history = result;
          },
          () => {
            if (pages.get(key) === cached) pages.delete(key);
          },
        );
      }
      return page;
    },
    preview(room: DirectoryRoom) {
      let read = previews.get(room);
      if (!read) {
        stats.previewMisses++;
        read = preview(room, membership(room)).catch((error) => {
          if (previews.get(room) === read) previews.delete(room);
          throw error;
        });
        previews.set(room, read);
      }
      return read;
    },
  };
}
