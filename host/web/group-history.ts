import { EventType, MsgType, type MatrixClient } from "matrix-js-sdk";
import {
  groupHistoryRequest,
  groupHistorySubject,
} from "../../src/group-history-request.js";
import { readHistory } from "../../src/message.js";
import { isRoomArchived, parentRoomField } from "../../src/room.js";

// Compare local calendar fields. UTC numbers civil days, not elapsed time,
// so a daylight-saving transition does not widen the selected date.
function calendarFilter(
  intent: NonNullable<ReturnType<typeof groupHistoryRequest>>,
  before: number,
  timeZone?: string,
) {
  if (!intent.date)
    return {
      since: intent.duration ? Math.max(0, before - intent.duration) : 0,
      until: before,
    };
  if (!timeZone) throw Error("missing time zone");
  const format = new Intl.DateTimeFormat("en-US", {
    timeZone,
    year: "numeric",
    month: "numeric",
    day: "numeric",
    hour: "numeric",
    hourCycle: "h23",
  });
  function local(time: number) {
    const p = Object.fromEntries(
      format
        .formatToParts(time)
        .map(({ type, value }) => [type, Number(value)]),
    );
    return {
      day: Date.UTC(p.year!, p.month! - 1, p.day!) / 86_400_000,
      year: p.year!,
      hour: p.hour!,
    };
  }
  const now = local(before);
  let expected: number;
  if (intent.dayOffset !== undefined) expected = now.day + intent.dayOffset;
  else if (/周|星期/u.test(intent.date)) {
    const weekday = "一二三四五六日".indexOf(
      intent.date.slice(-1).replace("天", "日"),
    );
    expected =
      now.day -
      ((now.day + 3) % 7) -
      (intent.date.startsWith("上") ? 7 : 0) +
      weekday;
  } else {
    const parts = intent.date.match(/\d+/gu)!.map(Number);
    const year = parts.length === 3 ? parts.shift()! : now.year;
    const [month, day] = parts;
    const date = new Date(Date.UTC(year, month! - 1, day!));
    if (
      date.getUTCFullYear() !== year ||
      date.getUTCMonth() + 1 !== month ||
      date.getUTCDate() !== day
    )
      throw Error("invalid date");
    expected = date.getTime() / 86_400_000;
  }
  if (expected > now.day) throw Error("future date");
  // Convert local calendar boundaries to UTC just once. Search in actual
  // instants rather than subtracting 24 hours across clock changes.
  const firstHour = (hour: number) => {
    const target = expected * 24 + hour;
    let start = (expected - 1) * 86_400_000;
    let end = (expected + 2) * 86_400_000;
    while (start < end) {
      const mid = Math.floor((start + end) / 2);
      const value = local(mid);
      if (value.day * 24 + value.hour < target) start = mid + 1;
      else end = mid;
    }
    return start;
  };
  const hours = new Map<string, readonly [number, number]>([
    ["凌晨", [0, 6]],
    ["早上", [6, 12]],
    ["上午", [6, 12]],
    ["下午", [12, 18]],
    ["晚上", [18, 24]],
  ] as const);
  const window = intent.time ? hours.get(intent.time) : ([0, 24] as const);
  if (!window) throw Error("invalid time");
  const since = firstHour(window[0]);
  const until = Math.min(before, firstHour(window[1]));
  if (since < 0 || since >= until) throw Error("empty range");
  return { since, until };
}

// A name inside a longer name is not an address. Unrecognized boundaries
// require an exact quoted name rather than a fallback to another room.
function namesGroup(text: string, name: string) {
  const at = text.indexOf(name);
  return (
    at >= 0 &&
    /(?:^|请|查|查询|找|搜|搜索|回顾|看看?|一下|核对|总结|整理|在|问|的|[\s，,:：])$/u.test(
      text.slice(0, at),
    ) &&
    /^(?:$|里|内|中|的|消息|记录|讨论|发言|聊了|说了|[，。？！\s,?!])/u.test(
      text.slice(at + name.length),
    )
  );
}

// The original DM selects one source before the turn can queue. The model
// cannot supply a source. Unknown modifiers must never become "all recent".
type Request = { text: string; before: number };
export type GroupSource = {
  roomId: string;
  before: number;
  since: number;
  until: number;
  timeZone: string;
};
async function selectGroup(
  human: MatrixClient,
  member: MatrixClient,
  request: Request,
  timeZone: string,
) {
  const intent = groupHistoryRequest(request.text);
  if (!intent || !Number.isSafeInteger(request.before) || request.before <= 0)
    return;
  const { text, subject, quoted, generic } = intent;
  let interval: ReturnType<typeof calendarFilter>;
  try {
    interval = calendarFilter(intent, request.before, timeZone);
  } catch {
    return;
  }
  const [mine, theirs] = await Promise.all([
    human.getJoinedRooms(),
    member.getJoinedRooms(),
  ]);
  const joined = new Set(theirs.joined_rooms);
  const groups = [];
  for (const id of mine.joined_rooms) {
    // Resolve against the sender's room identities before intersecting
    // membership. A missing addressee cannot nominate another shared room.
    const create = await human.getStateEvent(id, EventType.RoomCreate, "");
    if (
      create["org.hutian.agents-chat.kind"] !== "group" ||
      create[parentRoomField] ||
      (await isRoomArchived(human, id))
    )
      continue;
    const { name } = await human.getStateEvent(id, EventType.RoomName, "");
    if (typeof name === "string" && name.trim()) groups.push({ id, name });
  }
  // Removing a date must not change the addressee (e.g. a name that
  // starts with a date). A second bare name beside a quote is ambiguous.
  const ambiguous = groups.some((g) =>
    quoted.length
      ? subject.includes(g.name)
      : text.includes(g.name) && !subject.includes(g.name),
  );
  const named = groups.filter((g) =>
    quoted.length ? quoted[0] === g.name : namesGroup(subject, g.name),
  );
  const candidates = named.length
    ? named
    : generic && !groups.some((g) => text.includes(g.name))
      ? groups.filter((g) => joined.has(g.id))
      : [];
  if (ambiguous || candidates.length !== 1 || !joined.has(candidates[0]!.id))
    return;
  const group = candidates[0]!;
  // Account for the complete scope around the resolved name. In particular,
  // a modifier that was not understood as a date, time or range stops here.
  const target = quoted.length ? "◇" : group.name;
  if (
    !generic &&
    !["群", "group"].some((label) =>
      groupHistorySubject(subject.replace(target, label)),
    )
  )
    return;
  const scope: GroupSource = {
    roomId: group.id,
    before: request.before,
    ...interval,
    timeZone,
  };
  return { group, scope };
}

export async function bindGroupSource(
  human: MatrixClient,
  member: MatrixClient,
  request: Request,
  timeZone?: string,
) {
  const zone = timeZone ?? Intl.DateTimeFormat().resolvedOptions().timeZone;
  if (typeof zone !== "string" || !zone || zone.length > 100) return;
  return (await selectGroup(human, member, request, zone))?.scope;
}

export async function sharedGroupHistory(
  human: MatrixClient,
  member: MatrixClient,
  request: Request,
  filter: {
    since?: number;
    until?: number;
    query?: string;
    groupSource?: GroupSource;
  },
) {
  const empty = { messages: [], nextCursor: null, origin: "group" };
  const original = filter.groupSource;
  const selected =
    original && typeof original.timeZone === "string" && original.timeZone
      ? await selectGroup(human, member, request, original.timeZone)
      : undefined;
  if (
    !selected ||
    !original ||
    selected.scope.roomId !== original.roomId ||
    selected.scope.before !== original.before ||
    selected.scope.since !== original.since ||
    selected.scope.until !== original.until
  )
    return {
      ...empty,
      note: "群聊或时间范围无法核实，请用户重新指定群名和时间，不要改查其他来源。",
    };
  const { group, scope } = selected;
  const read = (client: MatrixClient) =>
    readHistory(client, { roomId: group.id, limit: 100 });
  const [viewer, agent] = await Promise.all([read(human), read(member)]);
  const visible = new Map(viewer.events.map((e) => [e.event_id, e]));
  const query = filter.query?.trim().toLowerCase();
  const since = Math.max(scope.since, filter.since ?? 0);
  const until = Math.min(filter.until ?? scope.until, scope.until);
  const matches = agent.events.filter((e) => {
    const other = visible.get(e.event_id);
    return (
      e.type === EventType.RoomMessage &&
      e.content.msgtype === MsgType.Text &&
      typeof e.content.body === "string" &&
      e.content["m.relates_to"]?.rel_type !== "m.replace" &&
      e.origin_server_ts >= since &&
      e.origin_server_ts < until &&
      other?.content.body === e.content.body &&
      other.sender === e.sender &&
      other.origin_server_ts === e.origin_server_ts &&
      (!query || e.content.body.toLowerCase().includes(query))
    );
  });
  // Recheck after reading both timelines. A participant can leave mid-read.
  const { joined: current } = await human.getJoinedRoomMembers(group.id);
  const latest = await human.getStateEvent(group.id, EventType.RoomName, "");
  if (
    latest.name !== group.name ||
    (await isRoomArchived(human, group.id)) ||
    !current[human.getSafeUserId()] ||
    !current[member.getSafeUserId()]
  )
    return { ...empty, note: "群名或成员关系已变化，请停止引用。" };
  return {
    ...empty,
    sourceRoomId: group.id,
    group: group.name,
    messages: matches
      .slice(0, 12)
      .reverse()
      .map((e) => ({
        id: e.event_id,
        author: e.sender,
        time: e.origin_server_ts,
        text: e.content.body.slice(0, 500),
        truncated: e.content.body.length > 500,
        link:
          "hutian://chat/" +
          encodeURIComponent(group.id) +
          "/" +
          encodeURIComponent(e.event_id),
      })),
    note: "只核对双方最近各 100 条记录的交集，最多列出 12 条文字摘录。请注明群名和时间，不能据此推断完整历史、正式决定或验收状态。",
  };
}
