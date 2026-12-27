import { EventType, MsgType, type MatrixClient } from "matrix-js-sdk";
import { groupHistoryRequest } from "../../src/group-history-request.js";
import { readHistory } from "../../src/message.js";
import { isRoomArchived, parentRoomField } from "../../src/room.js";

// Compare local calendar fields. UTC numbers civil days, not elapsed time,
// so a daylight-saving transition does not widen the selected date.
function calendarFilter(
  intent: NonNullable<ReturnType<typeof groupHistoryRequest>>,
  before: number,
  timeZone?: string,
) {
  if (!intent.date) return () => true;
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
  return (timestamp: number) => {
    const { day, hour } = local(timestamp);
    if (day !== expected) return false;
    switch (intent.time) {
      case "凌晨":
        return hour < 6;
      case "早上":
      case "上午":
        return hour >= 6 && hour < 12;
      case "下午":
        return hour >= 12 && hour < 18;
      case "晚上":
        return hour >= 18;
      default:
        return true;
    }
  };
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

// Selection comes from the human's Matrix message. Neither a model-supplied
// room ID nor membership on just one side can select a source.
export async function sharedGroupHistory(
  human: MatrixClient,
  member: MatrixClient,
  request: { text: string; before: number },
  filter: { since?: number; until?: number; query?: string; timeZone?: string },
) {
  const intent = groupHistoryRequest(request.text);
  const empty = { messages: [], nextCursor: null, origin: "group" };
  if (!request.before || !intent)
    return { ...empty, note: "请在私聊中明确说明要核对的群聊。" };
  const { text, subject, quoted, generic } = intent;
  let withinDay: (time: number) => boolean;
  try {
    withinDay = calendarFilter(intent, request.before, filter.timeZone);
  } catch {
    return { ...empty, note: "无法确认查询日期或时区，请用户指定完整日期。" };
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
  if (ambiguous || candidates.length !== 1 || !joined.has(candidates[0]!.id)) {
    return {
      ...empty,
      note: "无法唯一确定双方都可见的群聊。请用户用「完整群名」指定，不要猜测或转查其他来源。",
    };
  }
  const group = candidates[0]!;
  const read = (client: MatrixClient) =>
    readHistory(client, { roomId: group.id, limit: 100 });
  const [viewer, agent] = await Promise.all([read(human), read(member)]);
  const visible = new Map(viewer.events.map((e) => [e.event_id, e]));
  const query = filter.query?.trim().toLowerCase();
  const since = filter.since ?? 0;
  const until = Math.min(filter.until ?? request.before, request.before);
  const matches = agent.events.filter((e) => {
    const other = visible.get(e.event_id);
    return (
      e.type === EventType.RoomMessage &&
      e.content.msgtype === MsgType.Text &&
      typeof e.content.body === "string" &&
      e.content["m.relates_to"]?.rel_type !== "m.replace" &&
      e.origin_server_ts >= since &&
      e.origin_server_ts < until &&
      withinDay(e.origin_server_ts) &&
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
