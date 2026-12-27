import { EventType, MsgType, type MatrixClient } from "matrix-js-sdk";
import { groupHistoryRequest } from "../../src/group-history-request.js";
import { readHistory } from "../../src/message.js";
import { isRoomArchived, parentRoomField } from "../../src/room.js";

// Compare calendar dates in the sender's zone. UTC is used only to number
// civil dates, so a 23-hour or 25-hour day still counts as one day.
function calendarDay(timeZone?: string) {
  const format = new Intl.DateTimeFormat("en-US", {
    timeZone,
    year: "numeric",
    month: "numeric",
    day: "numeric",
  });
  return (time: number) => {
    const parts = Object.fromEntries(
      format.formatToParts(time).map(({ type, value }) => [type, value]),
    );
    return (
      Date.UTC(Number(parts.year), Number(parts.month) - 1, Number(parts.day)) /
      86_400_000
    );
  };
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
  const { text, quoted, generic, dayOffset } = intent;
  let withinDay: (time: number) => boolean = () => true;
  if (dayOffset !== undefined) {
    try {
      const day = calendarDay(filter.timeZone);
      const expected = day(request.before) + dayOffset;
      withinDay = (time) => day(time) === expected;
    } catch {
      return { ...empty, note: "无法确认发送端时区，请指定查询日期。" };
    }
  }
  const [mine, theirs] = await Promise.all([
    human.getJoinedRooms(),
    member.getJoinedRooms(),
  ]);
  const joined = new Set(theirs.joined_rooms);
  const groups = [];
  for (const id of mine.joined_rooms) {
    if (!joined.has(id)) continue;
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
  const named = groups.filter((g) =>
    quoted.length ? quoted.includes(g.name) : text.includes(g.name),
  );
  const candidates = named.length
    ? named
    : generic && !quoted.length
      ? groups
      : [];
  if (candidates.length !== 1) {
    return {
      ...empty,
      note: groups.length
        ? "无法唯一确定群聊。请用户在私聊中写出完整群名，不要猜测或转查其他来源。"
        : "没有双方都加入的可用群聊。",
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
  if (!current[human.getSafeUserId()] || !current[member.getSafeUserId()])
    return { ...empty, note: "成员关系已变化，请停止引用。" };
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
