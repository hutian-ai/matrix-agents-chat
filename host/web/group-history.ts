import { EventType, MsgType, type MatrixClient } from "matrix-js-sdk";
import { readHistory } from "../../src/message.js";
import { isRoomArchived, parentRoomField } from "../../src/room.js";

// Selection comes from the human's Matrix message. Neither a model-supplied
// room ID nor membership on just one side can select a source.
export async function sharedGroupHistory(
  human: MatrixClient,
  member: MatrixClient,
  request: { text: string; before: number },
  filter: { since?: number; until?: number; query?: string },
) {
  const text = request.text.replace(/^>.*$/gm, "").trim();
  const empty = { messages: [], nextCursor: null, origin: "group" };
  if (
    !request.before ||
    !/群(?:里|聊|内|中|的|[」”"])|group chat/iu.test(text) ||
    /(?:不要|不用|别|禁止|无需).{0,10}群|(?:don't|do not).*group chat/iu.test(
      text,
    )
  )
    return { ...empty, note: "请在私聊中明确说明要核对的群聊。" };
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
  const quoted = [...text.matchAll(/[「“"]([^」”"\n]+)[」”"]/gu)].map(
    (m) => m[1],
  );
  const named = groups.filter((g) =>
    quoted.length ? quoted.includes(g.name) : text.includes(g.name),
  );
  const generic =
    /(?:^|昨天|今天|前天|刚才|之前|在|看|下|问|查|[\s，。])群(?:里|聊|内|中)|group chat/iu.test(
      text,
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
  let since = filter.since ?? 0;
  let until = Math.min(filter.until ?? request.before, request.before);
  const relative = text.match(/前天|昨天|昨日|昨晚|今天|今日/g);
  if (relative?.length === 1) {
    const day = new Date(request.before);
    day.setHours(0, 0, 0, 0);
    day.setDate(
      day.getDate() +
        (/今天|今日/.test(relative[0]!) ? 1 : relative[0] === "前天" ? -1 : 0),
    );
    until = Math.min(until, day.getTime());
    day.setDate(day.getDate() - 1);
    since = Math.max(since, day.getTime());
  }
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
