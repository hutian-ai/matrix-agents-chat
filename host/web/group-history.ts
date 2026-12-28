import { EventType, MsgType, type MatrixClient } from "matrix-js-sdk";
import { readHistory } from "../../src/message.js";
import { isRoomArchived, parentRoomField } from "../../src/room.js";

const maxHours = 31 * 24;
const hourMs = 3600000;
type Request = { before: number };
export type GroupSource = {
  roomId: string;
  before: number;
  since: number;
  until: number;
  timeZone: string;
};
// Resolve the authorized room by identity. Names are display metadata only.
async function groupFor(
  human: MatrixClient,
  member: MatrixClient,
  roomId: string,
) {
  if (
    typeof roomId !== "string" ||
    !roomId.startsWith("!") ||
    roomId.length > 500
  )
    return;
  const memberships = await Promise.all([
    human.getJoinedRooms(),
    member.getJoinedRooms(),
  ]);
  if (!memberships.every((m) => m.joined_rooms.includes(roomId))) return;
  const create = await human.getStateEvent(roomId, EventType.RoomCreate, "");
  if (
    create["org.hutian.agents-chat.kind"] !== "group" ||
    create[parentRoomField] ||
    (await isRoomArchived(human, roomId))
  )
    return;
  const name = await human.getStateEvent(roomId, EventType.RoomName, "").then(
    (data) => data.name,
    () => undefined,
  );
  return { id: roomId, name: typeof name === "string" ? name : roomId };
}
export async function bindGroupSource(
  human: MatrixClient,
  member: MatrixClient,
  request: Request & { groupId: string | undefined; hours: number | undefined },
) {
  const { before, groupId, hours } = request;
  if (
    !groupId ||
    !hours ||
    !Number.isSafeInteger(hours) ||
    hours < 1 ||
    hours > maxHours ||
    !Number.isSafeInteger(before) ||
    before <= 0 ||
    !(await groupFor(human, member, groupId))
  )
    return;
  return {
    roomId: groupId,
    before,
    since: Math.max(0, before - hours * hourMs),
    until: before,
    timeZone: "UTC",
  };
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
  const scope = filter.groupSource;
  const group =
    scope &&
    scope.before === request.before &&
    [scope.before, scope.since, scope.until].every(Number.isSafeInteger) &&
    scope.since >= Math.max(0, scope.before - maxHours * hourMs) &&
    scope.since < scope.until &&
    scope.until <= scope.before
      ? await groupFor(human, member, scope.roomId)
      : undefined;
  if (!scope || !group)
    return { ...empty, note: "无法核实原群及时间范围，请重新选择。" };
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

  if (
    (await isRoomArchived(human, group.id)) ||
    !current[human.getSafeUserId()] ||
    !current[member.getSafeUserId()]
  )
    return { ...empty, note: "成员关系已变化，请停止引用。" };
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
