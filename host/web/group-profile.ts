import { createHash } from "node:crypto";
import { HTTPError } from "h3";
import {
  EventType,
  MatrixEvent,
  RoomState,
  type IPowerLevelsContent,
  type MatrixClient,
} from "matrix-js-sdk";
import { parentRoomField } from "../../src/room.js";

// Keep all display fields on one state event. This way a profile edit is
// visible to every account through the existing room-name sync, without
// touching channel topics, discussion threads or the room's identity.
const profileKey = "org.hutian.agents-chat.profile";

function reject(status: number, message: string): never {
  throw new HTTPError({ status, message });
}

function field(value: unknown, limit: number): string {
  if (typeof value !== "string" || value.trim().length > limit)
    reject(400, "请检查群资料的内容和长度。");
  return value.trim();
}

function conflict(): never {
  reject(409, "群资料或编辑权限已变化，请刷新后核对。");
}

export function groupProfiles(client: MatrixClient) {
  const pending = new Set<string>();

  async function snapshot(id: string) {
    const selfId = client.getSafeUserId();
    const state = await client.roomState(id);
    const get = (type: EventType, key = "") =>
      state.find((event) => event.type === type && event.state_key === key);
    const me = get(EventType.RoomMember, selfId);
    const creation = get(EventType.RoomCreate);
    const kind = creation?.content["org.hutian.agents-chat.kind"];
    if (
      !creation?.sender ||
      !me ||
      me.content.membership !== "join" ||
      (kind !== undefined && kind !== "group") ||
      creation.content[parentRoomField] ||
      get(EventType.RoomEncryption)
    )
      reject(404, "请选择已加入的普通群聊。");

    const ownerId = creation.sender;
    const name = get(EventType.RoomName);
    const extra = name?.content[profileKey];
    const powers = get(EventType.RoomPowerLevels);
    // Let the SDK resolve the creator's effective power for this room version.
    const room = new RoomState(id);
    room.setStateEvents(
      [creation, me, ...(powers ? [powers] : [])].map(
        (event) => new MatrixEvent({ ...event, room_id: id }),
      ),
    );
    const levels = (powers?.content ?? {}) as IPowerLevelsContent;
    const memberLevel = levels.users_default ?? 0;
    const nameLevel =
      levels.events?.[EventType.RoomName] ?? levels.state_default ?? 50;
    const selfLevel = room.getMember(selfId)?.powerLevel ?? 0;
    const everyone = nameLevel <= memberLevel;
    const canEdit =
      !!powers &&
      (everyone || selfId === ownerId) &&
      room.maySendStateEvent(EventType.RoomName, selfId);
    const canManage =
      canEdit &&
      selfId === ownerId &&
      selfLevel > memberLevel &&
      room.maySendStateEvent(EventType.RoomPowerLevels, selfId);
    const revision = createHash("sha256")
      .update(
        JSON.stringify([
          id,
          creation.event_id,
          name?.event_id,
          powers?.event_id,
        ]),
      )
      .digest("hex");
    return {
      name,
      powers,
      levels,
      memberLevel,
      ownerLevel: Math.min(100, selfLevel),
      profile: {
        name: typeof name?.content.name === "string" ? name.content.name : "",
        topic: typeof extra?.topic === "string" ? extra.topic : "",
        description:
          typeof extra?.description === "string" ? extra.description : "",
        selfId,
        ownerId,
        editScope: everyone ? "everyone" : "owner",
        canEdit,
        canManage,
        revision,
      },
    };
  }

  async function update(id: string, input: Record<string, unknown>) {
    const name = field(input.name, 80);
    const topic = field(input.topic, 100);
    const description = field(input.description, 240);
    const scope = input.editScope;
    if (!name || (scope !== "owner" && scope !== "everyone"))
      reject(400, "请填写群名称并选择编辑权限。");
    if (pending.has(id)) conflict();
    pending.add(id);
    try {
      let current = await snapshot(id);
      const { profile } = current;
      if (profile.revision !== input.revision) conflict();
      const changePolicy = scope !== profile.editScope;
      if (!profile.canEdit || (changePolicy && !profile.canManage))
        reject(403, "你没有修改这些群资料的权限。");

      if (
        name !== profile.name ||
        topic !== profile.topic ||
        description !== profile.description
      ) {
        const content = {
          ...current.name?.content,
          name,
          [profileKey]: { topic, description },
        };
        const sent = await client.sendStateEvent(
          id,
          EventType.RoomName,
          content,
        );
        const fresh = await snapshot(id);
        if (
          fresh.name?.event_id !== sent.event_id ||
          fresh.powers?.event_id !== current.powers?.event_id
        )
          conflict();
        current = fresh;
      }
      if (changePolicy) {
        // Only change the threshold for this one event, and only after
        // confirming the creator still controls the original power state.
        if (
          !current.profile.canManage ||
          current.ownerLevel <= current.memberLevel
        )
          conflict();
        const { levels } = current;
        const sent = await client.sendStateEvent(
          id,
          EventType.RoomPowerLevels,
          {
            ...levels,
            events: {
              ...levels.events,
              [EventType.RoomName]:
                scope === "everyone" ? current.memberLevel : current.ownerLevel,
            },
          },
        );
        const fresh = await snapshot(id);
        if (
          fresh.powers?.event_id !== sent.event_id ||
          fresh.name?.event_id !== current.name?.event_id ||
          fresh.profile.editScope !== scope
        )
          conflict();
        current = fresh;
      }
      return current.profile;
    } finally {
      pending.delete(id);
    }
  }

  return { read: async (id: string) => (await snapshot(id)).profile, update };
}
