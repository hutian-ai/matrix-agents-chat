import { readContextPage } from "../../src/context-history.js";
import { chatChanges } from "./chat-changes.js";
import { searchRoom } from "./room-search.js";
import { watch } from "node:fs";
import { access, readdir, readFile, stat } from "node:fs/promises";
import { resolve } from "node:path";
import { loadDotenv } from "c12";
import { cleanEnv, port } from "envalid";
import { H3, HTTPError, readBody, serve } from "h3";
import {
  EventType,
  MatrixError,
  MsgType,
  Method,
  type IEvent,
} from "matrix-js-sdk";
import { staticMiddleware } from "srvx/static";
import { loadLocalClient, loadLocalRoom } from "../../src/local.js";
import {
  readHistory,
  readHistoryThrough,
  readThread,
  threadOf,
  executionThread,
  readExecutionThread,
  sendMessage,
} from "../../src/message.js";
import {
  assertPlaintextRoom,
  ensureRoom,
  parentRoomField,
  inviteMember,
  joinRoom,
  isRoomArchived,
  setRoomArchived,
} from "../../src/room.js";
import {
  HostRequestError,
  inspectHostRequest,
  deliverPreparedReply,
  jobLocation,
  type HostContext,
} from "../dock-host.js";
import {
  activeHostRequests,
  legacyHostRequest,
  hostOutcome,
  launchHostRequest,
  queueEntries,
  pumpHostQueue,
  changeQueuedRequest,
  insertQueuedRequest,
  movableQueue,
  moveQueuedRequest,
} from "../host-worker.js";
import { collapsedActivity, readActivityPage } from "../activity-history.js";
import { retrieveHostOutputs } from "../host-outputs.js";
import { readHostRuntime } from "../host-runtime.js";
import {
  readHostActivity,
  rejectedPermissionTools,
  sendHostControl,
} from "../host-activity.js";
import {
  ensureManagedAgent,
  loadAgentProfiles,
  publicAgent,
  type AgentProfile,
} from "../agents.js";
import {
  uploadChatFile,
  uploadedChatFile,
  downloadChatFile,
  type ChatFile,
} from "../chat-files.js";

async function main() {
  const root = resolve(import.meta.dirname, "../..");
  const environment = await loadDotenv({
    cwd: root,
    fileName: ".local/web.env",
    env: process.env,
    interpolate: false,
  });
  const configuration = cleanEnv(environment, {
    WEB_PORT: port({ default: 3310 }),
  });
  const origin = `http://127.0.0.1:${configuration.WEB_PORT}`;
  const host = new URL(origin).host;
  const directory = resolve(root, ".local/web-dist");
  await access(resolve(directory, "index.html"));
  const human = await loadLocalClient();
  let agents = await loadAgentProfiles();
  const defaultRoomId = await loadLocalRoom(human);
  for (const agent of agents) {
    if (
      human.getSafeUserId() === agent.client.getSafeUserId() ||
      human.getHomeserverUrl() !== agent.client.getHomeserverUrl()
    ) {
      throw new Error("助手需要同一服务上的独立聊天身份。");
    }
    if (agent.hostConfigFile) {
      const settings = await loadDotenv({
        cwd: root,
        fileName: agent.hostConfigFile,
        env: {},
        interpolate: false,
      });
      if (settings.HOST_ALLOWED_SENDER !== human.getSafeUserId())
        throw new Error("宿主允许的发送者与网页使用的账号不一致。");
    }
  }
  const byUserId = new Map(
    agents.map((agent) => [agent.client.getSafeUserId(), agent]),
  );

  function reject(status: number, message: string): never {
    throw new HTTPError({ status, message });
  }

  async function roomName(roomId: string) {
    try {
      const value = await human.getStateEvent(roomId, EventType.RoomName, "");
      return typeof value.name === "string" && value.name.trim()
        ? value.name
        : roomId;
    } catch (error) {
      if (error instanceof MatrixError && error.errcode === "M_NOT_FOUND")
        return roomId;
      throw error;
    }
  }

  // 阅读和发送由人的原生成员身份授权；执行另行核对所选 Agent 的成员身份。
  async function requireRoom(value: unknown) {
    if (
      typeof value !== "string" ||
      !value.startsWith("!") ||
      value.length > 500
    )
      reject(400, "请选择有效的房间。");
    try {
      const membership = await human.getStateEvent(
        value,
        EventType.RoomMember,
        human.getSafeUserId(),
      );
      if (membership.membership !== "join")
        reject(404, "房间不存在，或你尚未加入。");
      await assertPlaintextRoom(human, value);
    } catch (error) {
      if (
        error instanceof MatrixError &&
        ["M_FORBIDDEN", "M_NOT_FOUND"].includes(error.errcode ?? "")
      ) {
        reject(404, "房间不存在，或你尚未加入。");
      }
      if (error instanceof Error && error.message === "CHAT_ENCRYPTED_ROOM")
        reject(409, "当前网页仅支持明文房间。");
      throw error;
    }
    return value;
  }

  function configuredAgent(value: unknown) {
    const agent = agents.find((profile) => profile.id === value);
    if (!agent) reject(400, "请选择已接入的助手。");
    return agent;
  }

  async function requireAgent(roomId: string, value: unknown) {
    const agent = configuredAgent(value);
    if (!agent.hostConfigFile)
      reject(409, "这位助手通过外部 SDK 接入，尚未配置网页执行宿主。");
    try {
      const member = await agent.client.getStateEvent(
        roomId,
        EventType.RoomMember,
        agent.client.getSafeUserId(),
      );
      if (member.membership !== "join")
        reject(409, "所选助手尚未加入当前房间，请先邀请。");
    } catch (error) {
      if (
        error instanceof MatrixError &&
        ["M_FORBIDDEN", "M_NOT_FOUND"].includes(error.errcode ?? "")
      ) {
        reject(409, "所选助手尚未加入当前房间，请先邀请。");
      }
      throw error;
    }
    return agent;
  }

  async function messageId(body: unknown) {
    if (
      !body ||
      typeof body !== "object" ||
      !("eventId" in body) ||
      typeof body.eventId !== "string" ||
      body.eventId.length > 500 ||
      !body.eventId.startsWith("$")
    ) {
      reject(400, "请选择一条有效消息。");
    }
    const roomId = await requireRoom(
      "roomId" in body ? body.roomId : undefined,
    );
    const event = await human
      .fetchRoomEvent(roomId, body.eventId)
      .catch((error) => {
        if (
          error instanceof MatrixError &&
          ["M_FORBIDDEN", "M_NOT_FOUND"].includes(error.errcode ?? "")
        )
          reject(404, "当前房间没有这条消息。");
        throw error;
      });
    if (
      event.event_id !== body.eventId ||
      event.sender !== human.getSafeUserId() ||
      event.type !== EventType.RoomMessage ||
      event.content?.msgtype !== MsgType.Text ||
      !event.content.body?.trim()
    ) {
      reject(403, "只能把自己在当前房间发送的文本交给助手。");
    }
    const agent = await requireAgent(
      roomId,
      "agentId" in body ? body.agentId : undefined,
    );
    return { roomId, eventId: body.eventId, agent, source: event };
  }

  // Only a directly addressed text message can be delivered intact by steer.
  // Matrix threads include a fallback reply to the root even without a quote.
  function insertionText(content: IEvent["content"], userId: string) {
    const mentions = content["m.mentions"]?.user_ids;
    const relation = content["m.relates_to"];
    if (
      content.msgtype !== MsgType.Text ||
      !Array.isArray(mentions) ||
      mentions.length !== 1 ||
      mentions[0] !== userId ||
      content["org.hutian.agents-chat.attachments"] ||
      (relation?.["m.in_reply_to"] && !relation.is_falling_back) ||
      typeof content.body !== "string" ||
      !content.body.trim() ||
      content.body.length > 16000
    )
      return null;
    return content.body;
  }

  function checkingAdmission(
    item: { state: string; waitReason?: string } | undefined,
    activityState?: string,
  ) {
    return (
      item?.state === "dispatching" &&
      Boolean(item.waitReason) &&
      (!activityState ||
        activityState === "starting" ||
        activityState === "queued")
    );
  }

  const finishedStates = new Set([
    "replied",
    "skipped",
    "completed",
    "failed",
    "cancelled",
  ]);
  function observedState(
    job: Awaited<ReturnType<typeof inspectHostRequest>>,
    outcome: Awaited<ReturnType<typeof hostOutcome>>,
    removed: boolean,
    queued: boolean,
    running: boolean,
  ) {
    if (job?.replyEventId) return "replied";
    if (job && finishedStates.has(job.state)) return job.state;
    if (removed) return "cancelled";
    if (queued) return "queued";
    if (running) return "running";
    return outcome?.result?.state ?? job?.state ?? "idle";
  }

  async function launch(
    agent: AgentProfile,
    roomId: string,
    eventId: string,
    resumeOnly: boolean,
    threadRootId: string | null,
    context?: HostContext,
  ) {
    try {
      await launchHostRequest(
        agent,
        roomId,
        eventId,
        resumeOnly,
        context,
        threadRootId,
      );
      if (context?.interactive && !resumeOnly) pump();
    } catch (error) {
      reject(
        409,
        error instanceof HostRequestError
          ? error.message
          : "宿主正在接收另一个请求，请稍后核对原消息。",
      );
    }
    return { accepted: true };
  }

  const app = new H3({
    debug: false,
    silent: true,
    onError: (error) =>
      Response.json(
        {
          error:
            error.status < 500
              ? error.message
              : "服务暂时不可用，请检查本机服务后重试。",
        },
        { status: error.status },
      ),
  }).use((event) => {
    if (event.req.headers.get("host") !== host)
      reject(403, "请从本机页面访问。");
    if (
      !["GET", "HEAD"].includes(event.req.method) &&
      (event.req.headers.get("origin") !== origin ||
        event.req.headers.get("content-type")?.split(";")[0] !==
          "application/json")
    ) {
      reject(403, "请从当前聊天室页面提交操作。");
    }
    event.res.headers.set("X-Matrix-Agents-Host-Protocol", "1");
    event.res.headers.set("Cache-Control", "no-store");
    event.res.headers.set("X-Content-Type-Options", "nosniff");
    event.res.headers.set("Referrer-Policy", "no-referrer");
    event.res.headers.set(
      "Content-Security-Policy",
      "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; object-src 'none'",
    );
  });

  app.get("/api/health", () => ({ status: "ok", protocolVersion: 1 }));
  app.get("/api/runtime", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const clientId = query.get("clientId");
    const nodeId = query.get("nodeId") ?? undefined;
    if (
      !clientId?.match(/^[\da-f-]{36}$/i) ||
      (nodeId && !/^[\da-f-]{36}$/i.test(nodeId))
    )
      reject(400, "请选择有效执行连接。");
    try {
      return await readHostRuntime(clientId, nodeId, agents);
    } catch (error) {
      reject(
        409,
        error instanceof HostRequestError
          ? error.message
          : "执行连接暂不可读取，请核对原运行；不需要重新导入凭据。",
      );
    }
  });

  app.post("/api/agents", async (event) => {
    const body = await readBody<{
      id?: unknown;
      name?: unknown;
      description?: unknown;
    }>(event);
    if (
      !body ||
      typeof body.id !== "string" ||
      !/^[a-z][a-z0-9-]{0,49}$/u.test(body.id) ||
      typeof body.name !== "string" ||
      !body.name.trim() ||
      body.name.length > 80 ||
      typeof body.description !== "string" ||
      body.description.length > 240
    )
      reject(400, "请输入有效的助手标识、名称与职责。");
    const name = body.name.trim();
    const registered = agents.find((profile) => profile.id === body.id);
    if (
      registered?.name === name &&
      registered.description === body.description
    )
      return { agent: publicAgent(registered) };
    try {
      const agent = await ensureManagedAgent({
        id: body.id,
        name,
        description: body.description,
      });
      // Concurrent registrations of different members must both stay visible.
      agents = [...agents.filter((profile) => profile.id !== agent.id), agent];
      byUserId.set(agent.client.getSafeUserId(), agent);
      return { agent: publicAgent(agent) };
    } catch {
      reject(
        409,
        "助手身份尚未确认，请检查受管身份与宿主配置；再次操作会核对原身份。",
      );
    }
  });

  const changes = await chatChanges(human, resolve(root, ".local"));
  app.get("/api/chat/changes", (event) => {
    const params = new URL(event.req.url).searchParams;
    return changes.wait(
      params.get("cursor") ?? "",
      event.req.signal,
      params.get("room") ?? undefined,
    );
  });

  // The parent is part of the immutable Matrix creation event. Remember only
  // IDs to exclude, never membership, visibility, room names or permissions.
  const childRooms = new Set<string>();
  app.get("/api/rooms", async (event) => {
    const params = new URL(event.req.url).searchParams;
    const includeArchived = params.get("includeArchived") === "true";
    const topLevelOnly = params.get("topLevelOnly") === "true";
    const own = await human.getJoinedRooms();
    const rooms = await Promise.all(
      own.joined_rooms.map(async (id) => {
        if (topLevelOnly && childRooms.has(id)) return null;
        try {
          await assertPlaintextRoom(human, id);
        } catch (error) {
          if (error instanceof Error && error.message === "CHAT_ENCRYPTED_ROOM")
            return null;
          if (
            error instanceof MatrixError &&
            ["M_FORBIDDEN", "M_NOT_FOUND"].includes(error.errcode ?? "")
          )
            return null;
          throw error;
        }
        const archived = await isRoomArchived(human, id);
        if (archived && !includeArchived) return null;
        const creation = await human.getStateEvent(
          id,
          EventType.RoomCreate,
          "",
        );
        if (
          typeof creation[parentRoomField] === "string" &&
          creation[parentRoomField]
        ) {
          childRooms.add(id);
          if (topLevelOnly) return null;
        }
        const kind = creation["org.hutian.agents-chat.kind"];
        let topic: string | undefined;
        if (kind === "channel") {
          try {
            topic = (await human.getStateEvent(id, EventType.RoomTopic, ""))
              .topic;
          } catch (error) {
            if (!(
              error instanceof MatrixError && error.errcode === "M_NOT_FOUND"
            ))
              throw error;
          }
        }

        return {
          id,
          name: await roomName(id),
          ...(topic ? { topic } : {}),
          ...(typeof creation[parentRoomField] === "string"
            ? { parentRoomId: creation[parentRoomField] }
            : {}),
          kind: kind === "direct" || kind === "channel" ? kind : "group",
          archived,
        };
      }),
    );
    return {
      rooms: rooms
        .filter((room) => room !== null)
        .sort(
          (a, b) =>
            a.name.localeCompare(b.name, "zh-CN") || a.id.localeCompare(b.id),
        ),
      agents: agents.map(publicAgent),
      defaultRoomId,
    };
  });

  app.post("/api/rooms/archive", async (event) => {
    const body = await readBody<{ roomId?: unknown; archived?: unknown }>(
      event,
    );
    const roomId = await requireRoom(body?.roomId);
    if (typeof body?.archived !== "boolean")
      reject(400, "请选择归档或恢复房间。");
    return setRoomArchived(human, roomId, body.archived);
  });

  app.post("/api/rooms/search", async (event) => {
    const body = await readBody<{
      roomId?: unknown;
      query?: unknown;
      from?: unknown;
    }>(event);
    if (
      typeof body?.query !== "string" ||
      !body.query.trim() ||
      body.query.length > 120 ||
      (body.from !== undefined &&
        (typeof body.from !== "string" || body.from.length > 4000))
    )
      reject(400, "搜索条件无效。");
    const roomId = await requireRoom(body.roomId);
    return searchRoom(
      human,
      byUserId,
      roomId,
      body.query.trim().toLowerCase(),
      body.from,
      event.req.signal,
    );
  });

  app.post("/api/rooms/read", async (event) => {
    const body = await readBody<{ roomId?: unknown; eventId?: unknown }>(event);
    const roomId = await requireRoom(body?.roomId);
    const id = body?.eventId;
    if (typeof id !== "string" || !id.startsWith("$") || id.length > 500)
      reject(400, "消息位置无效。");
    const original = await human.fetchRoomEvent(roomId, id);
    if (original.event_id !== id || original.type !== EventType.RoomMessage)
      reject(404, "原消息不存在。");
    await human.setRoomReadMarkersHttpRequest(roomId, id, undefined, id);
    return { read: id };
  });

  async function readChatPreview(roomId: string) {
    const userId = human.getSafeUserId();
    const path = `/user/${encodeURIComponent(userId)}/rooms/${encodeURIComponent(roomId)}/account_data/m.fully_read`;
    const [first, receipt] = await Promise.all([
      readHistory(human, { roomId, limit: 8 }),
      human.http
        .authedRequest<{ event_id: string }>(Method.Get, path)
        .catch((error) => {
          if (error instanceof MatrixError && error.errcode === "M_NOT_FOUND")
            return null;
          throw error;
        }),
    ]);
    let page = first;
    let message: (typeof first.events)[number] | undefined;
    let unread = 0;
    let reachedReadPosition = false;
    for (;;) {
      for (const event of page.events) {
        if (event.event_id === receipt?.event_id) reachedReadPosition = true;
        const content = event.content;
        if (
          content?.msgtype !== MsgType.Text ||
          typeof content.body !== "string" ||
          !content.body.trim() ||
          content["m.relates_to"]?.rel_type === "m.replace"
        )
          continue;
        message ??= event;
        // Sending a chat message also acknowledges the preceding conversation.
        if (event.sender === userId) reachedReadPosition = true;
        if (reachedReadPosition) return { message, unread };
        if (++unread >= 100) return { message, unread }; // The badge displays 99+.
      }
      if (!page.nextCursor || !page.events.length) return { message, unread };
      page = await readHistory(human, {
        roomId,
        from: page.nextCursor,
        limit: 100,
      });
    }
  }

  app.post("/api/rooms/previews", async (event) => {
    const body = await readBody<{ roomIds?: unknown }>(event);
    if (
      !Array.isArray(body?.roomIds) ||
      !body.roomIds.every(
        (id: unknown) =>
          typeof id === "string" && id.startsWith("!") && id.length <= 500,
      )
    )
      reject(400, "会话目录无效。");
    const requested = new Set(body.roomIds);
    const joined = await human.getJoinedRooms();
    const roomIds = joined.joined_rooms.filter((id) => requested.has(id));
    const previews: Record<
      string,
      {
        text: string;
        timestamp: number;
        sender: string;
        peers: string[];
        unread?: number;
        eventId: string;
        attention?: "working" | "approval";
      }
    > = {};
    const operations = await activeHostRequests();
    for (let offset = 0; offset < roomIds.length; offset += 8) {
      await Promise.all(
        roomIds.slice(offset, offset + 8).map(async (roomId) => {
          try {
            const [{ message, unread }, membership] = await Promise.all([
              readChatPreview(roomId),
              human.getJoinedRoomMembers(roomId),
            ]);
            if (!message) return;
            const peers = Object.entries(membership.joined)
              .filter(([id]) => id !== human.getSafeUserId())
              .map(
                ([id, member]) =>
                  byUserId.get(id)?.name ?? member.display_name ?? id,
              );
            let attention: "working" | "approval" | undefined;
            for (const active of operations.filter(
              (op) => op.roomId === roomId,
            )) {
              const agent = agents.find((a) => a.id === active.agentId);
              const activity = agent
                ? await readHostActivity(agent.client, roomId, active.eventId)
                : null;
              if (
                activity?.interactions?.some(
                  (i: { status: string }) => i.status === "pending",
                )
              ) {
                attention = "approval";
                break;
              }
              if (
                !["completed", "failed", "cancelled"].includes(activity?.state)
              )
                attention = "working";
            }
            previews[roomId] = {
              unread,
              text: message.content.body
                .replace(/\s+/gu, " ")
                .trim()
                .slice(0, 200),
              timestamp: message.origin_server_ts,
              eventId: message.event_id,
              sender:
                message.sender === human.getSafeUserId()
                  ? "你"
                  : (byUserId.get(message.sender)?.name ?? message.sender),
              peers,
              ...(attention ? { attention } : {}),
            };
          } catch {
            // A room can leave the directory or become encrypted during this read.
          }
        }),
      );
    }
    return previews;
  });

  function roomRateLimit(error: unknown, pending: boolean) {
    if (!(error instanceof MatrixError) || !error.isRateLimitError())
      throw error;
    const headers = new Headers();
    if (pending) headers.set("X-Matrix-Membership-Pending", "1");
    try {
      const ms = error.getRetryAfterMs();
      if (ms !== null && Number.isFinite(ms))
        headers.set("Retry-After", String(Math.max(1, Math.ceil(ms / 1000))));
    } catch {
      // A malformed upstream delay must not turn a known 429 into a 500.
    }
    return Response.json(
      {
        error: pending
          ? "房间已存在，成员邀请受限，请稍后重试。"
          : "建房请求过于频繁，请稍后重试。",
      },
      { status: 429, headers },
    );
  }

  // Only a confirmed room may report a pending invitation. The client retries
  // against the same alias; members already joined need no further join.
  async function addMembers(roomId: string, invited: AgentProfile[]) {
    try {
      for (const agent of invited) {
        const state = await inviteMember(
          human,
          roomId,
          agent.client.getSafeUserId(),
        );
        if (state !== "join") await joinRoom(agent.client, roomId);
      }
    } catch (error) {
      return roomRateLimit(error, true);
    }
  }

  app.post("/api/rooms", async (event) => {
    const body = await readBody<{
      name?: unknown;
      transactionId?: unknown;
      agentIds?: unknown;
      kind?: unknown;
      topic?: unknown;
      parentRoomId?: unknown;
    }>(event);
    if (
      !body ||
      typeof body.name !== "string" ||
      !body.name.trim() ||
      body.name.length > 80 ||
      typeof body.transactionId !== "string" ||
      !/^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/u.test(body.transactionId)
    ) {
      reject(400, "请输入 1 到 80 个字符的房间名称，并沿用创建请求。");
    }
    if (
      !Array.isArray(body.agentIds) ||
      body.agentIds.length > agents.length ||
      new Set(body.agentIds).size !== body.agentIds.length
    ) {
      reject(400, "请选择要加入房间的助手。");
    }
    if (
      body.topic !== undefined &&
      (body.kind !== "channel" ||
        typeof body.topic !== "string" ||
        body.topic.length > 240)
    )
      reject(400, "频道说明最多 240 字。");
    const invited = body.agentIds.map(configuredAgent);
    if (
      body.kind !== undefined &&
      !["direct", "group", "channel"].includes(String(body.kind))
    )
      reject(400, "请选择私聊、群聊或频道。");
    if (body.kind === "direct" && invited.length !== 1)
      reject(400, "私聊只能选择一位助手。");
    const parentRoomId =
      body.parentRoomId === undefined
        ? undefined
        : await requireRoom(body.parentRoomId);
    if (parentRoomId) {
      const [parent, members] = await Promise.all([
        human.getStateEvent(parentRoomId, EventType.RoomCreate, ""),
        human.getJoinedRoomMembers(parentRoomId),
      ]);
      if (
        parent[parentRoomField] ||
        invited.some(
          (a) => !Object.hasOwn(members.joined, a.client.getSafeUserId()),
        )
      )
        reject(409, "来源房间或成员已变化，请重新选择。");
    }
    // 固定别名使创建超时后的重试回到原房间；邀请、接受邀请也可继续完成。
    const result = await ensureRoom(human, {
      aliasLocalpart: parentRoomId
        ? `web-linked-${body.transactionId}`
        : `web-${body.transactionId}`,
      ...(parentRoomId ? { parentRoomId } : {}),
      name: body.name.trim(),
      ...(typeof body.topic === "string" && body.topic.trim()
        ? { topic: body.topic.trim() }
        : {}),
      ...(body.kind === undefined
        ? {}
        : { kind: body.kind as "direct" | "group" | "channel" }),
    }).catch((error: unknown) => roomRateLimit(error, false));
    if (result instanceof Response) return result;
    await assertPlaintextRoom(human, result.roomId);
    const pending = await addMembers(result.roomId, invited);
    if (pending) return pending;
    return {
      room: {
        id: result.roomId,
        name: await roomName(result.roomId),
        ...(parentRoomId ? { parentRoomId } : {}),
      },
    };
  });

  app.post("/api/members", async (event) => {
    const body = await readBody<{ roomId?: unknown; agentId?: unknown }>(event);
    const roomId = await requireRoom(body?.roomId);
    const agent = configuredAgent(body?.agentId);
    const pending = await addMembers(roomId, [agent]);
    if (pending) return pending;
    return { joined: true, agentId: agent.id };
  });

  // Membership and room metadata must not depend on any historical execution.
  app.get("/api/room", async (event) => {
    const roomId = await requireRoom(
      new URL(event.req.url).searchParams.get("roomId"),
    );
    const [name, membership, creation] = await Promise.all([
      roomName(roomId),
      human.getJoinedRoomMembers(roomId),
      human.getStateEvent(roomId, EventType.RoomCreate, ""),
    ]);
    const kind = creation["org.hutian.agents-chat.kind"];
    return {
      room: {
        id: roomId,
        name,
        ...(typeof creation[parentRoomField] === "string"
          ? { parentRoomId: creation[parentRoomField] }
          : {}),
        kind: kind === "direct" || kind === "channel" ? kind : "group",
      },
      members: Object.entries(membership.joined).map(([id, member]) => ({
        id,
        name:
          id === human.getSafeUserId()
            ? "你"
            : (byUserId.get(id)?.name ?? member.display_name ?? id),
        kind:
          id === human.getSafeUserId()
            ? "human"
            : byUserId.has(id)
              ? "agent"
              : "other",
      })),
      agents: agents.map((agent) => ({
        ...publicAgent(agent),
        joined: agent.client.getSafeUserId() in membership.joined,
      })),
    };
  });

  app.get("/api/state", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const roomId = await requireRoom(query.get("roomId"));
    const cursor = query.get("cursor");
    if (cursor && cursor.length > 4000) reject(400, "历史位置无效。");
    const thread = query.get("thread");
    if (thread !== null && (!thread.startsWith("$") || thread.length > 500))
      reject(400, "讨论位置无效。");
    const at = query.get("at");
    if (at !== null && (!at.startsWith("$") || at.length > 500))
      reject(400, "消息位置无效。");
    async function readAnchor(id: string) {
      const event = await human.fetchRoomEvent(roomId, id);
      if (
        event.event_id !== id ||
        event.type !== EventType.RoomMessage ||
        event.content?.msgtype !== MsgType.Text ||
        typeof event.content?.body !== "string" ||
        typeof event.sender !== "string" ||
        typeof event.origin_server_ts !== "number" ||
        (thread && id !== thread && threadOf(event) !== thread)
      )
        reject(404, "原消息不存在，或已撤回。");
      return {
        events: [
          {
            ...event,
            event_id: id,
            content: event.content,
            sender: event.sender,
            origin_server_ts: event.origin_server_ts,
            unsigned: event.unsigned ?? {},
          },
        ],
        nextCursor: null,
      };
    }
    const [page, name, membership] = await Promise.all([
      at
        ? readAnchor(at)
        : thread
          ? readThread(human, roomId, thread, 100, cursor ?? undefined)
          : readHistory(human, {
              roomId,
              limit: 100,
              ...(cursor ? { from: cursor } : {}),
            }),
      roomName(roomId),
      human.getJoinedRoomMembers(roomId),
    ]);
    const [operations, queue, recorded] = await Promise.all([
      activeHostRequests(),
      queueEntries(),
      readdir(resolve(root, ".local/agent-host")),
    ]);
    const members = Object.entries(membership.joined).map(([id, member]) => ({
      id,
      name:
        id === human.getSafeUserId()
          ? "你"
          : (byUserId.get(id)?.name ?? member.display_name ?? id),
      kind:
        id === human.getSafeUserId()
          ? "human"
          : byUserId.has(id)
            ? "agent"
            : "other",
    }));
    const roomAgents = agents.map((agent) => ({
      ...publicAgent(agent),
      joined: agent.client.getSafeUserId() in membership.joined,
    }));
    const messages = page.events
      .filter(
        (event) =>
          event.content?.msgtype === MsgType.Text &&
          typeof event.content.body === "string",
      )
      .reverse()
      .map((event) => ({
        id: event.event_id,
        text: event.content.body,
        timestamp: event.origin_server_ts,
        sender:
          event.sender === human.getSafeUserId()
            ? "human"
            : byUserId.has(event.sender)
              ? "agent"
              : "other",
        name:
          event.sender === human.getSafeUserId()
            ? "你"
            : (byUserId.get(event.sender)?.name ?? event.sender),
        agentId: byUserId.get(event.sender)?.id ?? null,
        threadRootId: threadOf(event),
        replyCount: event.unsigned?.["m.relations"]?.["m.thread"]?.count,
        replyTo:
          event.content["m.relates_to"]?.["m.in_reply_to"]?.event_id ?? null,
        attachments: Array.isArray(
          event.content["org.hutian.agents-chat.attachments"],
        )
          ? event.content["org.hutian.agents-chat.attachments"]
          : [],
        mentionedUserIds: Array.isArray(event.content["m.mentions"]?.user_ids)
          ? event.content["m.mentions"].user_ids
          : [],
      }));
    const allRoomQueue = queue.filter((op) => op.roomId === roomId);
    const activeRows = allRoomQueue.filter((op) =>
      ["queued", "paused", "dispatching", "inserting"].includes(op.state),
    );
    const legacyRoots = new Map<string, string | null>();
    const oldRows = [
      ...operations.filter((op) => op.roomId === roomId),
      ...activeRows,
    ].filter((op) => op.threadRootId === undefined);
    await Promise.all(
      [...new Set(oldRows.map((op) => op.eventId))].map(async (id) => {
        const root = await readExecutionThread(human, roomId, id);
        if (root !== undefined) legacyRoots.set(id, root);
      }),
    );
    const rootOf = (op: { threadRootId?: string | null; eventId: string }) =>
      op.threadRootId === undefined
        ? (legacyRoots.get(op.eventId) ?? null)
        : op.threadRootId;
    const inView = (op: {
      roomId: string;
      threadRootId?: string | null;
      eventId: string;
    }) =>
      op.roomId === roomId &&
      (!thread ||
        rootOf(op) === thread ||
        (op.threadRootId === undefined &&
          messages.some(
            (m) =>
              m.id === op.eventId &&
              (m.id === thread || m.threadRootId === thread),
          )));
    const roomQueue = allRoomQueue.filter(inView);
    const checking = new Set<string>();
    for (const q of roomQueue.filter(
      (q) => q.state === "dispatching" && q.waitReason,
    )) {
      const owner = agents.find((a) => a.id === q.agentId);
      if (owner) {
        const activity = await readHostActivity(
          owner.client,
          roomId,
          q.eventId,
        );
        if (checkingAdmission(q, activity?.state)) checking.add(q.id);
      }
    }
    const sources = new Set(
      messages.flatMap((message) =>
        message.sender === "human"
          ? [message.id]
          : message.agentId && message.replyTo
            ? [message.replyTo]
            : [],
      ),
    );
    const roomOperations = operations.filter(inView);
    const pendingRows = roomQueue.filter((q) =>
      ["paused", "queued", "dispatching", "inserting"].includes(q.state),
    );
    const moveBefore = new Map<string, string>();
    for (const row of pendingRows) {
      if (row.state !== "queued" || moveBefore.has(row.id)) continue;
      const [head, ...rest] = movableQueue(pendingRows, row);
      if (head) for (const next of rest) moveBefore.set(next.id, head.id);
    }
    const operationKey = (op: { agentId: string; eventId: string }) =>
      JSON.stringify([op.agentId, op.eventId]);
    const requests = new Map<
      string,
      { agent: AgentProfile; eventId: string }
    >();
    // A historical request may belong to a former member. Check the actual
    // receipt directories once instead of probing two files for every possible
    // message / agent pair. Live and cancelled operations may have no job yet.
    const scopes = new Set(recorded);
    for (const eventId of sources) {
      for (const agent of agents) {
        if (!scopes.has(jobLocation(agent.client, roomId, eventId).scope))
          continue;
        requests.set(operationKey({ agentId: agent.id, eventId }), {
          agent,
          eventId,
        });
      }
    }
    // A long-running request still owns its controls after its source scrolls off the history page.
    const settledRows = roomQueue.filter(
      (op) =>
        (op.state === "cancelled" || op.state === "inserted") &&
        sources.has(op.eventId),
    );
    for (const op of [...roomOperations, ...pendingRows, ...settledRows]) {
      const agent = agents.find((candidate) => candidate.id === op.agentId);
      if (agent) requests.set(operationKey(op), { agent, eventId: op.eventId });
    }
    const answers = new Set(
      messages
        .filter((m) => m.sender === "agent" && m.text.trim())
        .map((m) => m.id),
    );
    const timeline = query.get("view") === "timeline";
    const jobs = await Promise.all(
      [...requests.values()].map(async ({ agent, eventId }) => {
        const job = await inspectHostRequest(agent.client, roomId, eventId);
        const outcome = await hostOutcome(agent.client, roomId, eventId);
        const running = operations.some(
          (op) =>
            op.agentId === agent.id &&
            op.roomId === roomId &&
            op.eventId === eventId,
        );
        const item = roomQueue.findLast(
          (q) => q.agentId === agent.id && q.eventId === eventId,
        );
        const pending =
          item &&
          !finishedStates.has(job?.state ?? "") &&
          (["queued", "paused", "inserting"].includes(item.state) ||
            checking.has(item.id));
        const removed =
          item?.state === "cancelled" && !finishedStates.has(job?.state ?? "");
        const inserted = item?.state === "inserted" && !job;
        if (!job && !running && !outcome && !removed && !inserted) return null;
        const activity =
          pending || removed
            ? null
            : await readHostActivity(agent.client, roomId, eventId);
        return {
          agentId: agent.id,
          eventId,
          insertedInto: inserted ? item.insertion?.targetEventId : undefined,
          queuePosition: item?.position,
          runId: job?.runId ?? null,
          instructionsVersion: job?.instructionsVersion ?? null,
          instructionsLabel: job?.instructionsLabel ?? null,
          instructionsSource: job?.instructionsSource ?? null,
          runtimeLabel: job?.runtimeLabel ?? null,
          nodeId: job?.nodeId ?? null,
          provider: job?.provider ?? null,
          model: job?.model ?? null,
          config: job?.config ?? null,
          state: inserted
            ? "inserted"
            : observedState(job, outcome, removed, Boolean(pending), running),
          replyEventId: job?.replyEventId ?? null,
          hasReceipt: job?.hasReceipt ?? false,
          notSubmitted: job?.notSubmitted ?? false,
          error:
            job && ["replied", "skipped", "completed"].includes(job.state)
              ? null
              : (job?.error ??
                outcome?.error ??
                outcome?.result?.reason ??
                null),
          checkedAt: outcome?.checkedAt ?? 0,
          activity:
            timeline &&
            activity &&
            job?.replyEventId &&
            answers.has(job.replyEventId)
              ? collapsedActivity(activity)
              : activity,
        };
      }),
    );
    const finished = new Set(
      jobs.flatMap((job) =>
        job && finishedStates.has(job.state) ? [operationKey(job)] : [],
      ),
    );
    const activeOperations = roomOperations.filter(
      (op) =>
        !finished.has(operationKey(op)) &&
        !roomQueue.some(
          (q) =>
            checking.has(q.id) &&
            q.eventId === op.eventId &&
            q.agentId === op.agentId,
        ),
    );
    const active = activeOperations[0];
    const legacy = !thread && !active && (await legacyHostRequest());
    const displayedActive =
      active || (legacy && legacy.roomId !== roomId ? legacy : null);
    const activeView = (op: NonNullable<typeof displayedActive>) => ({
      agentId: op.agentId,
      roomId: op.roomId,
      eventId: op.eventId,
      threadRootId: rootOf(op),
    });
    return {
      room: { id: roomId, name },
      members,
      agents: roomAgents,
      messages,
      jobs: jobs.filter((job) => job !== null),
      nextCursor: page.events.length ? page.nextCursor : null,
      queue: pendingRows
        .filter(
          (q) =>
            (q.state !== "dispatching" || checking.has(q.id)) &&
            !finished.has(operationKey(q)),
        )
        .map((q) => ({
          id: q.id,
          eventId: q.eventId,
          threadRootId: rootOf(q),
          agentId: q.agentId,
          state:
            checking.has(q.id) || q.state === "inserting" ? "queued" : q.state,
          insertion: q.insertion?.status,
          moveBeforeId: moveBefore.get(q.id),
          insertable:
            q.state === "queued" &&
            !q.waitReason &&
            !q.resumeOnly &&
            q.context?.interactive === true &&
            !q.context.deliveryKeyHash &&
            page.events.some(
              (e) =>
                e.event_id === q.eventId &&
                e.sender === human.getSafeUserId() &&
                insertionText(e.content, q.userId),
            ),
          checking: checking.has(q.id),
          capacity: q.capacity,
          createdAt: q.createdAt,
          pauseAt: q.pauseAt,
          waitReason: q.waitReason,
        })),
      active: displayedActive ? activeView(displayedActive) : null,
      actives: activeOperations.map(activeView),
    };
  });

  app.post("/api/member-history", async (event) => {
    const body = await readBody<
      Parameters<typeof readContextPage>[3] & {
        link?: string;
        roomName?: string;
      }
    >(event);
    if (!body) reject(400, "请选择本轮消息。");
    const { roomId, eventId, agent, source } = await messageId(body);
    let room = roomId,
      anchor = eventId;
    if (body.link || body.roomName) {
      if (body.link && body.roomName) reject(400, "请选择一个来源。");
      const samePrivateAudience = async (id: string) => {
        const [creation, members] = await Promise.all([
          human.getStateEvent(id, EventType.RoomCreate, ""),
          human.getJoinedRoomMembers(id),
        ]);
        return (
          creation["org.hutian.agents-chat.kind"] === "direct" &&
          Object.keys(members.joined).length === 2 &&
          human.getSafeUserId() in members.joined &&
          agent.client.getSafeUserId() in members.joined
        );
      };
      const privateOnly = "跨会话原话仅支持双方相同的已授权私聊。";
      if (!(await samePrivateAudience(roomId))) reject(403, privateOnly);
      if (body.link) {
        if (
          typeof body.link !== "string" ||
          !source.content?.body?.includes(body.link)
        )
          reject(403, "请在当前消息中指定原消息链接。");
        const match = /^hutian:\/\/chat\/([^/]+)\/([^/?#]+)$/.exec(body.link);
        if (!match) reject(400, "消息链接无效。");
        room = await requireRoom(decodeURIComponent(match[1]!));
        anchor = decodeURIComponent(match[2]!);
        if (room === roomId || !anchor.startsWith("$"))
          reject(400, "请使用当前会话内的查找。");
      } else {
        const name = body.roomName;
        if (
          typeof name !== "string" ||
          !name.trim() ||
          name.length > 80 ||
          ![`「${name}」`, `“${name}”`, `"${name}"`].some((t) =>
            source.content?.body?.includes(t),
          )
        )
          reject(403, "请在提问中用引号明确指出旧私聊名称。");
        const [viewerRooms, memberRooms] = await Promise.all([
          human.getJoinedRooms(),
          agent.client.getJoinedRooms(),
        ]);
        const joined = new Set(memberRooms.joined_rooms);
        const matches = await Promise.all(
          viewerRooms.joined_rooms
            .filter((id) => id !== roomId && joined.has(id))
            .map(async (id) =>
              (await roomName(id)) === name && (await samePrivateAudience(id))
                ? id
                : null,
            ),
        );
        const found = matches.filter((id): id is string => id !== null);
        if (found.length !== 1)
          reject(400, "没有唯一可确认的来源，请引用原消息链接。");
        room = await requireRoom(found[0]);
      }
      await requireAgent(room, agent.id);
      if (!(await samePrivateAudience(room))) reject(403, privateOnly);
      if (body.roomName) {
        let from: string | undefined;
        const seen = new Set<string>();
        for (;;) {
          const page = await readHistory(agent.client, {
            roomId: room,
            limit: 100,
            ...(from ? { from } : {}),
          });
          const latest = page.events.find(
            (m) =>
              m.content?.msgtype === MsgType.Text &&
              !!source.origin_server_ts &&
              m.origin_server_ts < source.origin_server_ts &&
              !threadOf(m),
          );
          if (latest) {
            const result = await readContextPage(
              agent.client,
              room,
              latest.event_id,
              body,
              {
                requestRoom: roomId,
                requestEvent: eventId,
                before: source.origin_server_ts!,
              },
            );
            return {
              ...result,
              messages: result.messages.filter(
                (m) => m.time < source.origin_server_ts!,
              ),
            };
          }
          if (!page.nextCursor || seen.has(page.nextCursor))
            return { messages: [], nextCursor: null };
          from = page.nextCursor;
          seen.add(from);
        }
      }
      const linked = await human.fetchRoomEvent(room, anchor);
      if (
        !linked.origin_server_ts ||
        !source.origin_server_ts ||
        linked.origin_server_ts > source.origin_server_ts
      )
        reject(403, "原消息不在本次可读取的时间内。");
      // An explicit link grants access only to this source in the other room.
      const m = await agent.client.fetchRoomEvent(room, anchor);
      if (
        m.event_id !== anchor ||
        m.type !== EventType.RoomMessage ||
        m.content?.msgtype !== MsgType.Text ||
        typeof m.content.body !== "string"
      )
        reject(404, "来源不可用。");
      const start =
        typeof body.offset === "number" &&
        Number.isSafeInteger(body.offset) &&
        body.offset >= 0
          ? body.offset
          : 0;
      return {
        messages: [
          {
            id: anchor,
            author: m.sender,
            time: m.origin_server_ts,
            text: m.content.body.slice(start, start + 5000),
            offset: start,
            length: m.content.body.length,
            truncated: start + 5000 < m.content.body.length,
          },
        ],
        nextCursor: null,
      };
    }
    return readContextPage(agent.client, room, anchor, body);
  });

  app.get("/api/context-history", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const roomId = await requireRoom(query.get("roomId"));
    const eventId = query.get("eventId");
    if (!eventId?.startsWith("$") || eventId.length > 500)
      reject(400, "请选择原消息。");
    const source = await human.fetchRoomEvent(roomId, eventId);
    if (
      source.event_id !== eventId ||
      source.type !== EventType.RoomMessage ||
      source.content?.msgtype !== MsgType.Text ||
      source.sender !== human.getSafeUserId()
    )
      reject(404, "原消息不可读取。");
    const thread = await executionThread(human, roomId, source);
    const history = await readHistoryThrough(human, roomId, eventId, thread);
    return { messageIds: history.map((message) => message.event_id) };
  });

  app.get("/api/message", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const roomId = await requireRoom(query.get("roomId"));
    const eventId = query.get("eventId");
    if (!eventId || !eventId.startsWith("$") || eventId.length > 500)
      reject(400, "请选择原消息。");
    const message = await human.fetchRoomEvent(roomId, eventId);
    if (
      message.event_id !== eventId ||
      message.type !== EventType.RoomMessage ||
      message.content?.msgtype !== MsgType.Text ||
      typeof message.content.body !== "string"
    )
      reject(404, "原消息不可读取。");
    return {
      id: message.event_id,
      threadRootId: threadOf(message) ?? null,
      text: message.content.body,
      sender: message.sender,
      isOwn: message.sender === human.getSafeUserId(),
      agentId: byUserId.get(message.sender ?? "")?.id ?? null,
      timestamp: message.origin_server_ts,
      replyTo:
        message.content["m.relates_to"]?.["m.in_reply_to"]?.event_id ?? null,
    };
  });

  app.post("/api/messages", async (event) => {
    const body = await readBody<{
      roomId?: unknown;
      text?: unknown;
      transactionId?: unknown;
      replyTo?: unknown;
      threadRootId?: unknown;
      uploadIds?: unknown;
      mentionedAgentIds?: unknown;
    }>(event);
    if (
      !body ||
      typeof body.text !== "string" ||
      !body.text.trim() ||
      body.text.length > 16_000 ||
      typeof body.transactionId !== "string" ||
      !/^[\w-]{1,100}$/u.test(body.transactionId)
    ) {
      reject(400, "请输入 1 到 16000 个字符的消息。");
    }
    const roomId = await requireRoom(body.roomId);
    if (
      body.mentionedAgentIds !== undefined &&
      (!Array.isArray(body.mentionedAgentIds) ||
        body.mentionedAgentIds.length > 20 ||
        body.mentionedAgentIds.some((id) => typeof id !== "string"))
    )
      reject(400, "点名成员无效。");
    const mentioned = ((body.mentionedAgentIds ?? []) as string[]).map(
      configuredAgent,
    );
    if (mentioned.length) {
      const membership = await human.getJoinedRoomMembers(roomId);
      if (
        mentioned.some((a) => !(a.client.getSafeUserId() in membership.joined))
      )
        reject(400, "点名成员已不在当前会话中。");
    }
    if (
      body.replyTo !== undefined &&
      (typeof body.replyTo !== "string" ||
        !body.replyTo.startsWith("$") ||
        body.replyTo.length > 500)
    ) {
      reject(400, "请选择有效的引用消息。");
    }
    if (
      body.threadRootId !== undefined &&
      (typeof body.threadRootId !== "string" ||
        !body.threadRootId.startsWith("$") ||
        body.threadRootId.length > 500)
    )
      reject(400, "讨论位置无效。");
    if (typeof body.replyTo === "string") {
      const target = await human
        .fetchRoomEvent(roomId, body.replyTo)
        .catch((error) => {
          if (
            error instanceof MatrixError &&
            ["M_FORBIDDEN", "M_NOT_FOUND"].includes(error.errcode ?? "")
          )
            reject(404, "当前房间没有这条引用消息。");
          throw error;
        });
      if (
        target.type !== EventType.RoomMessage ||
        target.content?.msgtype !== MsgType.Text ||
        typeof target.content.body !== "string" ||
        !target.content.body.trim() ||
        target.content.body.length > 16_000
      ) {
        reject(400, "只能引用可读取的文本消息。");
      }
    }
    if (
      body.uploadIds !== undefined &&
      (!Array.isArray(body.uploadIds) ||
        body.uploadIds.length > 5 ||
        body.uploadIds.some((id) => typeof id !== "string"))
    )
      reject(400, "每条消息最多附加五份文件。");
    const attachments = await Promise.all(
      ((body.uploadIds ?? []) as string[]).map((id) =>
        uploadedChatFile(human, id),
      ),
    );
    const sent = await sendMessage(human, {
      roomId,
      text: body.text,
      transactionId: body.transactionId,
      attachments,
      mentionedUserIds: mentioned.map((a) => a.client.getSafeUserId()),
      ...(typeof body.threadRootId === "string"
        ? { threadRootId: body.threadRootId }
        : {}),
      ...(body.replyTo === undefined ? {} : { replyTo: body.replyTo }),
    });
    return { eventId: sent.event_id };
  });

  app.post("/api/agent", async (event) => {
    const body = await readBody<{ context?: unknown }>(event);
    const { roomId, eventId, agent, source } = await messageId(body);
    let context: HostContext | undefined;
    if (body && body.context !== undefined) {
      if (
        !body.context ||
        typeof body.context !== "object" ||
        Array.isArray(body.context) ||
        Object.keys(body.context).some(
          (key) =>
            ![
              "toolBridgeUrl",
              "toolBridgeToken",
              "material",
              "sessionScopeVersion",
              "chatHistoryMode",
              "nodeId",
              "provider",
              "model",
              "config",
              "connectionId",
              "instructions",
              "sessionInstructions",
              "turnInstructions",
              "instructionsVersion",
              "instructionsLabel",
              "instructionsSource",
              "runtimeLabel",
              "timeoutMs",
              "executionMode",
              "silentNoUpdate",
              "deliveryKeyHash",
              "originalDelivery",
              "interactive",
            ].includes(key),
        )
      )
        reject(400, "执行上下文格式有误。");
      context = body.context as HostContext;
      if (
        context.originalDelivery !== undefined &&
        (context.originalDelivery !== true || !context.deliveryKeyHash)
      )
        reject(400, "原回复交付设置无效。");
      if (
        context.config !== undefined &&
        (!context.config ||
          typeof context.config !== "object" ||
          Array.isArray(context.config) ||
          Object.entries(context.config).some(
            ([key, value]) =>
              !["effort", "serviceTier", "mode", "nativeMemory"].includes(
                key,
              ) ||
              (key === "nativeMemory" && value !== "disabled") ||
              typeof value !== "string" ||
              !value.trim() ||
              value.length > 80,
          ))
      )
        reject(400, "执行配置无效。");
      if (
        context.silentNoUpdate !== undefined &&
        typeof context.silentNoUpdate !== "boolean"
      )
        reject(400, "静默交付设置无效。");
      if (
        context.interactive !== undefined &&
        typeof context.interactive !== "boolean"
      )
        reject(400, "交互设置无效。");
      if (
        context.executionMode !== undefined &&
        !["text", "task"].includes(context.executionMode)
      )
        reject(400, "请选择有效执行方式。");
      if (
        context.timeoutMs !== undefined &&
        (!Number.isSafeInteger(context.timeoutMs) ||
          context.timeoutMs < 180000 ||
          context.timeoutMs > 3600000)
      )
        reject(400, "执行等待时间超出允许范围。");
      for (const [key, value] of Object.entries(context).filter(
        ([key]) =>
          ![
            "timeoutMs",
            "silentNoUpdate",
            "interactive",
            "config",
            "originalDelivery",
          ].includes(key),
      ))
        if (
          typeof value !== "string" ||
          !value.trim() ||
          value.length >
            (key === "material"
              ? 48000
              : key === "instructions" ||
                  key === "sessionInstructions" ||
                  key === "turnInstructions"
                ? 22000
                : 200)
        )
          reject(400, "执行上下文超出允许范围。");
      if (
        (context.instructions?.length ?? 0) +
          (context.sessionInstructions?.length ?? 0) +
          (context.turnInstructions?.length ?? 0) >
        22000
      )
        reject(400, "执行上下文超出允许范围。");
      if (
        context.toolBridgeUrl &&
        !/^http:\/\/127\.0\.0\.1:\d{2,5}\/api\/[a-z-]+$/.test(
          context.toolBridgeUrl,
        )
      )
        reject(400, "工具回调必须使用本机应用入口。");
      if (
        context.toolBridgeToken &&
        !/^[a-f0-9]{64}$/.test(context.toolBridgeToken)
      )
        reject(400, "工具授权无效。");
      if (
        context.chatHistoryMode !== undefined &&
        (!["direct", "shared"].includes(context.chatHistoryMode) ||
          !context.toolBridgeToken ||
          !context.sessionScopeVersion)
      )
        reject(400, "会话历史配置无效。");
      if (
        context.sessionScopeVersion !== undefined &&
        !/^[0-9a-f]{64}$/u.test(context.sessionScopeVersion)
      )
        reject(400, "会话资源范围版本无效。");
      if (context.nodeId && !/^[\da-f-]{36}$/u.test(context.nodeId))
        reject(400, "请选择有效设备。");
      if (
        context.connectionId &&
        !/^[a-z][a-z0-9-]{0,49}$/u.test(context.connectionId)
      )
        reject(400, "请选择有效执行连接。");
    }
    return launch(
      agent,
      roomId,
      eventId,
      false,
      await executionThread(human, roomId, source),
      context,
    );
  });
  app.post("/api/agent/deliver", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    const { roomId, eventId, agent } = await messageId(body);
    if (
      !body ||
      typeof body.token !== "string" ||
      !/^[a-f0-9]{64}$/.test(body.token) ||
      (body.original === true
        ? body.text !== undefined
        : typeof body.text !== "string" ||
          !body.text.trim() ||
          Buffer.byteLength(body.text) > 48000) ||
      typeof body.runId !== "string"
    )
      reject(400, "交付请求格式有误。");
    return deliverPreparedReply(
      agent.client,
      roomId,
      eventId,
      body.runId,
      body.token,
      body.original === true ? null : (body.text as string),
    );
  });

  app.post("/api/agent/resume", async (event) => {
    const { roomId, eventId, agent, source } = await messageId(
      await readBody(event),
    );
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    if (!job) reject(409, "没有原任务记录，未发起新运行。");
    if (job.notSubmitted) reject(409, job.error ?? "本条请求未提交执行。");
    if (!job.hasReceipt)
      reject(409, "原请求尚无 Dock 回执，无法确认执行状态；未重新派发。");
    return launch(
      agent,
      roomId,
      eventId,
      true,
      job.threadRootId ?? threadOf(source) ?? null,
    );
  });
  app.post("/api/agent/activity-history", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    const { roomId, eventId, agent } = await messageId(body);
    if (!body) reject(400, "缺少运行标识。");
    const before = body.before;
    if (
      typeof before !== "number" ||
      !Number.isSafeInteger(before) ||
      before < 1
    )
      reject(400, "过程游标无效。");
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    if (!job || job.runId !== body.runId) reject(404, "原运行不可读取。");
    const activity = await readHostActivity(agent.client, roomId, eventId);
    if (!activity || activity.runId !== job.runId)
      reject(404, "原运行不可读取。");
    const { directory } = jobLocation(agent.client, roomId, eventId);
    const { runId, nodeId, provider } = job;
    return {
      page: await readActivityPage(
        directory,
        { runId, nodeId, provider },
        activity,
        before,
      ),
    };
  });

  // Observe only the original run's activity; no Matrix history polling per delta.
  app.get("/api/agent/activity-changes", async (event) => {
    const query = Object.fromEntries(new URL(event.req.url).searchParams);
    const { roomId, eventId, agent } = await messageId(query);
    if (query.view === "rejected-tools") {
      const activity = await readHostActivity(agent.client, roomId, eventId);
      if (activity && activity.runId !== query.runId)
        reject(404, "原运行不可读取。");
      return {
        rejectedTools: activity
          ? rejectedPermissionTools(activity.interactions ?? [])
          : null,
      };
    }
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    if (!job || job.runId !== query.runId) reject(404, "原运行不可读取。");
    const { directory } = jobLocation(agent.client, roomId, eventId);
    const revision = async () => {
      try {
        const file = await stat(resolve(directory, "activity.json"));
        const replay = await stat(
          resolve(directory, "activity-synced.json"),
        ).catch(() => null);
        return `${file.mtimeMs}:${file.size}:${replay?.mtimeMs ?? 0}`;
      } catch {
        return "";
      }
    };
    let cursor = await revision();
    if (cursor === query.cursor)
      await new Promise<void>((done) => {
        let watcher: ReturnType<typeof watch> | undefined;
        const finish = () => {
          clearTimeout(timer);
          watcher?.close();
          event.req.signal.removeEventListener("abort", finish);
          done();
        };
        const timer = setTimeout(finish, 15000);
        event.req.signal.addEventListener("abort", finish, { once: true });
        try {
          watcher = watch(directory, (_kind, filename) => {
            if (
              filename === "activity.json" ||
              filename === "activity-synced.json"
            )
              finish();
          });
          watcher.on("error", finish);
        } catch {
          finish();
        }
        void revision().then((value) => {
          if (value !== cursor) finish();
        });
        if (event.req.signal.aborted) finish();
      });
    cursor = await revision();
    return {
      cursor,
      agentId: agent.id,
      eventId,
      runId: job.runId,
      activity: await readHostActivity(agent.client, roomId, eventId),
    };
  });

  app.post("/api/agent/control", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    if (!body) reject(400, "缺少执行操作。");
    const { roomId, eventId, agent } = await messageId(body);
    if (
      typeof body.operationId !== "string" ||
      !/^[\da-f-]{36}$/i.test(body.operationId) ||
      typeof body.runId !== "string" ||
      !/^[\da-f-]{36}$/i.test(body.runId) ||
      !["steer", "stop", "respond"].includes(String(body.kind))
    )
      reject(400, "执行操作格式无效。");
    if (
      body.kind === "steer" &&
      (typeof body.text !== "string" ||
        !body.text.trim() ||
        body.text.length > 16000)
    )
      reject(400, "请输入补充要求。");
    if (
      body.kind === "respond" &&
      (typeof body.requestId !== "string" || body.requestId.length > 500)
    )
      reject(400, "请选择当前请求。");
    try {
      return await sendHostControl(
        agent.client,
        roomId,
        eventId,
        {
          id: body.operationId,
          runId: body.runId,
          kind: body.kind as "steer" | "stop" | "respond",
          ...(typeof body.text === "string" ? { text: body.text } : {}),
          ...(typeof body.requestId === "string"
            ? { requestId: body.requestId }
            : {}),
          ...(body.response === undefined ? {} : { response: body.response }),
        },
        body.kind === "steer"
          ? async () => {
              const job = await inspectHostRequest(
                agent.client,
                roomId,
                eventId,
              );
              await sendMessage(human, {
                roomId,
                ...(job?.threadRootId
                  ? { threadRootId: job.threadRootId }
                  : {}),
                text: body.text as string,
                transactionId: `steer-${body.operationId}`,
                replyTo: eventId,
              });
            }
          : undefined,
      );
    } catch (error) {
      reject(
        409,
        error instanceof HostRequestError
          ? error.message
          : "操作尚未确认，请核对原运行。",
      );
    }
  });
  app.post("/api/agent/queue", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    if (
      !body ||
      typeof body.id !== "string" ||
      !/^[\da-f-]{36}$/i.test(body.id) ||
      (body.action !== "cancel" &&
        body.action !== "start" &&
        body.action !== "moveToFront" &&
        body.action !== "insert")
    )
      reject(400, "排队操作无效。");
    if (body.action === "moveToFront") {
      const { roomId, eventId, agent, source } = await messageId(body);
      if (
        typeof body.headId !== "string" ||
        !/^[\da-f-]{36}$/i.test(body.headId)
      )
        reject(400, "队首消息无效。");
      try {
        await moveQueuedRequest(agent, {
          roomId,
          eventId,
          id: body.id,
          headId: body.headId,
          threadRootId: await executionThread(human, roomId, source),
        });
      } catch (error) {
        if (error instanceof HostRequestError) reject(409, error.message);
        throw error;
      }
      pump();
      return { accepted: true };
    }
    if (body.action === "insert") {
      const { roomId, eventId, agent, source } = await messageId(body);
      const text = insertionText(source.content!, agent.client.getSafeUserId());
      if (
        typeof body.targetEventId !== "string" ||
        !body.targetEventId.startsWith("$") ||
        body.targetEventId.length > 500 ||
        typeof body.runId !== "string" ||
        !/^[\da-f-]{36}$/i.test(body.runId) ||
        !text
      )
        reject(422, "只能插入发给单个成员的纯文字消息。");
      try {
        await insertQueuedRequest(agent, {
          id: body.id,
          roomId,
          eventId,
          threadRootId: await executionThread(human, roomId, source),
          targetEventId: body.targetEventId,
          runId: body.runId,
          text,
        });
        // Check shortly after the worker's 200 ms control poll. The normal
        // queue pump also reconciles slow responses and host restarts.
        setTimeout(pump, 400).unref();
      } catch (error) {
        if (error instanceof HostRequestError) reject(409, error.message);
        throw error;
      }
      return { accepted: true };
    }
    const roomId = await requireRoom(body.roomId);
    await changeQueuedRequest(body.id, roomId, body.action);
    if (body.action === "start") pump();
    return { accepted: true };
  });
  app.post("/api/uploads", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    await requireRoom(body?.roomId);
    if (
      !body ||
      typeof body.name !== "string" ||
      typeof body.mime !== "string" ||
      typeof body.contentBase64 !== "string"
    )
      reject(400, "文件格式有误。");
    try {
      return await uploadChatFile(human, {
        name: body.name,
        mime: body.mime,
        contentBase64: body.contentBase64,
      });
    } catch {
      reject(400, "上传未完成，请检查文件名称和大小。");
    }
  });
  app.get("/api/input", async (event) => {
    const q = new URL(event.req.url).searchParams;
    const roomId = await requireRoom(q.get("roomId"));
    const source = await human.fetchRoomEvent(roomId, q.get("eventId") ?? "");
    const files = source.content?.["org.hutian.agents-chat.attachments"];
    const file = Array.isArray(files)
      ? files.find((f: ChatFile) => f.id === q.get("id"))
      : null;
    if (!file) reject(404, "当前消息没有这份附件。");
    try {
      return {
        ...file,
        contentBase64: (await downloadChatFile(human, file)).toString("base64"),
      };
    } catch {
      reject(404, "原附件当前不可读取。");
    }
  });
  app.get("/api/agent/outputs", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const { roomId, eventId, agent } = await messageId({
      roomId: query.get("roomId"),
      eventId: query.get("eventId"),
      agentId: query.get("agentId"),
    });
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    if (!job || job.runId !== query.get("runId"))
      reject(404, "没有这份原运行交付。");
    const activity = await readHostActivity(agent.client, roomId, eventId);
    return {
      state: activity?.outputsState ?? "unconfirmed",
      outputs: activity?.outputs ?? [],
    };
  });
  app.get("/api/agent/output", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const { roomId, eventId, agent } = await messageId({
      roomId: query.get("roomId"),
      eventId: query.get("eventId"),
      agentId: query.get("agentId"),
    });
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    if (!job || job.runId !== query.get("runId"))
      reject(404, "没有这份原运行交付。");
    try {
      const outputs = JSON.parse(
        await readFile(
          resolve(
            jobLocation(agent.client, roomId, eventId).directory,
            "outputs.json",
          ),
          "utf8",
        ),
      ) as Array<Record<string, unknown>>;
      const output = outputs.find(
        (o) => o.reference === query.get("reference"),
      );
      if (
        !output ||
        typeof output.contentBase64 !== "string" ||
        output.contentBase64.length > 24 * 1024 * 1024
      )
        reject(404, "文件未回流或超过大小限制。");
      return output;
    } catch {
      reject(404, "这份成果当前不可读取。");
    }
  });
  app.post("/api/agent/outputs/retrieve", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    const { roomId, eventId, agent } = await messageId(body);
    if (typeof body?.runId !== "string" || !/^[\da-f-]{36}$/i.test(body.runId))
      reject(400, "请选择原运行。");
    try {
      return await retrieveHostOutputs(
        agent.client,
        roomId,
        eventId,
        body.runId,
      );
    } catch (error) {
      reject(
        409,
        error instanceof HostRequestError
          ? error.message
          : "原成果尚未取回，请稍后核对；未重跑任务。",
      );
    }
  });
  app.get("/api/agent/status", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const { roomId, eventId, agent, source } = await messageId({
      roomId: query.get("roomId"),
      eventId: query.get("eventId"),
      agentId: query.get("agentId"),
    });
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    const operations = (await activeHostRequests()).filter(
      (op) => op.agentId === agent.id && op.roomId === roomId,
    );
    const active = operations.find((op) => op.eventId === eventId);
    const threadRootId =
      operations.length && !active
        ? job
          ? (job.threadRootId ?? threadOf(source) ?? null)
          : await executionThread(human, roomId, source)
        : null;
    const outcome = await hostOutcome(agent.client, roomId, eventId);
    const own =
      active?.roomId === roomId &&
      active.eventId === eventId &&
      active.agentId === agent.id;
    const activity = own
      ? await readHostActivity(agent.client, roomId, eventId)
      : null;
    const item = (await queueEntries()).findLast(
      (q) =>
        q.roomId === roomId && q.eventId === eventId && q.agentId === agent.id,
    );
    const finished = finishedStates.has(job?.state ?? "");
    const checking = !finished && checkingAdmission(item, activity?.state);
    const queued =
      !finished &&
      (checking ||
        item?.state === "queued" ||
        item?.state === "paused" ||
        item?.state === "inserting");
    const pendingPermissions = (activity?.interactions ?? [])
      .filter((request: { status: string }) => request.status === "pending")
      .map((request: { id: string; title: string }) => ({
        id: request.id,
        title: request.title,
      }));
    return {
      job: job
        ? {
            ...job,
            error: ["replied", "skipped", "completed"].includes(job.state)
              ? null
              : (job.error ??
                outcome?.error ??
                outcome?.result?.reason ??
                null),
            state: observedState(
              job,
              outcome,
              item?.state === "cancelled",
              queued,
              own,
            ),
          }
        : null,
      active: own && !checking && !finished,
      checkingAdmission: own && checking,
      busy:
        Boolean(active) ||
        operations.some(
          (op) =>
            op.threadRootId === undefined || op.threadRootId === threadRootId,
        ),
      checkedAt: outcome?.checkedAt ?? null,
      error: outcome?.error ?? null,
      pendingPermissions,
      queueState: finished ? null : checking ? "queued" : (item?.state ?? null),
      waitReason: queued ? item?.waitReason : undefined,
      queued,
    };
  });
  let pumping = false;
  function pump() {
    if (pumping) return;
    pumping = true;
    void pumpHostQueue()
      .catch(() => {})
      .finally(() => {
        pumping = false;
      });
  }
  setInterval(pump, 3000).unref();
  app.all("/api/**", () => reject(404, "接口不存在。"));
  const assets = staticMiddleware({ dir: directory, dotfiles: false });
  app.all("/**", (event) =>
    assets(event.req, () => new Response("Not found", { status: 404 })),
  );

  const server = serve(app, {
    hostname: "127.0.0.1",
    port: configuration.WEB_PORT,
    silent: true,
    gracefulShutdown: false,
    maxRequestBodySize: 24 * 1024 * 1024,
    trustProxy: false,
  });
  await server.ready();
  console.log(`聊天室已就绪：${origin}`);
  let closing = false;
  for (const signal of ["SIGINT", "SIGTERM"] as const)
    process.once(signal, () => {
      if (closing) return;
      closing = true;
      changes.close();
      void server.close(true).then(() => process.exit(0));
    });
}

await main().catch(() => {
  console.error(
    "网页服务启动失败，请检查本地会话、宿主配置、Synapse 和端口设置。",
  );
  process.exitCode = 1;
});
