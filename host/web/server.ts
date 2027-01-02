import { driverFeature } from "@hutian-device/protocol/workspace-model";
import { matrixTraffic } from "../matrix-traffic.js";
import { readContextPage } from "../../src/context-history.js";
import { roomDirectory, type DirectoryRoom } from "./room-directory.js";
import { roomTopics, previewText, supportsTopics } from "./group-topics.js";
import { groupProfiles } from "./group-profile.js";
import { chatChanges } from "./chat-changes.js";
import { searchRoom } from "./room-search.js";
import {
  bindGroupSource,
  sharedGroupHistory,
  type GroupSource,
} from "./group-history.js";
import { hostRevision } from "../runtime-revision.js";
import { watch } from "node:fs";
import { AsyncLocalStorage } from "node:async_hooks";
import { parentPort } from "node:worker_threads";
import { createHash, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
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
import { localRoot as root } from "../../src/local-root.mjs";
import {
  readHistory,
  readHistoryThrough,
  threadOf,
  executionThread,
  readExecutionThread,
  sendMessage,
} from "../../src/message.js";
import {
  assertPlaintextRoom,
  ensureRoom,
  parentRoomField,
  externalWorkScopeField,
  inviteMember,
  joinRoom,
  setRoomArchived,
} from "../../src/room.js";
import {
  HostRequestError,
  hasModelLabel,
  inspectHostRequest,
  deliverMemberReport,
  validMemberReport,
  deliverPreparedReply,
  jobLocation,
  type HostContext,
} from "../execution-host.js";
import {
  activeHostRequests,
  legacyHostRequest,
  hostOutcome,
  launchHostRequest,
  queueEntries,
  prepareHostWorker,
  startHostStandby,
  pumpHostQueue,
  watchHostCapacity,
  changeQueuedRequest,
  insertQueuedRequest,
  movableQueue,
  moveQueuedRequest,
  reviseQueuedRequest,
  revisionOf,
} from "../host-worker.js";
import { collapsedActivity, readActivityPage } from "../activity-history.js";
import { readStoredOutput, type StoredOutput } from "../output-transfer.mjs";
import { retrieveHostOutputs } from "../host-outputs.js";
import { readRuntimeUsage, validUsageRequests } from "../runtime-usage.js";
import { readExecution, superviseExecution } from "../shared-execution.mjs";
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
  prepareChatFiles,
  uploadChatFile,
  uploadedChatFiles,
  readChatFile,
  type ChatFile,
} from "../chat-files.js";

const revision = hostRevision(
  resolve(import.meta.dirname, "../.."),
  import.meta.url.endsWith(".ts") ? "source" : "release",
);
async function main() {
  // An embedded host has a private, pre-provisioned identity directory.
  // It never listens for HTTP traffic or opens a second device controller.
  const embedded = process.env.HUTIAN_CHAT_TRANSPORT === "worker";
  if (
    embedded &&
    (!parentPort ||
      !process.env.HUTIAN_CHAT_HOME ||
      !process.env.HUTIAN_EXECUTION_SOCKET ||
      process.env.HUTIAN_CHAT_API_ONLY !== "1")
  )
    throw Error("missing_worker_binding");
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
  const apiOnly = process.env.HUTIAN_CHAT_API_ONLY === "1";
  const isolatedWork = apiOnly || process.env.HUTIAN_CHAT_ISOLATED_WORK === "1";
  if (!apiOnly) await access(resolve(directory, "index.html"));
  const human = await loadLocalClient();
  let agents = await loadAgentProfiles();
  const defaultRoomId = embedded ? undefined : await loadLocalRoom(human);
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
  function roomAccessError(error: unknown): never {
    if (
      error instanceof MatrixError &&
      ["M_FORBIDDEN", "M_NOT_FOUND"].includes(error.errcode ?? "")
    )
      reject(404, "房间不存在，或你尚未加入。");
    if (error instanceof Error && error.message === "CHAT_ENCRYPTED_ROOM")
      reject(409, "当前网页仅支持明文房间。");
    throw error;
  }

  function validRoomId(value: unknown) {
    if (
      typeof value !== "string" ||
      !value.startsWith("!") ||
      value.length > 500
    )
      reject(400, "请选择有效的房间。");
    return value;
  }

  // This selects a private work room, never authorizes its caller. Only
  // the application service supplies a selector on a managed host.
  const externalWorkScope = new AsyncLocalStorage<string>();
  function checkScope(value: unknown) {
    if (value !== externalWorkScope.getStore()) reject(404, "房间不可访问。");
  }
  async function requireScope(id: string) {
    const known = directoryIndex.observedRoom(id);
    if (known) return checkScope(known.externalWorkScope);
    const creation = await human
      .getStateEvent(id, EventType.RoomCreate, "")
      .catch(roomAccessError);
    checkScope(creation[externalWorkScopeField]);
  }
  async function requireJoinedRoom(input: unknown) {
    const value = validRoomId(input);
    await requireScope(value);
    const membership = await human
      .getStateEvent(value, EventType.RoomMember, human.getSafeUserId())
      .catch(roomAccessError);
    if (membership.membership !== "join")
      reject(404, "房间不存在，或你尚未加入。");
    return value;
  }

  async function requireRoom(value: unknown) {
    const id = await requireJoinedRoom(value);
    await assertPlaintextRoom(human, id).catch(roomAccessError);
    return id;
  }

  // Read paths share a live Matrix authorization boundary. The index is
  // populated only from joined, plaintext rooms. Every call waits for a
  // successful sync started after it arrived, never just a time-based hit.
  async function syncedRoom(
    value: unknown,
    source:
      | "room"
      | "timeline"
      | "status"
      | "activity"
      | "markRead"
      | "dispatch"
      | "message"
      | "coordinator",
  ) {
    const id = validRoomId(value);
    const room = (await directoryIndex.read(source)).get(id);
    if (!room) {
      await requireRoom(id);
      reject(404, "房间不可访问。");
    }
    checkScope(room.externalWorkScope);
    return room;
  }

  function configuredAgent(value: unknown) {
    const agent = agents.find((profile) => profile.id === value);
    if (!agent) reject(400, "请选择已接入的助手。");
    return agent;
  }

  async function requireAgent(
    roomId: string,
    value: unknown,
    synced?: DirectoryRoom,
  ) {
    const agent = configuredAgent(value);
    if (!agent.hostConfigFile)
      reject(409, "这位助手通过外部 SDK 接入，尚未配置网页执行宿主。");
    try {
      if (synced) {
        const audience = await directoryIndex.membership(synced);
        if (!Object.hasOwn(audience.joined, agent.client.getSafeUserId()))
          reject(409, "所选助手尚未加入当前房间，请先邀请。");
        return agent;
      }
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

  // Only the short read-back of a confirmed send can follow its live row.
  // Never trust the POST body as event data (transaction IDs can be replayed).
  // The dispatch itself still requires a sync started after arrival.
  const submitted = new Map<
    string,
    { room: DirectoryRoom; recipients: AgentProfile[]; expires: number }
  >();
  function submittedRoom(roomId: string, eventId: string, agentId?: string) {
    const proof = submitted.get(eventId);
    if (
      !proof ||
      proof.room.id !== roomId ||
      proof.expires <= Date.now() ||
      (agentId !== undefined &&
        !proof.recipients.some((a) => a.id === agentId && agents.includes(a)))
    )
      return;
    const current = directoryIndex.observedTimeline(proof.room);
    if (current) checkScope(current.externalWorkScope);
    if (
      current &&
      directoryIndex.cachedMessage(current, eventId)?.sender ===
        human.getSafeUserId()
    )
      return current;
  }

  // Reuse only Matrix events from the synchronized page.
  // For other messages coalesce only requests still in flight.
  const fetching = new WeakMap<
    DirectoryRoom,
    Map<string, ReturnType<typeof human.fetchRoomEvent>>
  >();
  function readEvent(room: DirectoryRoom, id: string) {
    const cached = directoryIndex.cachedMessage(room, id);
    if (cached) return Promise.resolve(cached);
    const requests =
      fetching.get(room) ??
      new Map<string, ReturnType<typeof human.fetchRoomEvent>>();
    const existing = requests.get(id);
    if (existing) return existing;
    const request = human
      .fetchRoomEvent(room.id, id)
      .finally(() => requests.delete(id));
    requests.set(id, request);
    fetching.set(room, requests);
    return request;
  }

  async function messageId(body: unknown, synced?: DirectoryRoom) {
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
    const id = "roomId" in body ? body.roomId : undefined;
    const room = synced?.id === id ? synced : undefined;
    const roomId = room ? room.id : await requireRoom(id);
    const event = await (
      room
        ? readEvent(room, body.eventId)
        : human.fetchRoomEvent(roomId, body.eventId)
    ).catch((error) => {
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
      room,
    );
    return { roomId, eventId: body.eventId, agent, source: event };
  }

  // Only a directly addressed text message can be delivered intact by steer.
  // Matrix threads include a fallback reply to the root even without a quote.
  function insertionText(
    content: IEvent["content"],
    userId: string,
    allowFiles = false,
  ) {
    const mentions = content["m.mentions"]?.user_ids;
    const relation = content["m.relates_to"];
    if (
      content.msgtype !== MsgType.Text ||
      !Array.isArray(mentions) ||
      mentions.length !== 1 ||
      mentions[0] !== userId ||
      (!allowFiles && content["org.hutian.agents-chat.attachments"]) ||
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
    claimed = false,
  ) {
    // A session lock only confirms the worker started. The first dispatch
    // can still be refused just like a retry. Do not hide recovery of a
    // detached job which no longer has a worker or a waiting ticket.
    return (
      item?.state === "dispatching" &&
      (claimed || Boolean(item.waitReason)) &&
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

  const traffic = matrixTraffic();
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
  })
    .use((event, next) => traffic.trace(new URL(event.req.url).pathname, next))
    .use((event, next) => {
      const url = new URL(event.req.url);
      const selection = url.searchParams.get("externalWorkScope");
      if (selection === null) return next();
      if (
        !isolatedWork ||
        !/^[a-f0-9]{64}$/.test(selection) ||
        ![
          "/api/room",
          "/api/message",
          "/api/messages",
          "/api/agent",
          "/api/agent/status",
          "/api/agent/control",
          "/api/agent/queue",
          "/api/agent/resume",
        ].includes(url.pathname)
      )
        reject(403, "独立工作会话范围无效。");
      return externalWorkScope.run(selection, next);
    })
    .use((event) => {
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

  app.get("/api/runtime", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const nodeId = query.get("nodeId") ?? undefined;
    if (nodeId && !/^[\da-f-]{36}$/i.test(nodeId))
      reject(400, "请选择有效设备。");
    try {
      const provider = query.get("provider") ?? undefined;
      if (
        provider !== undefined &&
        (!nodeId || !provider || provider.length > 128)
      )
        reject(400, "请选择有效的运行时。");
      return await readExecution({ kind: "inventory", nodeId, provider });
    } catch (error) {
      reject(
        409,
        error instanceof HostRequestError
          ? error.message
          : "暂时无法读取设备，请检查远程连接。",
      );
    }
  });

  app.post("/api/runtime/usage", async (event) => {
    const body = await readBody<{ runs?: unknown }>(event);
    if (!validUsageRequests(body?.runs))
      reject(400, "请选择最多 80 条有效运行记录。");
    return readRuntimeUsage(body.runs, agents);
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
      const agent = embedded
        ? (await loadAgentProfiles(body.id))[0]
        : await ensureManagedAgent({
            id: body.id,
            name,
            description: body.description,
          });
      if (
        !agent ||
        agent.name !== name ||
        agent.description !== body.description ||
        agent.client.getHomeserverUrl() !== human.getHomeserverUrl() ||
        agent.client.getSafeUserId() === human.getSafeUserId() ||
        (registered &&
          registered.client.getSafeUserId() !== agent.client.getSafeUserId())
      )
        throw new Error("identity_mismatch");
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

  const changes = await chatChanges(
    resolve(root, ".local"),
    (agentId, roomId, eventId) => {
      const agent = agents.find((a) => a.id === agentId);
      return agent && jobLocation(agent.client, roomId, eventId).scope;
    },
  );
  app.get("/api/chat/changes", async (event) => {
    const params = new URL(event.req.url).searchParams;
    const room = params.get("room") ?? undefined;
    const execution = params.get("source") === "execution";
    const agent = params.get("agentId");
    const id = params.get("eventId");
    let scope: string | undefined;
    if (execution && (agent !== null || id !== null)) {
      if (
        !room?.startsWith("!") ||
        room.length > 500 ||
        !id?.startsWith("$") ||
        id.length > 500
      )
        reject(400, "请选择有效的执行位置。");
      scope = jobLocation(configuredAgent(agent).client, room, id).scope;
    }
    const { previewIds, ...change } = await changes.wait(
      params.get("cursor") ?? "",
      event.req.signal,
      room,
      execution,
      scope,
    );
    if (!previewIds || params.get("projection") !== "previews") return change;
    const directory = directoryIndex.observedRooms();
    if (!directory) return change;
    const affected: DirectoryRoom[] = [];
    for (const id of previewIds) {
      const item = directory.get(id);
      if (!item) return change;
      if (
        !item.externalWorkScope &&
        !item.parentRoomId &&
        !item.archived &&
        item.kind !== "channel"
      )
        affected.push(item);
    }
    const previews = await readRoomPreviews(affected, event.req.signal);
    if (directoryIndex.observedRooms() !== directory) return change;
    return {
      ...change,
      previews: affected.map(({ id }) => ({
        id,
        preview: previews[id] ?? null,
      })),
    };
  });

  const discussions = roomTopics(human, (id) => byUserId.get(id));
  const directoryIndex = roomDirectory(
    human,
    async (room, joined) => {
      const preview = supportsTopics(room)
        ? discussions
            .read(room)
            .then(
              ({
                message,
                unread,
                mainUnread,
                topicUnread,
                mainEventId,
                lastUnreadMessage,
                lastUnreadMention,
              }) => ({
                message,
                counts: {
                  unread,
                  mainUnread,
                  topicUnread,
                  mainEventId,
                  ...(lastUnreadMessage ? { lastUnreadMessage } : {}),
                  ...(lastUnreadMention ? { lastUnreadMention } : {}),
                },
              }),
            )
        : readChatPreview(room.id).then(({ message, unread }) => ({
            message,
            counts: { unread },
          }));
      const [{ message, counts }, membership] = await Promise.all([
        preview,
        joined,
      ]);
      const selfId = human.getSafeUserId();
      const group = room.kind === "group" && !room.parentRoomId;
      if ((!message && !group) || !Object.hasOwn(membership.joined, selfId))
        return null;
      const mentions = message?.content["m.mentions"]?.user_ids;
      return {
        ...counts,
        text: message ? previewText(message.content.body) : "",
        timestamp: message?.origin_server_ts ?? 0,
        ...(message
          ? { eventId: message.event_id, senderId: message.sender }
          : {}),
        ...(group && message?.sender
          ? { sentByMe: message.sender === selfId }
          : {}),
        ...(group && Array.isArray(mentions)
          ? { mentionedMe: mentions.includes(selfId) }
          : {}),
        peers: Object.entries(membership.joined)
          .filter(([id]) => id !== selfId)
          .map(([id, member]) => ({ id, name: member.display_name ?? id })),
      };
    },
    changes.matrix,
  );

  app.get("/api/health", () => ({
    revision,
    ...(isolatedWork && { isolatedText: 1 }),
    status: "ok",
    protocolVersion: 1,
    sync: { ...directoryIndex.diagnostics(), http: traffic.counts },
  }));

  function roomList(
    rooms: Map<string, DirectoryRoom>,
    includeArchived = false,
    topLevelOnly = false,
  ) {
    return {
      rooms: [...rooms.values()]
        .filter(
          (room) =>
            !room.externalWorkScope &&
            (includeArchived || !room.archived) &&
            (!topLevelOnly || !room.parentRoomId),
        )
        .sort(
          (a, b) =>
            a.name.localeCompare(b.name, "zh-CN") || a.id.localeCompare(b.id),
        ),
      agents: agents.map(publicAgent),
      defaultRoomId,
    };
  }
  app.get("/api/rooms", async (event) => {
    const params = new URL(event.req.url).searchParams;
    return roomList(
      await directoryIndex.read("directory"),
      params.get("includeArchived") === "true",
      params.get("topLevelOnly") === "true",
    );
  });

  // One synchronized membership snapshot drives both the list and its previews.
  // The caller may narrow the preview set but cannot add rooms to it.
  app.post("/api/rooms/directory", async (event) => {
    const body = await readBody<{
      excludePreviewRoomIds?: unknown;
      watchId?: unknown;
    }>(event);
    const excluded = new Set(roomIds(body?.excludePreviewRoomIds));
    const read = async (watchId?: unknown) => {
      const snapshot = await directoryIndex.readPreviews(watchId);
      const directory = roomList(snapshot.rooms);
      const previews = await readRoomPreviews(
        directory.rooms.filter(
          (room) =>
            !room.parentRoomId &&
            room.kind !== "channel" &&
            !excluded.has(room.id),
        ),
        event.req.signal,
      );
      if (snapshot.valid && !snapshot.valid()) return;
      return {
        ...directory,
        rooms: directory.rooms.map((room) => ({
          ...room,
          preview: previews[room.id],
        })),
      };
    };
    return (await read(body?.watchId)) ?? read();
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
    const body = await readBody<{
      roomId?: unknown;
      eventId?: unknown;
      threadRootId?: unknown;
    }>(event);
    const room = await syncedRoom(body?.roomId, "markRead");
    const roomId = room.id;
    const id = body?.eventId;
    if (typeof id !== "string" || !id.startsWith("$") || id.length > 500)
      reject(400, "消息位置无效。");
    const original =
      directoryIndex.cachedMessage(room, id) ??
      (await human.fetchRoomEvent(roomId, id));
    if (original.event_id !== id || original.type !== EventType.RoomMessage)
      reject(404, "原消息不存在。");
    const thread = threadOf(original);
    if (body?.threadRootId !== undefined && body.threadRootId !== thread)
      reject(400, "消息不属于当前话题。");
    if (supportsTopics(room)) {
      await discussions.mark(room, thread, id);
    } else await human.setRoomReadMarkersHttpRequest(roomId, id, undefined, id);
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

  function roomIds(value: unknown): string[] {
    if (
      !Array.isArray(value) ||
      !value.every(
        (id: unknown) =>
          typeof id === "string" && id.startsWith("!") && id.length <= 500,
      )
    )
      reject(400, "会话目录无效。");
    return value;
  }
  app.post("/api/rooms/previews", async (event) => {
    const body = await readBody<{ roomIds?: unknown }>(event);
    const requested = new Set(roomIds(body?.roomIds));
    const joined = await directoryIndex.read("previews");
    const rooms = [...joined.values()].filter(
      (room) => !room.externalWorkScope && requested.has(room.id),
    );
    return readRoomPreviews(rooms, event.req.signal);
  });
  async function readRoomPreviews(rooms: DirectoryRoom[], signal: AbortSignal) {
    const previews: Record<
      string,
      {
        text: string;
        timestamp: number;
        sender?: string;
        peers: string[];
        peerIds: string[];
        sentByMe?: boolean;
        mentionedMe?: boolean;
        lastUnreadMessage?: { eventId: string; timestamp: number };
        lastUnreadMention?: { eventId: string; timestamp: number };
        unread?: number;
        eventId?: string;
        attention?: "working" | "approval";
      }
    > = {};
    const operations = await activeHostRequests();
    for (let offset = 0; offset < rooms.length; offset += 8) {
      signal.throwIfAborted();
      await Promise.all(
        rooms.slice(offset, offset + 8).map(async (room) => {
          const roomId = room.id;
          try {
            const preview = await directoryIndex.preview(room);
            if (!preview) return;
            const { senderId, peers, ...summary } = preview;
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
              ...summary,
              ...(senderId
                ? {
                    sender:
                      senderId === human.getSafeUserId()
                        ? "你"
                        : (byUserId.get(senderId)?.name ?? senderId),
                  }
                : {}),
              peerIds: peers.map(({ id }) => id),
              peers: peers.map(
                ({ id, name }) => byUserId.get(id)?.name ?? name,
              ),
              ...(attention ? { attention } : {}),
            };
          } catch {
            // A room can leave the directory or become encrypted during this read.
          }
        }),
      );
    }
    return previews;
  }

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

  if (embedded)
    app.post("/api/rooms/direct", async (event) => {
      const body = await readBody<{ agentId: string; transactionId: string }>(
        event,
      );
      if (!body || !/^[0-9a-f-]{36}$/.test(body.transactionId))
        return reject(400, "无效的房间编号。");
      const agent = configuredAgent(body.agentId);
      try {
        const { room_id: id } = await human.getRoomIdForAlias(
          `#web-${body.transactionId}:${human.getDomain()}`,
        );
        await requireRoom(id);
        const members = await human.getJoinedRoomMembers(id);
        if (
          !Object.hasOwn(members.joined, agent.client.getSafeUserId()) ||
          Object.keys(members.joined).length !== 2
        )
          reject(403, "此房间不属于所选成员。");
        return { roomId: id };
      } catch (error) {
        if (error instanceof MatrixError && error.errcode === "M_NOT_FOUND")
          return { roomId: null };
        throw error;
      }
    });
  app.post("/api/rooms", async (event) => {
    const body = await readBody<{
      externalWorkScope?: unknown;
      name?: unknown;
      transactionId?: unknown;
      agentIds?: unknown;
      inviteOnCreate?: unknown;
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
    const isolated = body.externalWorkScope;
    if (
      isolated !== undefined &&
      (!isolatedWork ||
        typeof isolated !== "string" ||
        !/^[a-f0-9]{64}$/.test(isolated) ||
        body.kind !== "direct" ||
        body.parentRoomId !== undefined)
    )
      reject(400, "独立工作会话范围无效。");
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
      ...(isolated ? { externalWorkScope: isolated } : {}),
      aliasLocalpart: isolated
        ? `web-work-${body.transactionId}`
        : parentRoomId
          ? `web-linked-${body.transactionId}`
          : `web-${body.transactionId}`,
      ...(parentRoomId ? { parentRoomId } : {}),
      name: body.name.trim(),
      // Only the resolved local account may be invited with a new direct
      // room. addMembers below still verifies the invite and the actual join
      // and can resume an interrupted creation using the original alias.
      ...(body.inviteOnCreate === true &&
      body.kind === "direct" &&
      !parentRoomId
        ? { initialInvite: invited[0]!.client.getSafeUserId() }
        : {}),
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
        ...(isolated ? { externalWorkScope: isolated } : {}),
        name: await roomName(result.roomId),
        ...(parentRoomId ? { parentRoomId } : {}),
      },
    };
  });

  const profiles = groupProfiles(human);
  async function profileRoom(id: unknown) {
    const room = await syncedRoom(id, "room");
    if (room.kind !== "group" || room.parentRoomId)
      reject(400, "请选择普通群聊。");
    return room.id;
  }
  app.get("/api/rooms/group-profile", async (event) => {
    const id = await profileRoom(
      new URL(event.req.url).searchParams.get("roomId"),
    );
    return profiles.read(id).catch(roomAccessError);
  });
  app.post("/api/rooms/group-profile", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    if (!body) reject(400, "请填写群资料。");
    const id = await profileRoom(body.roomId);
    return profiles.update(id, body).catch(roomAccessError);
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
    const roomId = validRoomId(
      new URL(event.req.url).searchParams.get("roomId"),
    );
    // This endpoint also gates tool access. Always sync after arrival.
    // Member, policy and limited deltas retire the previous audience.
    return roomAudience(await syncedRoom(roomId, "room"));
  });

  async function roomAudience(room: DirectoryRoom) {
    const roomId = room.id;
    const membership = await directoryIndex
      .membership(room)
      .catch(roomAccessError);
    if (!Object.hasOwn(membership.joined, human.getSafeUserId()))
      reject(404, "房间不可访问。");
    return {
      room: {
        id: roomId,
        name: room.name,
        ...(room.parentRoomId ? { parentRoomId: room.parentRoomId } : {}),
        kind: room.kind,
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
  }

  // Only a previously authorized, still observed view can receive execution
  // changes without a new Matrix read. The private version never leaves the API.
  // A version belongs to one row, thread and page, and cannot renew itself.
  const liveViews = new Map<
    string,
    {
      room: DirectoryRoom;
      thread: string | null;
      page: WeakRef<object>;
      profiles: typeof agents;
      expires: number;
    }
  >();
  app.get("/api/state", async (event) => {
    const query = new URL(event.req.url).searchParams;
    const roomId = validRoomId(query.get("roomId"));
    const cursor = query.get("cursor");
    if (cursor && cursor.length > 4000) reject(400, "历史位置无效。");
    const thread = query.get("thread");
    if (thread !== null && (!thread.startsWith("$") || thread.length > 500))
      reject(400, "讨论位置无效。");
    const at = query.get("at");
    if (at !== null && (!at.startsWith("$") || at.length > 500))
      reject(400, "消息位置无效。");
    async function readAnchor(id: string) {
      await assertPlaintextRoom(human, roomId);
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
    const live =
      !at &&
      !cursor &&
      query.get("view") === "timeline" &&
      query.get("observe") === "1";
    const version = live ? query.get("version") : null;
    const prior = version ? liveViews.get(version) : undefined;
    const current =
      prior &&
      prior.thread === thread &&
      prior.profiles === agents &&
      prior.expires > Date.now() &&
      prior.room.id === roomId
        ? directoryIndex.observedTimeline(prior.room)
        : undefined;
    const room = current ?? (await syncedRoom(roomId, "timeline"));
    const name = room.name;
    const pageRead = at
      ? undefined
      : directoryIndex.timeline(room, thread, cursor);
    const [page, membership, topicSnapshot] = await Promise.all([
      pageRead ?? readAnchor(at!),
      directoryIndex.membership(room),
      !at && !cursor && !thread && supportsTopics(room)
        ? discussions.read(room, pageRead)
        : undefined,
    ]).catch(roomAccessError);
    if (!Object.hasOwn(membership.joined, human.getSafeUserId()))
      reject(404, "房间不可访问。");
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
    const claimed = new Set(operations.map((op) => op.queueId));
    for (const q of roomQueue.filter((q) => q.state === "dispatching")) {
      const owner = agents.find((a) => a.id === q.agentId);
      if (owner) {
        const activity = await readHostActivity(
          owner.client,
          roomId,
          q.eventId,
        );
        if (checkingAdmission(q, activity?.state, claimed.has(q.id)))
          checking.add(q.id);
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
        const running = operations.find(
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
          ...((job?.voiceCall || item?.voiceCall || running?.voiceCall) && {
            voiceCall: true,
          }),
          insertedInto: inserted ? item.insertion?.targetEventId : undefined,
          queuePosition: item?.position,
          runId: job?.runId ?? null,
          referenceIndexes: job?.referenceIndexes,
          ...(job?.contextWindow && { contextWindow: job.contextWindow }),
          instructionsVersion: job?.instructionsVersion ?? null,
          instructionsLabel: job?.instructionsLabel ?? null,
          instructionsSource: job?.instructionsSource ?? null,
          runtimeLabel: job?.runtimeLabel ?? null,
          nodeId: job?.nodeId ?? null,
          provider: job?.provider ?? null,
          model: job?.model ?? null,
          ...(job?.modelLabel && { modelLabel: job.modelLabel }),
          config: job?.config ?? null,
          state: inserted
            ? "inserted"
            : observedState(
                job,
                outcome,
                removed,
                Boolean(pending),
                Boolean(running),
              ),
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
    const active =
      activeOperations.find((op) => !op.voiceCall) ?? activeOperations[0];
    const legacy = !thread && !active && (await legacyHostRequest());
    const displayedActive =
      active || (legacy && legacy.roomId !== roomId ? legacy : null);
    const activeView = (op: NonNullable<typeof displayedActive>) => ({
      agentId: op.agentId,
      roomId: op.roomId,
      eventId: op.eventId,
      threadRootId: rootOf(op),
      ...(op.voiceCall && { voiceCall: op.voiceCall }),
    });
    let viewVersion: string | undefined;
    const samePage = current && prior?.page.deref() === page;
    if (live) {
      if (current && !directoryIndex.observedRoom(roomId, current))
        reject(409, "会话在读取期间已更新，请重新同步。");
      if (samePage && version) viewVersion = version;
      else {
        viewVersion = randomUUID();
        liveViews.set(viewVersion, {
          room,
          thread,
          page: new WeakRef(page),
          profiles: agents,
          expires: current && prior ? prior.expires : Date.now() + 30000,
        });
        if (liveViews.size > 128)
          liveViews.delete(liveViews.keys().next().value!);
      }
    }
    return {
      room: { id: roomId, name },
      members,
      agents: roomAgents,
      ...(samePage ? { unchanged: true } : { messages }),
      ...(topicSnapshot ? { topics: topicSnapshot.topics } : {}),
      viewVersion,
      ...(room.kind === "direct" &&
        !room.parentRoomId &&
        !room.externalWorkScope && {
          contextCommands: true,
        }),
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
          ...(q.voiceCall && { voiceCall: q.voiceCall }),
          agentId: q.agentId,
          state:
            checking.has(q.id) || q.state === "inserting" ? "queued" : q.state,
          insertion: q.insertion?.status,
          moveBeforeId: moveBefore.get(q.id),
          editVersion: revisionOf(q),
          queuedText: q.revisedText,
          queuedAttachments: q.revisedAttachments?.map(
            ({ id, name, mime, size }) => ({ id, name, mime, size }),
          ),
          manualPause: q.manualPause,
          editing: !!q.editLock,
          editable:
            !!revisionOf(q) &&
            page.events.some(
              (e) =>
                e.event_id === q.eventId &&
                e.sender === human.getSafeUserId() &&
                insertionText(e.content, q.userId, true),
            ),
          insertable:
            q.state === "queued" &&
            !q.editLock &&
            !q.revisedAttachments?.length &&
            !q.waitReason &&
            !q.resumeOnly &&
            q.context?.interactive === true &&
            !q.context.sessionCommand &&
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

  async function privateAudience(id: string, memberId: string) {
    const [creation, members] = await Promise.all([
      human.getStateEvent(id, EventType.RoomCreate, ""),
      human.getJoinedRoomMembers(id),
    ]);
    return (
      creation["org.hutian.agents-chat.kind"] === "direct" &&
      Object.keys(members.joined).length === 2 &&
      human.getSafeUserId() in members.joined &&
      memberId in members.joined
    );
  }

  app.post("/api/group-history-source", async (event) => {
    const body = await readBody<{ groupId?: string; hours?: number }>(event);
    const { roomId, agent, source } = await messageId(body);
    const memberId = agent.client.getSafeUserId();
    if (!(await privateAudience(roomId, memberId)))
      reject(403, "群记录仅支持已授权私聊。");
    const scope = await bindGroupSource(human, agent.client, {
      groupId: body?.groupId,
      hours: body?.hours,
      before: source.origin_server_ts ?? 0,
    });
    if (!(await privateAudience(roomId, memberId)))
      reject(403, "私聊成员已变化。");
    return { scope: scope ?? null };
  });

  app.post("/api/member-history", async (event) => {
    const body = await readBody<
      Parameters<typeof readContextPage>[3] & {
        link?: string;
        roomName?: string;
        fromGroup?: boolean;
        groupSource?: GroupSource;
      }
    >(event);
    if (!body) reject(400, "请选择本轮消息。");
    const { roomId, eventId, agent, source } = await messageId(body);
    let room = roomId,
      anchor = eventId;
    if (body.roomName !== undefined) reject(400, "请使用原消息链接。");
    if (body.link || body.fromGroup === true) {
      const samePrivateAudience = (id: string) =>
        privateAudience(id, agent.client.getSafeUserId());
      const privateOnly = "跨会话原话仅支持双方相同的已授权私聊。";
      if (!(await samePrivateAudience(roomId))) reject(403, privateOnly);
      if (body.fromGroup === true) {
        if (body.link || body.roomName || body.cursor || body.messageId)
          reject(400, "群聊回查不能与其他来源混用。");
        const result = await sharedGroupHistory(
          human,
          agent.client,
          {
            before: source.origin_server_ts ?? 0,
          },
          body,
        );
        if (!(await samePrivateAudience(roomId))) reject(403, privateOnly);
        return result;
      }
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
      }
      await requireAgent(room, agent.id);
      if (!(await samePrivateAudience(room))) reject(403, privateOnly);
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
    const roomId = validRoomId(query.get("roomId"));
    const eventId = query.get("eventId");
    if (!eventId || !eventId.startsWith("$") || eventId.length > 500)
      reject(400, "请选择原消息。");
    const room =
      (query.get("submission") === "1"
        ? submittedRoom(roomId, eventId)
        : undefined) ?? (await syncedRoom(roomId, "message"));
    const message = await readEvent(room, eventId);
    if (
      message.event_id !== eventId ||
      message.type !== EventType.RoomMessage ||
      message.content?.msgtype !== MsgType.Text ||
      typeof message.content.body !== "string"
    )
      reject(404, "原消息不可读取。");
    const files = message.content["org.hutian.agents-chat.attachments"];
    return {
      id: message.event_id,
      threadRootId: threadOf(message) ?? null,
      text: message.content.body,
      hasAttachments: Array.isArray(files) && files.length > 0,
      singleImage:
        Array.isArray(files) &&
        files.length === 1 &&
        typeof files[0]?.mime === "string" &&
        files[0].mime.startsWith("image/"),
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
    const roomId = validRoomId(body.roomId);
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
    const sendingRoom = directoryIndex.observedRoom(roomId);
    if (mentioned.length) {
      await requireScope(roomId);
      const membership = await human
        .getJoinedRoomMembers(roomId)
        .catch(roomAccessError);
      if (!Object.hasOwn(membership.joined, human.getSafeUserId()))
        reject(404, "房间不可访问。");
      if (
        mentioned.some((a) => !(a.client.getSafeUserId() in membership.joined))
      )
        reject(400, "点名成员已不在当前会话中。");
    } else await requireJoinedRoom(roomId);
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
    if (
      body.replyTo !== undefined ||
      (Array.isArray(body.uploadIds) && body.uploadIds.length)
    )
      await assertPlaintextRoom(human, roomId).catch(roomAccessError);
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
        body.uploadIds.length > 20 ||
        body.uploadIds.some((id) => typeof id !== "string"))
    )
      reject(400, "每条消息最多附加 20 份文件。");
    const attachments = await uploadedChatFiles(
      human,
      (body.uploadIds ?? []) as string[],
      roomId,
      body.threadRootId,
    ).catch(() => reject(400, "附件不可用，请在当前会话重新选择文件。"));
    // sendMessage checks encryption immediately before the write.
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
    }).catch((error) => {
      if (error instanceof Error && error.message === "CHAT_ENCRYPTED_ROOM")
        roomAccessError(error);
      throw error;
    });
    if (
      sendingRoom &&
      mentioned.length &&
      directoryIndex.observedTimeline(sendingRoom)
    ) {
      submitted.set(sent.event_id, {
        room: sendingRoom,
        recipients: mentioned,
        expires: Date.now() + 10000,
      });
      if (submitted.size > 128)
        submitted.delete(submitted.keys().next().value!);
    }
    return { eventId: sent.event_id };
  });

  // No room, member, message or execution credentials are accepted here.
  app.post("/api/agent/prepare", () => {
    prepareHostWorker();
    return { ok: true };
  });
  app.post("/api/agent", async (event) => {
    const body = await readBody<{ context?: unknown; roomId?: unknown }>(event);
    const room = await syncedRoom(body?.roomId, "dispatch");
    const { roomId, eventId, agent, source } = await messageId(body, room);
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
              "externalWorkScope",
              "toolBridgeToken",
              "material",
              "employmentMaterial",
              "sessionScopeVersion",
              "handoffScope",
              "directoryBinding",
              "chatHistoryMode",
              "historyBlocked",
              "directHistory",
              "nodeId",
              "provider",
              "model",
              "modelLabel",
              "config",
              "connectionId",
              "instructions",
              "sessionInstructions",
              "toolGuidance",
              "turnInstructions",
              "instructionsVersion",
              "instructionsLabel",
              "instructionsSource",
              "runtimeLabel",
              "timeoutMs",
              "executionMode",
              "silentNoUpdate",
              "deliveryKeyHash",
              "deliveryFile",
              "originalDelivery",
              "interactive",
              "holdQueue",
              "sessionGoal",
              "sessionCommand",
              "voiceCall",
            ].includes(key),
        )
      )
        reject(400, "执行上下文格式有误。");
      context = body.context as HostContext;
      if (
        context.directoryBinding !== undefined &&
        (!/^[a-f0-9]{64}$/.test(context.directoryBinding) ||
          context.chatHistoryMode !== "direct" ||
          !context.sessionScopeVersion ||
          !context.nodeId ||
          context.voiceCall ||
          room.parentRoomId ||
          threadOf(source))
      )
        reject(400, "工作目录绑定与当前私聊不匹配。");
      if (context.modelLabel !== undefined && !hasModelLabel(context))
        reject(400, "模型显示名称无效。");
      if (
        context.originalDelivery !== undefined &&
        (context.originalDelivery !== true || !context.deliveryKeyHash)
      )
        reject(400, "原回复交付设置无效。");
      if (
        context.deliveryFile !== undefined &&
        (context.originalDelivery ||
          context.executionMode !== "task" ||
          !driverFeature(context.provider, "declaredOutput") ||
          !/^[a-f0-9]{64}$/.test(context.deliveryKeyHash ?? "") ||
          typeof context.deliveryFile !== "string" ||
          !/^[a-zA-Z0-9_-]{1,140}\.md$/.test(context.deliveryFile))
      )
        reject(400, "指定交付文件无效。");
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
      // Never forward slash text into a device process. Only an ordinary,
      // scoped DM may choose its own history at first admission.
      if (
        context.sessionCommand !== undefined &&
        ((context.sessionCommand !== "compact" &&
          context.sessionCommand !== "clear") ||
          !context.nodeId ||
          !context.provider ||
          context.holdQueue ||
          context.historyBlocked ||
          context.externalWorkScope ||
          context.chatHistoryMode !== "direct" ||
          context.directHistory !== "focused" ||
          (context.sessionCommand === "compact" &&
            (!context.handoffScope || context.directoryBinding)) ||
          source.content?.["m.relates_to"] ||
          source.content?.["org.hutian.agents-chat.attachments"])
      )
        reject(400, "当前私聊不支持此上下文操作。");
      if (
        (context.holdQueue !== undefined ||
          context.sessionCommand !== undefined ||
          context.sessionGoal !== undefined) &&
        ((context.holdQueue !== undefined && context.holdQueue !== true) ||
          (context.sessionGoal !== undefined &&
            (typeof context.sessionGoal !== "string" ||
              !context.sessionGoal.trim() ||
              context.sessionGoal.length > 4000)) ||
          context.interactive !== true ||
          context.voiceCall ||
          room.kind !== "direct" ||
          room.parentRoomId ||
          threadOf(source) ||
          context.deliveryKeyHash)
      )
        reject(400, "会话操作仅适用于当前私聊的普通消息。");
      if (
        context.voiceCall !== undefined &&
        (context.voiceCall !== true ||
          room.kind !== "direct" ||
          room.parentRoomId ||
          threadOf(source) ||
          source.content?.["org.hutian.agents-chat.attachments"] !==
            undefined ||
          context.interactive !== true ||
          context.chatHistoryMode !== "direct" ||
          context.executionMode === "text" ||
          context.deliveryKeyHash !== undefined ||
          context.deliveryFile !== undefined ||
          context.originalDelivery !== undefined ||
          context.silentNoUpdate !== undefined)
      )
        reject(400, "语音通话仅支持主私聊的交互文本消息。");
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
            "holdQueue",
            "sessionGoal",
            "voiceCall",
            "config",
            "originalDelivery",
            "historyBlocked",
          ].includes(key),
      ))
        if (
          typeof value !== "string" ||
          !value.trim() ||
          value.length >
            (key === "material" || key === "employmentMaterial"
              ? 48000
              : key === "instructions" ||
                  key === "sessionInstructions" ||
                  key === "toolGuidance" ||
                  key === "turnInstructions"
                ? 22000
                : 200)
        )
          reject(400, "执行上下文超出允许范围。");
      if (
        (context.instructions?.length ?? 0) +
          (context.sessionInstructions?.length ?? 0) +
          (context.toolGuidance?.length ?? 0) +
          (context.turnInstructions?.length ?? 0) >
          22000 ||
        (context.material?.length ?? 0) +
          (context.employmentMaterial?.length ?? 0) >
          48000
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
        context.historyBlocked !== undefined &&
        (context.historyBlocked !== true ||
          !context.chatHistoryMode ||
          context.directHistory !== undefined)
      )
        reject(400, "单轮历史限制无效。");
      if (
        context.directHistory !== undefined &&
        (context.chatHistoryMode !== "direct" ||
          ![
            "standalone",
            "focused",
            "continuation",
            "review",
            "followup",
          ].includes(context.directHistory))
      )
        reject(400, "私聊历史配置无效。");
      if (
        context.sessionScopeVersion !== undefined &&
        !/^[0-9a-f]{64}$/u.test(context.sessionScopeVersion)
      )
        reject(400, "会话资源范围版本无效。");
      if (
        context.handoffScope !== undefined &&
        (context.chatHistoryMode !== "direct" ||
          !context.sessionScopeVersion ||
          context.historyBlocked ||
          typeof context.handoffScope !== "string" ||
          !/^[0-9a-f]{64}$/u.test(context.handoffScope))
      )
        reject(400, "私聊交接范围无效。");
      if (context.nodeId && !/^[\da-f-]{36}$/u.test(context.nodeId))
        reject(400, "请选择有效设备。");
      if (
        context.connectionId &&
        !/^[a-z][a-z0-9-]{0,49}$/u.test(context.connectionId)
      )
        reject(400, "请选择有效执行连接。");
    }
    if (
      context?.externalWorkScope !== room.externalWorkScope ||
      !!context?.toolBridgeUrl?.endsWith("/api/work-context-tools") !==
        !!room.externalWorkScope ||
      (room.externalWorkScope &&
        (!context?.interactive ||
          !context.provider ||
          !context.nodeId ||
          !context.model ||
          !context.toolBridgeToken ||
          !context.toolBridgeUrl ||
          !context.historyBlocked ||
          !context.sessionScopeVersion ||
          context.directoryBinding ||
          context.employmentMaterial ||
          context.material ||
          context.toolGuidance ||
          context.turnInstructions ||
          context.deliveryKeyHash ||
          context.executionMode !== "text" ||
          context.config?.mode !== "read-only" ||
          context.chatHistoryMode !== "direct" ||
          room.kind !== "direct" ||
          threadOf(source) ||
          source.content?.["m.relates_to"] ||
          source.content?.["org.hutian.agents-chat.attachments"]))
    )
      reject(403, "独立工作会话只接受受限文本请求。");
    return launch(
      agent,
      roomId,
      eventId,
      false,
      threadOf(source) ?? (room.kind === "channel" ? eventId : null),
      context,
    );
  });
  app.post("/api/agent/report", async (event) => {
    if (!isolatedWork) reject(403, "当前宿主未启用独立工作会话。");
    const body = await readBody<unknown>(event);
    if (!validMemberReport(body)) reject(400, "汇报请求格式有误。");
    const { agent } = await messageId(body);
    const report = body.report;
    const delegate =
      "agentId" in report && report.agentId
        ? await requireAgent(report.roomId, report.agentId)
        : undefined;
    try {
      return await deliverMemberReport(
        agent.client,
        human.getSafeUserId(),
        body,
        delegate,
      );
    } catch (error) {
      if (error instanceof HostRequestError) reject(409, error.message);
      throw error;
    }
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
      reject(409, "原请求还没有执行回执。无法确认执行状态，未重新派发。");
    return launch(
      agent,
      roomId,
      eventId,
      true,
      job.threadRootId ?? threadOf(source) ?? null,
      job.voiceCall ? { voiceCall: true } : undefined,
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

  // Read-only observers can share verification of the original message
  // within one synchronized room version. No message text, job state, tool
  // grant or control operation is stored in this map.
  const sources = new Map<
    string,
    {
      room: DirectoryRoom;
      roomId: string;
      eventId: string;
      agent: AgentProfile;
      thread: string | null;
      expires: number;
    }
  >();
  async function observeSource(
    query: Record<string, string>,
    kind: "status" | "activity",
    continuous = false,
    submission = false,
  ) {
    const id = validRoomId(query.roomId);
    const key = JSON.stringify([id, query.eventId, query.agentId]);
    const previous = sources.get(key);
    const live =
      continuous &&
      previous &&
      previous.expires > Date.now() &&
      agents.includes(previous.agent)
        ? directoryIndex.observedTimeline(previous.room)
        : undefined;
    const room =
      live ??
      (submission && query.eventId && query.agentId
        ? submittedRoom(id, query.eventId, query.agentId)
        : undefined) ??
      (await syncedRoom(
        id,
        kind === "status" && continuous ? "coordinator" : kind,
      ));
    checkScope(room.externalWorkScope);
    if (live && previous) return { ...previous, room: live };
    if (
      previous?.room === room &&
      previous.expires > Date.now() &&
      agents.includes(previous.agent)
    )
      return previous;
    const { roomId, eventId, agent, source } = await messageId(query, room);
    const verified = {
      room,
      roomId,
      eventId,
      agent,
      thread: threadOf(source) ?? null,
      expires: Date.now() + 30000,
    };
    sources.delete(key);
    sources.set(key, verified);
    if (sources.size > 128) sources.delete(sources.keys().next().value!);
    return verified;
  }

  // A cursor only selects a path to watch. The run must still match the
  // live job after the wait, before any activity is returned.
  const observed = new Map<
    string,
    {
      directory: string;
      cursor: string;
      expires: number;
      deliveredAt: number;
      leading: boolean;
    }
  >();
  app.get("/api/agent/activity-changes", async (event) => {
    const query = Object.fromEntries(new URL(event.req.url).searchParams);
    if (query.view === "rejected-tools") {
      const { roomId, eventId, agent } = await messageId(query);
      const activity = await readHostActivity(agent.client, roomId, eventId);
      if (activity && activity.runId !== query.runId)
        reject(404, "原运行不可读取。");
      return {
        rejectedTools: activity
          ? rejectedPermissionTools(activity.interactions ?? [])
          : null,
      };
    }
    const key = JSON.stringify([
      query.roomId,
      query.eventId,
      query.agentId,
      query.runId,
    ]);
    const previous = observed.get(key);
    const revision = async (directory: string) => {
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
    if (
      previous &&
      previous.cursor === query.cursor &&
      previous.expires > Date.now() &&
      (await revision(previous.directory)) === query.cursor
    ) {
      // Only wait for metadata on a known path. Validate access after the
      // wait, before opening the activity, including on heartbeat responses.
      const directory = previous.directory;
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
        void revision(directory).then((value) => {
          if (value !== query.cursor) finish();
        });
        if (event.req.signal.aborted) finish();
      });
    }
    // Send the first delta after a pause and its immediate successor (often
    // message_completed for a short reply) without the normal batching delay.
    // Neither path skips the current audience and job checks below.
    event.req.signal.throwIfAborted();
    const leading =
      !previous || performance.now() - previous.deliveredAt >= 500;
    if (
      previous &&
      query.cursor &&
      previous.cursor === query.cursor &&
      !leading &&
      !previous.leading
    )
      await delay(140, undefined, { signal: event.req.signal });
    const source =
      query.cursor !== undefined
        ? await observeSource(query, "activity", true)
        : await messageId(query);
    const { roomId, eventId, agent } = source;
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    if (!job || job.runId !== query.runId) reject(404, "原运行不可读取。");
    const { directory } = jobLocation(agent.client, roomId, eventId);
    const cursor = await revision(directory);
    const activity = await readHostActivity(agent.client, roomId, eventId);
    if (activity && activity.runId !== query.runId)
      reject(404, "原运行不可读取。");
    if ("expires" in source) {
      if (!directoryIndex.observedTimeline(source.room)) {
        const verified = await observeSource(query, "activity");
        if (agent !== verified.agent)
          reject(409, "成员身份已变更，请重新核对。");
      }
      observed.delete(key);
      observed.set(key, {
        directory,
        cursor,
        expires: source.expires,
        deliveredAt: performance.now(),
        leading,
      });
      if (observed.size > 128) observed.delete(observed.keys().next().value!);
    }
    return {
      cursor,
      agentId: agent.id,
      eventId,
      runId: job.runId,
      activity,
    };
  });

  app.post("/api/agent/control", async (event) => {
    const body = await readBody<Record<string, unknown>>(event);
    if (!body) reject(400, "缺少执行操作。");
    const { roomId, eventId, agent } = await messageId(body);
    if (externalWorkScope.getStore() && body.kind !== "stop")
      reject(403, "独立工作会话仅允许停止运行。");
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
        body.action !== "revise" &&
        body.action !== "moveToFront" &&
        body.action !== "insert")
    )
      reject(400, "排队操作无效。");
    if (externalWorkScope.getStore() && body.action !== "cancel")
      reject(403, "独立工作会话仅允许取消排队。");
    if (body.action === "revise") {
      const { roomId, eventId, agent, source } = await messageId(body);
      const change = body.change as Record<string, unknown> | undefined;
      const kind = change?.kind;
      if (
        !change ||
        (kind !== "pause" &&
          kind !== "beginEdit" &&
          kind !== "endEdit" &&
          kind !== "edit" &&
          kind !== "up" &&
          kind !== "down" &&
          kind !== "merge")
      )
        reject(400, "操作无效。");
      const threadRootId = await executionThread(human, roomId, source);
      const editing = kind === "edit" || kind === "beginEdit";
      const plain = (content: IEvent["content"], index: number) => {
        const text = insertionText(
          content,
          agent.client.getSafeUserId(),
          editing,
        );
        if (
          !text ||
          !Array.isArray(body.revisionDigests) ||
          createHash("sha256").update(text.trim()).digest("hex") !==
            body.revisionDigests[index]
        )
          reject(409, "消息授权已变化。");
        return text;
      };
      const original =
        editing || kind === "merge" ? plain(source.content!, 0) : null;
      let otherText = null;
      const earlier: {
        id: string;
        eventId: string;
        version: string;
        text: string;
      }[] = [];
      if (kind === "merge") {
        const readPrevious = async (eventId: unknown, index: number) => {
          const other = await messageId({ ...body, eventId });
          if (
            (await executionThread(human, roomId, other.source)) !==
            threadRootId
          )
            reject(409, "讨论串已变化。");
          return plain(other.source.content!, index);
        };
        otherText = await readPrevious(change.otherEvent, 1);
        if (change.earlier !== undefined) {
          if (!Array.isArray(change.earlier) || change.earlier.length > 18)
            reject(400, "一次最多合并 20 条消息。");
          for (const entry of change.earlier) {
            if (
              !entry ||
              typeof entry.id !== "string" ||
              typeof entry.version !== "string" ||
              typeof entry.eventId !== "string"
            )
              reject(400, "队列项无效。");
            earlier.push({
              id: entry.id,
              version: entry.version,
              eventId: entry.eventId,
              text: await readPrevious(entry.eventId, 2 + earlier.length),
            });
          }
        }
      }
      const files = source.content?.["org.hutian.agents-chat.attachments"];
      const ids = (v: unknown): string[] | undefined => {
        if (v === undefined) return;
        if (
          !Array.isArray(v) ||
          v.length > 20 ||
          v.some((id) => typeof id !== "string")
        )
          reject(400, "附件信息无效。");
        return v;
      };
      // Resolve new media only against this human's upload receipts in
      // the same room and thread. Never accept client-supplied media URIs.
      const uploads =
        kind === "edit"
          ? await uploadedChatFiles(
              human,
              ids(change.uploadIds) ?? [],
              roomId,
              threadRootId ?? undefined,
            ).catch(() => reject(400, "附件不可用，请在当前会话重新选择文件。"))
          : [];
      try {
        await reviseQueuedRequest(agent, {
          earlier,
          editId: change.editId,
          files: Array.isArray(files) ? files : [],
          uploads,
          keepAttachmentIds: ids(change.keepAttachmentIds),
          roomId,
          eventId,
          threadRootId,
          id: body.id,
          version: body.version,
          kind,
          text: change.text,
          original,
          otherId: change.otherId,
          otherEvent: change.otherEvent,
          otherVersion: change.otherVersion,
          otherText,
        });
      } catch (error) {
        if (error instanceof HostRequestError) reject(409, error.message);
        throw error;
      }
      pump();
      return { accepted: true };
    }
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
        !text ||
        createHash("sha256").update(text.trim()).digest("hex") !==
          body.insertionDigest ||
        typeof body.insertionScope !== "string" ||
        !/^[a-f0-9]{64}$/u.test(body.insertionScope) ||
        typeof body.targetEventId !== "string" ||
        !body.targetEventId.startsWith("$") ||
        body.targetEventId.length > 500 ||
        typeof body.runId !== "string" ||
        !/^[\da-f-]{36}$/i.test(body.runId)
      )
        reject(422, "只能插入发给单个成员的纯文字消息。");
      try {
        await insertQueuedRequest(agent, {
          id: body.id,
          roomId,
          eventId,
          threadRootId: await executionThread(human, roomId, source),
          targetEventId: body.targetEventId,
          insertionScope: body.insertionScope,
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
    const roomId = await requireRoom(body?.roomId);
    if (
      !body ||
      (body.threadRootId !== undefined &&
        (typeof body.threadRootId !== "string" ||
          !body.threadRootId.startsWith("$") ||
          body.threadRootId.length > 500)) ||
      typeof body.name !== "string" ||
      typeof body.mime !== "string" ||
      typeof body.size !== "number" ||
      typeof body.offset !== "number" ||
      (body.id !== undefined && typeof body.id !== "string") ||
      typeof body.contentBase64 !== "string"
    )
      reject(400, "文件格式有误。");
    try {
      return await uploadChatFile(
        human,
        {
          roomId,
          ...(body.threadRootId ? { threadRootId: body.threadRootId } : {}),
          ...(body.id !== undefined ? { id: body.id } : {}),
          name: body.name,
          mime: body.mime,
          offset: body.offset,
          size: body.size,
          contentBase64: body.contentBase64,
        },
        event.req.signal,
      );
    } catch {
      reject(400, "上传未完成。单份文件最多 100 MiB，请重新上传。");
    }
  });
  app.get("/api/input", async (event) => {
    const q = new URL(event.req.url).searchParams;
    const roomId = await requireRoom(q.get("roomId"));
    const eventId = q.get("eventId");
    const offset = q.get("offset") ?? "0";
    if (
      !eventId?.startsWith("$") ||
      eventId.length > 500 ||
      !/^\d+$/.test(offset)
    )
      reject(400, "请选择原消息和有效的文件位置。");
    const source = await human
      .fetchRoomEvent(roomId, eventId)
      .catch(roomAccessError);
    if (
      source.event_id !== eventId ||
      (source.room_id && source.room_id !== roomId) ||
      source.type !== EventType.RoomMessage ||
      source.content?.msgtype !== MsgType.Text
    )
      reject(404, "原消息不可读取。");
    const files = source.content?.["org.hutian.agents-chat.attachments"];
    const file = Array.isArray(files)
      ? files.find((f: ChatFile) => f?.id === q.get("id"))
      : null;
    if (!file) reject(404, "当前消息没有这份附件。");
    try {
      return await readChatFile(human, file, roomId, eventId, Number(offset));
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
      const { directory } = jobLocation(agent.client, roomId, eventId);
      const outputs = JSON.parse(
        await readFile(resolve(directory, "outputs.json"), "utf8"),
      ) as StoredOutput[];
      const output = outputs.find(
        (o) => o.reference === query.get("reference"),
      );
      if (!output) reject(404, "文件未回流或超过大小限制。");
      const offset = query.get("offset");
      if (!offset || !/^\d+$/.test(offset)) reject(400, "读取位置无效。");
      return await readStoredOutput(directory, output, Number(offset));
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
        body.background === true,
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
    const query = Object.fromEntries(new URL(event.req.url).searchParams);
    // A tool admission gets a single fresh identity, run and audience.
    // It cannot opt into the submission or observation fast paths.
    const authorize = query.audience === "1";
    const { room, roomId, eventId, agent, thread } = await observeSource(
      query,
      "status",
      !authorize && query.observe === "1",
      !authorize && query.submission === "1",
    );
    const job = await inspectHostRequest(agent.client, roomId, eventId);
    const operations = (await activeHostRequests()).filter(
      (op) => op.agentId === agent.id && op.roomId === roomId,
    );
    const active = operations.find((op) => op.eventId === eventId);
    const threadRootId =
      operations.length && !active
        ? job
          ? (job.threadRootId ?? thread)
          : (thread ?? (room.kind === "channel" ? eventId : null))
        : null;
    const outcome = await hostOutcome(agent.client, roomId, eventId);
    const own =
      active?.roomId === roomId &&
      active.eventId === eventId &&
      active.agentId === agent.id;
    const activity =
      own || job?.replyEventId
        ? await readHostActivity(agent.client, roomId, eventId)
        : null;
    const item = (await queueEntries()).findLast(
      (q) =>
        q.roomId === roomId && q.eventId === eventId && q.agentId === agent.id,
    );
    const finished = finishedStates.has(job?.state ?? "");
    const checking =
      !finished &&
      checkingAdmission(
        item,
        activity?.state,
        !!item && active?.queueId === item.id,
      );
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
    // The coordinator may continue an existing observation. Recheck any
    // change during a read before returning the receipt. Tools, dispatch,
    // controls and other status readers do not opt into this path.
    let verifiedRoom = room;
    if (
      (authorize || query.observe === "1" || query.submission === "1") &&
      !directoryIndex.observedTimeline(room)
    ) {
      const verified = await observeSource(query, "status");
      verifiedRoom = verified.room;
      if (agent !== verified.agent) reject(409, "成员身份已变更，请重新核对。");
    }
    return {
      ...(authorize ? { audience: await roomAudience(verifiedRoom) } : {}),
      agentUserId: agent.client.getSafeUserId(),
      // An old or incomplete receipt cannot rule out asynchronous questions.
      ...(job?.replyEventId &&
      activity?.runId === job.runId &&
      activity?.state === "completed" &&
      Array.isArray(activity.interactions)
        ? { hasInteractions: activity.interactions.length > 0 }
        : {}),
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
            ((!job && !item) ||
              op.voiceCall === (job?.voiceCall ?? item?.voiceCall)) &&
            (op.threadRootId === undefined || op.threadRootId === threadRootId),
        ),
      checkedAt: outcome?.checkedAt ?? null,
      error: outcome?.error ?? null,
      pendingPermissions,
      queueState: finished ? null : checking ? "queued" : (item?.state ?? null),
      ...(room.externalWorkScope && item && !finished && { queueId: item.id }),
      waitReason: queued ? item?.waitReason : undefined,
      queued,
    };
  });
  let pumping = false;
  let pumpAgain = false;
  const observeCapacity = watchHostCapacity(pump);
  function pump() {
    if (pumping) {
      pumpAgain = true;
      return;
    }
    pumping = true;
    void pumpHostQueue(agents, observeCapacity)
      .catch(() => {})
      .finally(() => {
        pumping = false;
        if (pumpAgain) {
          pumpAgain = false;
          pump();
        }
      });
  }
  if (!embedded) startHostStandby();
  setInterval(pump, 3000).unref();
  app.all("/api/**", () => reject(404, "接口不存在。"));
  if (!apiOnly) {
    const assets = staticMiddleware({ dir: directory, dotfiles: false });
    app.all("/**", (event) =>
      assets(event.req, () => new Response("Not found", { status: 404 })),
    );
  }

  if (embedded && parentPort) {
    const port = parentPort;
    const pending = new Map<string, AbortController>();
    port.on("message", async ({ id, path, body, cancel }) => {
      if (cancel) return pending.get(id)?.abort();
      const request = new AbortController();
      pending.set(id, request);
      try {
        const url = new URL(path, origin);
        if (url.origin !== origin || !url.pathname.startsWith("/api/"))
          throw Error("invalid_host_path");
        const result = await app.fetch(
          new Request(url, {
            method: body === undefined ? "GET" : "POST",
            headers: { host, origin, "content-type": "application/json" },
            ...(body === undefined ? {} : { body: JSON.stringify(body) }),
            signal: request.signal,
          }),
        );
        port.postMessage({
          id,
          status: result.status,
          pending: result.headers.get("x-matrix-membership-pending") === "1",
          seconds: Number(result.headers.get("retry-after")),
          ...(result.ok ? { value: await result.json() } : {}),
        });
      } catch {
        port.postMessage({ id, status: 503 });
      } finally {
        pending.delete(id);
      }
    });
    port.postMessage({ ready: true });
    return;
  }
  const server = serve(app, {
    hostname: "127.0.0.1",
    port: configuration.WEB_PORT,
    silent: true,
    gracefulShutdown: false,
    maxRequestBodySize: 24 * 1024 * 1024,
    trustProxy: false,
  });
  await server.ready();
  void prepareChatFiles().catch(() => {
    console.warn("暂存附件清理失败，使用附件时将重试。");
  });
  const closeExecution = superviseExecution();
  console.log(`聊天室已就绪：${origin}`);
  let closing = false;
  for (const signal of ["SIGINT", "SIGTERM"] as const)
    process.once(signal, () => {
      if (closing) return;
      closing = true;
      closeExecution();
      directoryIndex.close();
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
