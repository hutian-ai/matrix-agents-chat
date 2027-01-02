import type { ChatFile } from "./chat-files.js";
import { matrixTraffic } from "./matrix-traffic.js";
import { localRoot as root } from "../src/local-root.mjs";
import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { appendFileSync, watch } from "node:fs";
import { readExecution } from "./shared-execution.mjs";
import {
  lstat,
  mkdir,
  open,
  readFile,
  readdir,
  rename,
  rm,
} from "node:fs/promises";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { defineCommand, runMain } from "citty";
import lockfile from "proper-lockfile";
import { x } from "tinyexec";
import writeFileAtomic from "write-file-atomic";
import { type MatrixClient } from "matrix-js-sdk";
import { loadAgentProfiles, type AgentProfile } from "./agents.js";
import {
  HostRequestError,
  inspectHostRequest,
  jobLocation,
  runHostRequest,
  type HostResult,
  type HostContext,
} from "./execution-host.js";

const workerArgs = import.meta.filename.endsWith(".ts")
  ? ["--import", import.meta.resolve("tsx")]
  : [];
const directory = resolve(root, ".local/host-worker");
const execution = resolve(directory, "execution");
interface Operation {
  id: string;
  agentId: string;
  userId: string;
  deviceId: string | null;
  roomId: string;
  /** Absent on operations written before discussion-scoped queues. */
  threadRootId?: string | null;
  /** Retained after context is discarded, including on predecessor links. */
  voiceCall?: true;
  eventId: string;
  resumeOnly: boolean;
  queueId?: string;
  queueRevision?: string;
  context?: HostContext;
}
interface Outcome {
  operationId: string;
  checkedAt: number;
  result?: HostResult;
  error?: string;
}
interface Queued extends Operation {
  state:
    | "queued"
    | "paused"
    | "dispatching"
    | "dispatched"
    | "cancelled"
    | "inserting"
    | "inserted";
  insertion?: {
    targetEventId: string;
    runId: string;
    scope: string;
    commandId: string;
    startedAt: number;
    status: "pending" | "unknown" | "rejected" | "accepted";
  };
  revisedText?: string;
  revisedAttachments?: ChatFile[];
  // A disconnected editor must not let the unedited turn silently run.
  editLock?: { id: string; expires: number };
  manualPause?: boolean;
  createdAt: number;
  position?: number;
  predecessor?: Operation | undefined;
  waitReason?: NonNullable<HostResult["waitReason"]>;
  pauseAt?: number;
  retryAfter?: number;
  waitAttempts?: number;
  admission?: { scope: string; runId: string };
  capacity?: HostResult["capacity"];
}
const queueDirectory = resolve(directory, "queue");
const reorderFile = resolve(directory, "queue-reorder.json");
type QueuePosition = {
  text?: string;
  merged?: boolean;
  id: string;
  position: number;
  queueRevision: string;
  predecessor?: Operation | undefined;
};

// A move changes several predecessor links. Finish an interrupted move before
// allowing any other writer (including a worker claiming a turn) to proceed.
async function lockQueue() {
  const release = await lockfile.lock(directory, {
    retries: { retries: 35, minTimeout: 15, maxTimeout: 150 },
  });
  try {
    const pending = await readJson<QueuePosition[]>(reorderFile);
    if (pending) await applyPositions(pending);
    return release;
  } catch (error) {
    await release();
    throw error;
  }
}
const saveItem = (item: Queued) =>
  writeFileAtomic(
    resolve(queueDirectory, item.id + ".json"),
    JSON.stringify(item),
    { mode: 0o600 },
  );

async function applyPositions(positions: QueuePosition[]) {
  for (const {
    id,
    position,
    predecessor,
    queueRevision,
    text,
    merged,
  } of positions) {
    const item = await readJson<Queued>(resolve(queueDirectory, id + ".json"));
    if (
      merged &&
      item?.state === "cancelled" &&
      item.queueRevision === queueRevision
    )
      continue;
    if (
      !item ||
      item.id !== id ||
      (item.state !== "queued" &&
        !(item.state === "paused" && item.manualPause))
    )
      throw new HostRequestError("队列顺序未确认，请核对原消息。");
    if (merged) {
      item.state = "cancelled";
      delete item.context;
      delete item.revisedText;
      delete item.revisedAttachments;
    }
    if (text) item.revisedText = text;
    await saveItem({ ...item, position, predecessor, queueRevision });
  }
  await rm(reorderFile);
}

const positionOf = (item: Queued) => item.position ?? item.createdAt;

// A dispatched row is terminal and no longer contains the execution context.
// Still check the file identity on each pass. Never cache pending work, locks,
// cancellation, admission or a predecessor's actual execution outcome.
const dispatched = new Map<string, { version: string; row: Queued }>();
async function queueEntry(name: string) {
  const path = resolve(queueDirectory, name);
  const saved = dispatched.get(name);
  const file = await lstat(path, { bigint: true }).catch((error) => {
    if (error.code !== "ENOENT") throw error;
    return null;
  });
  if (!file) return null;
  const version = `${file.ino}:${file.ctimeNs}:${file.size}`;
  if (saved?.version === version) return { ...saved.row };
  const row = await readJson<Queued>(path);
  if (row?.state === "dispatched" && !row.context)
    dispatched.set(name, { version, row: { ...row } });
  else dispatched.delete(name);
  return row;
}

export async function queueEntries() {
  await mkdir(queueDirectory, { recursive: true, mode: 0o700 });
  const names = new Set(
    (await readdir(queueDirectory)).filter((n) =>
      /^[\da-f-]{36}\.json$/i.test(n),
    ),
  );
  for (const name of dispatched.keys())
    if (!names.has(name)) dispatched.delete(name);
  const entries = await Promise.all(Array.from(names, queueEntry));
  return entries
    .filter((q): q is Queued => q !== null)
    .sort((a, b) => positionOf(a) - positionOf(b));
}
export async function queuedHostRequests() {
  return (await queueEntries()).filter(
    (q) =>
      q.state === "queued" || q.state === "paused" || q.state === "inserting",
  );
}
type Conversation = Pick<
  Operation,
  "agentId" | "roomId" | "threadRootId" | "voiceCall"
>;
function sameConversation(a: Conversation, b: Conversation) {
  return (
    a.agentId === b.agentId &&
    a.roomId === b.roomId &&
    a.voiceCall === b.voiceCall &&
    (a.threadRootId ?? null) === (b.threadRootId ?? null)
  );
}

// Cancelling does not redact a Matrix event. An inserted message has already
// reached the active turn. Neither should enter a later automatic history
// window, even if the next message was enqueued after the cancellation.
function omittedInputs(entries: Queued[], item: Operation | Queued) {
  const promoted = item.queueRevision && "createdAt" in item ? item : undefined;
  return entries
    .filter(
      (q) =>
        sameConversation(q, item) &&
        ((!!q.revisedText && q.eventId !== item.eventId) ||
          q.state === "cancelled" ||
          q.state === "inserted" ||
          q.manualPause ||
          q.editLock ||
          (promoted &&
            q.createdAt < promoted.createdAt &&
            positionOf(q) > positionOf(promoted) &&
            ["queued", "paused", "inserting"].includes(q.state))),
    )
    .map((q) => q.eventId);
}

function predecessorOf(prior: Operation): Operation {
  return {
    id: prior.id,
    agentId: prior.agentId,
    userId: prior.userId,
    deviceId: prior.deviceId,
    roomId: prior.roomId,
    ...(prior.voiceCall && { voiceCall: prior.voiceCall }),
    ...(prior.threadRootId !== undefined
      ? { threadRootId: prior.threadRootId }
      : {}),
    eventId: prior.eventId,
    resumeOnly: prior.resumeOnly,
  };
}

// Only reorder unclaimed turns from one conversation. An admission retry
// already owns its frozen input and an uncertain insertion must stay a barrier.
export function movableQueue(entries: Queued[], item: Queued) {
  const rows = entries.filter(
    (q) =>
      sameConversation(q, item) &&
      (q.state === "queued" ||
        q.state === "paused" ||
        q.state === "inserting" ||
        (q.state === "dispatching" && q.waitReason)),
  );
  return rows.length > 1 &&
    rows.every(
      (q) =>
        q.state === "queued" &&
        !q.editLock &&
        !q.waitReason &&
        !q.resumeOnly &&
        q.context?.interactive &&
        !q.context.sessionCommand &&
        !q.context.deliveryKeyHash &&
        q.userId === item.userId &&
        q.deviceId === item.deviceId &&
        q.threadRootId !== undefined,
    )
    ? rows
    : [];
}

// Editing is a queue override. The original Matrix event and admission receipt
// remain immutable. A version and both neighbor identities fence stale windows.
export function revisionOf(q: Queued) {
  if (
    (q.state === "queued" || (q.state === "paused" && q.manualPause)) &&
    !q.waitReason &&
    !q.admission &&
    !q.resumeOnly &&
    !q.voiceCall &&
    q.context?.interactive &&
    !q.context.sessionCommand &&
    !q.context.deliveryKeyHash &&
    q.threadRootId !== undefined
  )
    return q.queueRevision ?? q.id;
}
export async function reviseQueuedRequest(
  agent: AgentProfile,
  input: {
    id: string;
    roomId: string;
    eventId: string;
    threadRootId: string | null;
    version: unknown;
    kind: "beginEdit" | "endEdit" | "edit" | "pause" | "up" | "down" | "merge";
    editId?: unknown;
    files?: ChatFile[];
    keepAttachmentIds?: string[] | undefined;
    uploads?: ChatFile[];
    earlier?: { id: string; eventId: string; version: string; text: string }[];

    text: unknown;
    original: string | null;
    otherId: unknown;
    otherEvent: unknown;
    otherVersion: unknown;
    otherText: string | null;
  },
) {
  const release = await lockQueue();
  try {
    const entries = await queueEntries();
    const item = entries.find((q) => q.id === input.id);
    const stale = () =>
      new HostRequestError("消息已改变或已开始执行，请刷新。");
    if (
      !item ||
      !sameRequest(item, agent.id, input.roomId, input.eventId) ||
      item.threadRootId !== input.threadRootId ||
      item.userId !== agent.client.getSafeUserId() ||
      item.deviceId !== agent.client.getDeviceId() ||
      !input.version ||
      revisionOf(item) !== input.version
    )
      throw stale();
    const queueRevision = randomUUID();
    if (item.editLock && item.editLock.expires <= Date.now()) {
      await expireEdit(item);
      throw stale();
    }
    if (
      input.kind === "beginEdit" ||
      input.kind === "endEdit" ||
      input.kind === "edit"
    ) {
      if (
        typeof input.editId !== "string" ||
        !/^[0-9a-f-]{36}$/i.test(input.editId)
      )
        throw stale();
      if (input.kind === "beginEdit") {
        if (
          !input.original ||
          (item.editLock && item.editLock.id !== input.editId)
        )
          throw stale();
        item.editLock = { id: input.editId, expires: Date.now() + 90_000 };
        await saveItem(item);
        return;
      }
      if (item.editLock?.id !== input.editId) throw stale();
      if (input.kind === "edit") {
        if (
          !input.original ||
          typeof input.text !== "string" ||
          !input.text.trim() ||
          input.text.length > 16000
        )
          throw stale();
        const current = item.revisedAttachments ?? input.files ?? [];
        const keep = input.keepAttachmentIds ?? current.map((f) => f.id);
        const remaining = keep.map((id) => {
          const file = current.find((f) => f.id === id);
          if (!file) throw stale();
          return file;
        });
        const files = [...remaining, ...(input.uploads ?? [])];
        if (
          files.length > 20 ||
          new Set(files.map((f) => f.id)).size !== files.length
        )
          throw stale();
        item.revisedText = input.text.trim();
        item.revisedAttachments = files;
      }
      delete item.editLock;
      await saveItem({ ...item, queueRevision });
      return;
    }
    if (item.editLock || item.manualPause) throw stale();
    if (input.kind === "pause") {
      await saveItem({
        ...item,
        state: "paused",
        manualPause: true,
        queueRevision,
      });
      return;
    }
    const rows = movableQueue(entries, item);
    const i = rows.indexOf(item);
    const j = i + (input.kind === "down" ? 1 : -1);
    const other = rows[j];
    if (
      i < 0 ||
      !other ||
      other.id !== input.otherId ||
      other.eventId !== input.otherEvent ||
      !input.otherVersion ||
      revisionOf(other) !== input.otherVersion
    )
      throw stale();
    let positions: QueuePosition[];
    if (input.kind === "merge") {
      if (
        !input.original ||
        !input.otherText ||
        !item.context?.sessionScopeVersion ||
        item.context.sessionScopeVersion !== other.context?.sessionScopeVersion
      )
        throw stale();
      const earlier = input.earlier ?? [];
      if (earlier.length > 18 || earlier.length > j) throw stale();
      const originals = [
        ...earlier.map((r) => r.text),
        input.otherText,
        input.original,
      ];
      const run = rows.slice(j - earlier.length, i + 1);
      const text = run
        .map((row, k) => {
          const reference = earlier[k];
          if (
            (reference &&
              (reference.id !== row.id ||
                reference.eventId !== row.eventId ||
                reference.version !== revisionOf(row))) ||
            row.context?.sessionScopeVersion !==
              item.context?.sessionScopeVersion ||
            row.revisedAttachments?.length ||
            !originals[k]
          )
            throw stale();
          return row.revisedText ?? originals[k];
        })
        .join("\n\n");
      if (text.length > 16000) throw new HostRequestError("合并后文字太长。");
      // The complete run is verified before one journal write. A cancelled
      // predecessor is followed through to the first row, preserving order.
      positions = run.map((row, k) => ({
        id: row.id,
        queueRevision,
        position: positionOf(row),
        predecessor: row.predecessor,
        ...(k === 0 ? { text } : { merged: true }),
      }));
    } else {
      const start = Math.min(i, j);
      const ordered = rows.slice(start, start + 3);
      const first = ordered[0]!;
      ordered[0] = ordered[1]!;
      ordered[1] = first;
      positions = ordered.map((q, k) => ({
        id: q.id,
        queueRevision,
        position: positionOf(rows[start + k]!),
        predecessor: k ? predecessorOf(ordered[k - 1]!) : first.predecessor,
      }));
    }
    await writeFileAtomic(reorderFile, JSON.stringify(positions), {
      mode: 0o600,
    });
    await applyPositions(positions);
  } finally {
    await release();
  }
}
export async function moveQueuedRequest(
  agent: AgentProfile,
  input: {
    id: string;
    headId: string;
    roomId: string;
    eventId: string;
    threadRootId: string | null;
  },
) {
  const release = await lockQueue();
  try {
    const entries = await queueEntries();
    const item = entries.find((q) => q.id === input.id);
    if (
      !item ||
      !sameRequest(item, agent.id, input.roomId, input.eventId) ||
      item.threadRootId !== input.threadRootId ||
      item.userId !== agent.client.getSafeUserId() ||
      item.deviceId !== agent.client.getDeviceId()
    )
      throw new HostRequestError("排队项已改变，请刷新。");
    const rows = movableQueue(entries, item);
    const head = rows[0];
    const index = rows.indexOf(item);
    if (!head || head.id !== input.headId || index < 1)
      throw new HostRequestError("队首已改变，请刷新。");

    // Rotate existing slots to leave other conversations undisturbed. The
    // first unchanged successor must also follow its new immediate predecessor.
    const ordered = rows.slice(0, index + 2);
    ordered.splice(index, 1);
    ordered.unshift(item);
    const queueRevision = randomUUID();
    const positions = ordered.map((q, i) => ({
      id: q.id,
      queueRevision,
      position: positionOf(rows[i]!),
      predecessor: i === 0 ? head.predecessor : predecessorOf(ordered[i - 1]!),
    }));
    await writeFileAtomic(reorderFile, JSON.stringify(positions), {
      mode: 0o600,
    });
    await applyPositions(positions);
  } finally {
    await release();
  }
}

function sameRequest(
  item: Operation,
  agentId: string,
  roomId: string,
  eventId: string,
) {
  return (
    item.agentId === agentId &&
    item.roomId === roomId &&
    item.eventId === eventId
  );
}
export async function hostQueueState(
  agentId: string,
  roomId: string,
  eventId: string,
) {
  return (
    (await queueEntries()).findLast((q) =>
      sameRequest(q, agentId, roomId, eventId),
    )?.state ?? null
  );
}

// Reserve the original row before publishing a command. The worker's dispatch
// claim, removal and a second browser all compete under this same lock.
export async function insertQueuedRequest(
  agent: AgentProfile,
  input: {
    id: string;
    roomId: string;
    eventId: string;
    threadRootId: string | null;
    targetEventId: string;
    runId: string;
    insertionScope: string;
    text: string;
  },
) {
  const { sendHostControl } = await import("./host-activity.js");
  const release = await lockQueue();
  try {
    const item = await readJson<Queued>(
      resolve(queueDirectory, input.id + ".json"),
    );
    if (
      !item ||
      item.id !== input.id ||
      !sameRequest(item, agent.id, input.roomId, input.eventId) ||
      item.threadRootId !== input.threadRootId ||
      item.userId !== agent.client.getSafeUserId() ||
      item.deviceId !== agent.client.getDeviceId()
    )
      throw new HostRequestError("排队项已改变，请刷新。");
    if (
      item.insertion?.runId === input.runId &&
      item.insertion.targetEventId === input.targetEventId &&
      (item.state === "inserted" || item.state === "inserting")
    )
      return;
    const session = sessionDirectory(item);
    const active = await lockedOperation(session, session);
    if (
      item.state !== "queued" ||
      item.waitReason ||
      item.editLock ||
      item.revisedText ||
      item.resumeOnly ||
      !item.context?.interactive ||
      item.context.sessionCommand ||
      item.context.deliveryKeyHash ||
      !active ||
      !sameConversation(active, item) ||
      active.context?.sessionCommand ||
      active.context?.sessionGoal !== item.context.sessionGoal ||
      !input.insertionScope ||
      item.context.sessionScopeVersion !== input.insertionScope ||
      active.context?.sessionScopeVersion !== input.insertionScope ||
      active.userId !== item.userId ||
      active.deviceId !== item.deviceId ||
      active.eventId !== input.targetEventId ||
      active.eventId === item.eventId ||
      (await inspectHostRequest(agent.client, item.roomId, item.eventId))
    )
      throw new HostRequestError("排队项或当前工作已改变，请刷新。");
    const commandId = randomUUID();
    const { scope } = jobLocation(agent.client, item.roomId, active.eventId);
    await sendHostControl(
      agent.client,
      item.roomId,
      active.eventId,
      {
        id: commandId,
        runId: input.runId,
        kind: "steer",
        queueId: item.id,
        text: input.text,
      },
      async () => {
        item.state = "inserting";
        item.insertion = {
          commandId,
          scope,
          targetEventId: active.eventId,
          runId: input.runId,
          startedAt: Date.now(),
          status: "pending",
        };
        await saveItem(item);
      },
    );
  } finally {
    await release();
  }
}

// The control file acknowledges submission only. A native receipt decides
// whether the message has been consumed, even after the web host restarts.
async function reconcileInsertion(item: Queued) {
  const insert = item.insertion;
  if (!insert || item.state !== "inserting") return;
  const folder = resolve(root, ".local/agent-host", insert.scope);
  const activity = await readJson<{
    runId: string;
    commands: { id: string; kind: string; status: string; result?: string }[];
  }>(resolve(folder, "activity.json"));
  const receipt =
    activity?.runId === insert.runId
      ? activity.commands.find(
          (c) => c.id === insert.commandId && c.kind === "steer",
        )
      : undefined;
  if (receipt?.status === "confirmed" && receipt.result === "accepted") {
    item.state = "inserted";
    insert.status = "accepted";
    delete item.context;
  } else if (receipt?.status === "confirmed" && receipt.result === "rejected") {
    item.state = "queued";
    insert.status = "rejected";
  } else {
    const session = sessionDirectory(item);
    const active = await lockedOperation(session, session);
    if (
      !receipt &&
      active?.eventId === insert.targetEventId &&
      Date.now() - insert.startedAt < 35_000
    )
      return;
    // A late command can be withdrawn only if the runtime hasn't claimed
    // the file. Never automatically replay an ambiguous delivery.
    const path = resolve(folder, "commands", insert.commandId + ".json");
    let withdrawn = false;
    if (!receipt) {
      try {
        await rename(path, path + ".expired");
        withdrawn = true;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        // Crash before command publication or after its withdrawal. The queue
        // lock excludes a writer and the rename precedes every native send.
        withdrawn = !(await readJson(path + ".claimed"));
      }
    }
    if (withdrawn) {
      item.state = "queued";
      insert.status = "rejected";
    } else {
      if (insert.status === "unknown") return;
      insert.status = "unknown";
    }
  }
  await saveItem(item);
}

// A retry consumes its previous ticket before rechecking grants. Only a
// newly published ticket proves that this particular attempt was refused.
async function admissionStamp(folder: string) {
  const file = resolve(folder, "waiting-admission.json");
  const info = await lstat(file, { bigint: true }).catch((error) => {
    if (error.code !== "ENOENT") throw error;
  });
  if (!info) return null;
  if (!info.isFile() || info.nlink !== 1n) return undefined;
  return `${info.dev}:${info.ino}:${info.ctimeNs}`;
}

// The controller can exit after durably publishing non-admission but
// before replying to the worker. A missing reply alone is never retryable.
async function recoverAdmission(
  agent: MatrixClient,
  item: Queued,
  before: string | null,
): Promise<HostResult | undefined> {
  const { directory: folder, scope } = jobLocation(
    agent,
    item.roomId,
    item.eventId,
  );
  const stamp = await admissionStamp(folder);
  if (!stamp || stamp === before || item.resumeOnly) return;
  const record = (name: string) =>
    readJson<Record<string, unknown>>(resolve(folder, name + ".json"));
  const [job, owner, receipt, waiting, args] = await Promise.all([
    record("job"),
    record("execution-owner"),
    record("execution-receipt"),
    record("waiting-admission"),
    readJson<string[]>(resolve(folder, "admission-args.json")),
  ]);
  if (!job || !owner || !receipt || !waiting || !Array.isArray(args)) return;
  const { runId, provider, nodeId, clientId, endpoint, reason, materials } =
    waiting;
  if (
    (reason !== "session_busy" &&
      reason !== "device_busy" &&
      !(reason === "device_offline" && before !== null)) ||
    typeof runId !== "string" ||
    !runId ||
    ![provider, nodeId, clientId, endpoint].every(
      (v) => typeof v === "string" && v,
    ) ||
    job.version !== 1 ||
    job.scope !== scope ||
    job.runId !== runId ||
    job.roomId !== item.roomId ||
    job.voiceCall !== item.voiceCall ||
    job.agentDeviceId !== agent.getDeviceId() ||
    job.interactive !== true ||
    job.deliveryError ||
    job.skipped ||
    job.replyEventId ||
    (item.admission &&
      (item.admission.scope !== scope || item.admission.runId !== runId)) ||
    job.provider !== provider ||
    job.nodeId !== nodeId ||
    job.networkId !== clientId ||
    owner.clientId !== clientId ||
    owner.endpoint !== endpoint ||
    receipt.version !== 1 ||
    receipt.runId !== runId ||
    receipt.clientId !== clientId ||
    receipt.nodeId !== nodeId ||
    !Array.isArray(materials) ||
    materials.length > 20
  )
    return;
  const option = (key: string) => {
    const index = args.indexOf(key);
    return index < 0 ? undefined : args[index + 1];
  };
  const sessionKey = option("--session-key");
  if (
    !sessionKey ||
    option("--run-id") !== runId ||
    option("--node-id") !== nodeId ||
    option("--provider") !== provider ||
    option("--interaction-dir") !== folder ||
    option("--receipt") !== resolve(folder, "execution-receipt.json") ||
    option("--files-manifest") !==
      (materials.length
        ? resolve(folder, "input-files", "manifest.json")
        : undefined)
  )
    return;
  // Compare the exact receipt projection used by runExecution on a retry.
  const input = waiting.input as Record<string, unknown> | undefined;
  if (
    !input ||
    input.provider !== provider ||
    input.runId !== runId ||
    typeof input.prompt !== "string" ||
    !input.prompt ||
    typeof input.sessionKey !== "string" ||
    !input.sessionKey.startsWith(sessionKey + ":")
  )
    return;
  for (const [index, material] of materials.entries()) {
    const slot = await lstat(resolve(folder, "input-files", String(index)));
    if (!slot.isFile() || slot.nlink !== 1 || slot.size !== material?.size)
      return;
  }
  const { prompt, model, config, tools } = input;
  if (
    JSON.stringify(receipt.input) !==
      JSON.stringify({
        provider,
        runId,
        prompt,
        ...(model ? { model } : {}),
        ...(config ? { config } : {}),
        ...(tools ? { tools } : {}),
      }) ||
    (await admissionStamp(folder)) !== stamp
  )
    return;
  return { state: "queued", runId, waitReason: reason };
}

async function discardAdmission(item: Queued) {
  // Address the original job even if the member subsequently signs out.
  const admission = item.admission;
  if (!admission || !/^[a-f0-9]{64}$/.test(admission.scope)) return;
  const folder = resolve(root, ".local/agent-host", admission.scope);
  const job = await readJson<{
    scope: string;
    runId: string;
    voiceCall?: true;
  }>(resolve(folder, "job.json"));
  if (
    job?.scope !== admission.scope ||
    job.runId !== admission.runId ||
    job.voiceCall !== item.voiceCall
  )
    return;
  const waiting = resolve(folder, "waiting-admission.json");
  const saved = await readJson<{ runId: string }>(waiting);
  if (saved && saved.runId !== job.runId) return;
  // Only a cancelled queue entry (never an active worker) can repeat the
  // cleanup after a partial failure. A running controller consumes its ticket.
  if (saved) await rm(waiting);
  else if (item.state !== "cancelled") return;
  await rm(resolve(folder, "input-files"), { recursive: true, force: true });
}

export async function changeQueuedRequest(
  id: string,
  roomId: string,
  action: "cancel" | "start",
) {
  const release = await lockQueue();
  try {
    const item = await readJson<Queued>(resolve(queueDirectory, id + ".json"));
    if (
      item?.roomId === roomId &&
      action === "cancel" &&
      item.state === "cancelled"
    )
      return discardAdmission(item);
    if (
      !item ||
      item.roomId !== roomId ||
      item.editLock ||
      !(action === "start"
        ? item.state === "paused"
        : ["queued", "paused"].includes(item.state) ||
          (item.state === "inserting" && item.insertion?.status === "unknown"))
    )
      throw new HostRequestError("排队项已改变，请刷新。");
    item.state = action === "cancel" ? "cancelled" : "queued";
    if (action === "start") {
      if (!item.waitReason && !item.manualPause) delete item.predecessor;
      if (item.manualPause) {
        delete item.manualPause;
        item.queueRevision = randomUUID();
      }
      delete item.pauseAt;
      delete item.waitAttempts;
      delete item.retryAfter;
    } else {
      delete item.context;
      delete item.revisedAttachments;
    }
    await saveItem(item);
    if (action === "cancel") await discardAdmission(item);
  } finally {
    await release();
  }
}

async function expireEdit(item: Queued) {
  delete item.editLock;
  item.state = "paused";
  item.manualPause = true;
  item.queueRevision = randomUUID();
  await saveItem(item);
}

function expired(item: Queued) {
  return (
    item.state === "queued" &&
    item.pauseAt !== undefined &&
    Date.now() >= item.pauseAt
  );
}

type Capacity = {
  checking: Set<string>;
  available: Set<string>;
  claim: (node: string) => void;
};

function capacityNode(item: Queued) {
  return item.waitReason === "device_busy" ? item.context?.nodeId : undefined;
}

function ready(
  item: Queued,
  entries: Queued[],
  running: Operation[],
  capacity?: Capacity,
) {
  if (item.editLock) return false;
  const node = capacityNode(item);
  if (node && item.state === "queued" && capacity?.checking.has(node))
    return false;
  return (
    ((item.retryAfter ?? 0) <= Date.now() ||
      (item.state === "queued" && !!node && capacity?.available.has(node))) &&
    (item.state === "queued" ||
      item.state === "dispatching" ||
      (item.state === "paused" &&
        !item.manualPause &&
        !item.waitReason &&
        entries.some(
          (q) =>
            q.id === item.predecessor?.id &&
            (q.state === "cancelled" || q.state === "inserted"),
        ))) &&
    !running.some(
      (op) =>
        sameConversation(op, item) ||
        (op.agentId === item.agentId &&
          op.roomId === item.roomId &&
          op.voiceCall === item.voiceCall &&
          (op.threadRootId === undefined || item.threadRootId === undefined)),
    )
  );
}

// A worker stays "dispatching" for the whole turn. Serialize only the
// gap between selecting a busy retry and the device accepting or refusing it.
// An abandoned worker cannot hold the node: it must still own its session.
async function checkingSlots(entries: Queued[], running: Operation[]) {
  const checking = new Set<string>();
  const active = new Set(running.map((op) => op.queueId));
  for (const item of entries) {
    const node = capacityNode(item);
    if (!node || item.state !== "dispatching" || !active.has(item.id)) continue;
    const ticket = item.admission;
    if (ticket && /^[a-f0-9]{64}$/.test(ticket.scope)) {
      const activity = await readJson<{ runId: string; state: string }>(
        resolve(root, ".local/agent-host", ticket.scope, "activity.json"),
      ).catch(() => null);
      if (activity?.runId === ticket.runId && activity.state === "running")
        continue;
    }
    checking.add(node);
  }
  return checking;
}

// Treat availability as one hint for a serialized pump, never as a grant.
// Only the selected row may consume it under the ordinary queue lock.
export function watchHostCapacity(pump: () => void) {
  // One long poll per node replaces busy retries from each queued worker.
  // The device answers within 3s (RPC deadline 5.5s). A stalled read must
  // not suppress the persisted retry, even if the owner never disconnects.
  const freshnessMs = 6500;
  const waiting = new Map<
    string,
    { available: boolean; freshUntil: number; recheckAt: number }
  >();
  async function wait(nodeId: string) {
    if (waiting.has(nodeId)) return;
    const now = performance.now();
    const token = {
      available: false,
      freshUntil: now + freshnessMs,
      // Revalidate through ordinary admission even if a peer keeps
      // reporting busy indefinitely. Only one worker can win this check.
      recheckAt: now + 90_000,
    };
    waiting.set(nodeId, token);
    try {
      while (waiting.get(nodeId) === token) {
        const hint = await readExecution({
          kind: "waitForExecutionSlot",
          nodeId,
        });
        if (waiting.get(nodeId) !== token) return;
        if (hint.available) {
          token.available = true;
          pump();
          return;
        }
        token.freshUntil = performance.now() + freshnessMs;
      }
    } catch {
      // Let the next pass fall back to the durable deadline. Deleting here
      // would mistake an unsupported device for a newly watched one.
      token.freshUntil = 0;
    }
  }
  void mkdir(queueDirectory, { recursive: true, mode: 0o700 })
    .then(() => {
      const watcher = watch(
        queueDirectory,
        { persistent: false },
        (_, name) => {
          if (name && /^[\da-f-]{36}\.json$/i.test(name))
            void queueEntry(name)
              .then((row) => {
                if (row?.state === "queued" && capacityNode(row)) pump();
              })
              .catch(() => {});
        },
      );
      watcher.on("error", () => watcher.close());
    })
    .catch(() => {});
  return async (pending: Queued[], running: Operation[]): Promise<Capacity> => {
    const checking = await checkingSlots(pending, running);
    const nodes = new Set<string>();
    const available = new Set<string>();
    for (const q of pending) {
      const node = capacityNode(q);
      if (node && q.state === "queued" && !checking.has(node)) nodes.add(node);
    }
    const now = performance.now();
    for (const node of waiting.keys())
      if (!nodes.has(node)) waiting.delete(node);
    for (const node of nodes) {
      const token = waiting.get(node);
      if (!token) {
        // A previous slot was consumed. Its siblings may already be overdue.
        // Wait for the new read before letting another worker try admission.
        checking.add(node);
        void wait(node);
      } else if (token.available) {
        available.add(node);
        waiting.delete(node);
      } else if (now < token.freshUntil && now < token.recheckAt) {
        checking.add(node);
      } else waiting.delete(node);
    }
    return { checking, available, claim: (node) => waiting.delete(node) };
  };
}

// Skip only explicit user holds. Rotate the first ready turn past them in
// the same journal as a manual move. When the held turn resumes it follows
// the *actual* last predecessor, even if Matrix timestamps run the other way.
async function advancePastHolds(entries: Queued[], item: Queued) {
  if (
    item.state !== "queued" ||
    !item.predecessor ||
    !item.context?.interactive
  )
    return true;
  const lane = entries.filter(
    (row) =>
      sameConversation(item, row) &&
      ["queued", "paused", "dispatching", "inserting"].includes(row.state),
  );
  const i = lane.indexOf(item);
  if (i < 1) return true;
  const held = lane.slice(0, i);
  if (!held.some((row) => row.manualPause)) return true;
  if (
    held.some(
      (row) =>
        row.state !== "paused" ||
        !row.manualPause ||
        row.waitReason ||
        row.admission,
    )
  )
    return false;
  const next = lane[i + 1];
  const ordered = [item, ...held, ...(next ? [next] : [])];
  if (
    ordered.some(
      (row) =>
        row.userId !== item.userId ||
        row.deviceId !== item.deviceId ||
        row.threadRootId === undefined ||
        (row.state !== "queued" && row.state !== "paused"),
    )
  )
    return false;
  const positions = ordered.map((row, k): QueuePosition => ({
    id: row.id,
    queueRevision: row.editLock ? (row.queueRevision ?? row.id) : randomUUID(),
    position: positionOf(lane[k]!),
    predecessor: k ? predecessorOf(ordered[k - 1]!) : held[0]!.predecessor,
  }));
  await writeFileAtomic(reorderFile, JSON.stringify(positions), {
    mode: 0o600,
  });
  await applyPositions(positions);
  for (const [k, row] of ordered.entries()) Object.assign(row, positions[k]);
  return true;
}

export async function pumpHostQueue(
  registered?: readonly AgentProfile[],
  observe?: ReturnType<typeof watchHostCapacity>,
) {
  // Older workers own an exclusive connection until their original run ends.
  if (await legacyHostRequest()) return;
  // This first read is only a hint. Recheck under the queue lock before dispatch.
  // Never do Matrix identity lookups while holding that lock.
  const [pending, running] = await Promise.all([
    queueEntries(),
    activeHostRequests(),
  ]);
  const capacity = await observe?.(pending, running);
  const work = pending.some(
    (item) =>
      (item.editLock && item.editLock.expires <= Date.now()) ||
      expired(item) ||
      ready(item, pending, running, capacity),
  );
  const inserting = pending.filter((item) => item.state === "inserting");
  if (!work && !inserting.length) return;
  const profiles = work ? (registered ?? (await loadAgentProfiles())) : [];
  const release = await lockQueue();
  let selected: Operation | undefined;
  try {
    for (const { id } of inserting) {
      // An unreadable receipt must not block dispatch to other conversations.
      const item = await readJson<Queued>(
        resolve(queueDirectory, id + ".json"),
      );
      if (item?.state === "inserting")
        await reconcileInsertion(item).catch(() => {});
    }
    if (!work) return;
    const entries = await queueEntries();
    for (const item of entries) {
      // Check the persisted deadline before dispatch, including after sleep
      // or a host restart. Never pause a worker which has claimed its turn.
      if (item.editLock && item.editLock.expires <= Date.now()) {
        await expireEdit(item);
        continue;
      }
      if (expired(item)) {
        item.state = "paused";
        delete item.retryAfter;
        await saveItem(item);
        continue;
      }
      if (!ready(item, entries, running, capacity)) continue;
      const agent = profiles.find(
        (a) =>
          a.id === item.agentId &&
          a.client.getSafeUserId() === item.userId &&
          a.client.getDeviceId() === item.deviceId,
      );
      if (!agent || !(await advancePastHolds(entries, item))) continue;
      let previous = item.predecessor;
      let blocked = false;
      const visited = new Set<string>();
      while (previous) {
        const pred =
          entries.find((q) => q.id === previous!.id) ??
          entries.find((q) =>
            sameRequest(
              q,
              previous!.agentId,
              previous!.roomId,
              previous!.eventId,
            ),
          );
        if (!pred) break;
        if (visited.has(pred.id)) {
          blocked = true;
          break;
        }
        visited.add(pred.id);
        if (pred.state !== "cancelled" && pred.state !== "inserted") {
          blocked = pred.state !== "dispatched";
          break;
        }
        previous = pred.predecessor;
      }
      if (blocked) continue;
      let context = item.context;
      if (previous) {
        const previousJob = await inspectHostRequest(
          agent.client,
          previous.roomId,
          previous.eventId,
        );
        const outcome = previousJob?.replyEventId
          ? { result: previousJob }
          : await hostOutcome(agent.client, previous.roomId, previous.eventId);
        if (!["replied", "skipped"].includes(outcome?.result?.state ?? "")) {
          item.state = "paused";
          await saveItem(item);
          continue;
        }
        if (outcome?.result?.replyEventId)
          context = {
            ...context,
            continuationReplyId: outcome.result.replyEventId,
          };
      }
      const deferred = omittedInputs(entries, item);
      if (item.queueRevision || deferred.length) {
        // Matrix still has send order. A promoted turn must not receive the
        // skipped turns as history. Its successor can follow a later input.
        const prior =
          item.queueRevision && entries.find((q) => q.id === previous?.id);
        context = {
          ...context,
          queueOrder: {
            ...(item.revisedText ? { text: item.revisedText } : {}),
            ...(item.revisedAttachments
              ? { attachments: item.revisedAttachments }
              : {}),
            ...(prior && prior.createdAt > item.createdAt
              ? { laterPredecessor: prior.eventId }
              : {}),
            deferred,
          },
        };
      }
      if (item.state === "paused") {
        item.state = "queued";
        await saveItem(item);
      }
      // A scheduled retry can win a race with a pending notification.
      // Invalidate the outstanding read before this worker can take a slot.
      const node = capacityNode(item);
      if (node) capacity?.claim(node);
      if (item.retryAfter && node && capacity?.available.has(node)) {
        // The worker rechecks the durable deadline and the queue revision.
        delete item.retryAfter;
        await saveItem(item);
      }
      selected = {
        id: randomUUID(),
        agentId: item.agentId,
        roomId: item.roomId,
        ...(item.voiceCall && { voiceCall: item.voiceCall }),
        ...(item.threadRootId !== undefined
          ? { threadRootId: item.threadRootId }
          : {}),
        eventId: item.eventId,
        userId: item.userId,
        deviceId: item.deviceId,
        resumeOnly: item.resumeOnly,
        queueId: item.id,
        ...(item.queueRevision ? { queueRevision: item.queueRevision } : {}),
        ...(context ? { context } : {}),
      };
      break;
    }
  } finally {
    await release();
  }
  if (selected) await startWorker(selected);
}

async function readJson<T>(file: string): Promise<T | null> {
  try {
    return JSON.parse(await readFile(file, "utf8"));
  } catch (error) {
    if (
      error &&
      typeof error === "object" &&
      "code" in error &&
      error.code === "ENOENT"
    )
      return null;
    throw error;
  }
}

function sessionDirectory({
  agentId,
  roomId,
  threadRootId,
  voiceCall,
}: Conversation) {
  // Keep existing root and discussion lock names. An object can't collide
  // with a discussion's Matrix event id.
  const scope = [
    agentId,
    roomId,
    ...(threadRootId ? [threadRootId] : []),
    ...(voiceCall ? [{ voiceCall }] : []),
  ];
  const key = createHash("sha256").update(JSON.stringify(scope)).digest("hex");
  return resolve(execution, key);
}

async function lockedOperation(lock: string, folder: string) {
  try {
    if (await lockfile.check(lock))
      return readJson<Operation>(resolve(folder, "active.json"));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
  return null;
}

export function legacyHostRequest() {
  return lockedOperation(execution, directory);
}

export async function activeHostRequests() {
  await mkdir(execution, { recursive: true, mode: 0o700 });
  const locks = (await readdir(execution)).filter((name) =>
    /^[0-9a-f]{64}\.lock$/.test(name),
  );
  const active = await Promise.all([
    lockedOperation(execution, directory),
    ...locks.map((name) => {
      const path = resolve(execution, name.slice(0, -5));
      return lockedOperation(path, path);
    }),
  ]);
  return active.filter((op): op is Operation => op !== null);
}

export async function activeHostRequest() {
  return (await activeHostRequests())[0] ?? null;
}

export async function hostOutcome(
  agent: MatrixClient,
  roomId: string,
  eventId: string,
) {
  const folder = jobLocation(agent, roomId, eventId).directory;
  const outcome = await readJson<Outcome>(resolve(folder, "observation.json"));
  // Explain legacy cancellations from the original activity, without rewriting the receipt.
  if (outcome?.result?.state === "cancelled" && !outcome.result.reason) {
    const activity = await readJson<{
      runId: string;
      interactions?: { decision?: unknown }[];
    }>(resolve(folder, "activity.json"));
    if (
      activity?.runId === outcome.result.runId &&
      activity.interactions?.some((request) => request.decision === "deny")
    ) {
      return {
        ...outcome,
        result: {
          ...outcome.result,
          reason: "原生权限请求被拒绝，本轮已取消；未放宽原有审批策略。",
        },
      };
    }
  }
  return outcome;
}

/** 网页只启动独立宿主，不持有 设备执行连接；进程日志与结果均直接落到私有文件。 */
export async function launchHostRequest(
  agent: AgentProfile,
  roomId: string,
  eventId: string,
  resumeOnly: boolean,
  context?: HostContext,
  threadRootId?: string | null,
) {
  await mkdir(execution, { recursive: true, mode: 0o700 });
  const scope = {
    agentId: agent.id,
    roomId,
    userId: agent.client.getSafeUserId(),
    deviceId: agent.client.getDeviceId(),
    ...(threadRootId !== undefined ? { threadRootId } : {}),
    ...(context?.voiceCall && { voiceCall: context.voiceCall }),
  };
  const sameMember = (op: Operation) =>
    op.agentId === scope.agentId &&
    op.roomId === roomId &&
    op.voiceCall === scope.voiceCall &&
    op.userId === scope.userId &&
    op.deviceId === scope.deviceId;
  // A retry cannot reclassify an event to bypass its original queue.
  const registered = (op: Operation) => {
    if (!sameRequest(op, agent.id, roomId, eventId)) return false;
    if (op.voiceCall !== scope.voiceCall)
      throw new HostRequestError("这条消息已按其他会话方式受理，未重新派发。");
    return true;
  };
  const legacyRoots = new Map<string, string | null | undefined>();
  let release: (() => Promise<void>) | undefined;
  try {
    let pending: Queued[], running: Operation[], lastCreatedAt: number;
    let entries: Queued[];
    for (;;) {
      release = await lockQueue();
      let operations: Operation[];
      [operations, entries] = await Promise.all([
        activeHostRequests(),
        queueEntries(),
      ]);
      if (operations.some(registered)) return;
      lastCreatedAt = entries.length ? positionOf(entries.at(-1)!) : 0;
      const existing = entries.findLast(registered);
      if (existing && (!resumeOnly || existing.state !== "dispatched")) return;
      pending = entries.filter(
        (q) =>
          sameMember(q) &&
          ["queued", "paused", "dispatching", "inserting"].includes(q.state),
      );
      running = operations.filter(sameMember);
      const legacy = new Set(
        [...pending, ...running]
          .filter(
            (op) =>
              op.threadRootId === undefined && !legacyRoots.has(op.eventId),
          )
          .map((op) => op.eventId),
      );
      if (threadRootId === undefined || !legacy.size) break;
      // Native reads may take time. Reacquire and recheck queue state afterwards.
      await release();
      release = undefined;
      const { readExecutionThread } = await import("../src/message.js");
      await Promise.all(
        [...legacy].map(async (id) => {
          legacyRoots.set(
            id,
            await readExecutionThread(agent.client, roomId, id),
          );
        }),
      );
    }
    const matches = (op: Operation) =>
      (op.threadRootId ?? legacyRoots.get(op.eventId) ?? null) ===
      (threadRootId ?? null);
    const active = running.find(matches);
    const operation: Operation = {
      id: randomUUID(),
      ...scope,
      eventId,
      resumeOnly,
      ...(context ? { context } : {}),
    };
    if (context?.interactive && !resumeOnly) {
      const prior = pending.findLast(matches) ?? active;
      const predecessor = prior && predecessorOf(prior);
      await saveItem({
        ...operation,
        ...(context.holdQueue
          ? { state: "paused" as const, manualPause: true }
          : { state: "queued" as const }),
        createdAt: Math.max(Date.now(), lastCreatedAt + 1),
        predecessor,
      });
      return;
    }
    if (active)
      throw new HostRequestError("助手正在处理另一条消息，请等待原任务结束。");
    if (!resumeOnly) {
      const deferred = omittedInputs(entries, operation);
      if (deferred.length)
        operation.context = { ...operation.context, queueOrder: { deferred } };
    }
    await startWorker(operation);
  } finally {
    await release?.();
  }
}

// Preload only the code. No identity, room, lock or request is held while
// waiting. An assigned worker remains detached and processes exactly one id.
function spawnWorker() {
  const child = fork(import.meta.filename, ["--standby"], {
    cwd: root,
    execArgv: workerArgs,
    detached: true,
    stdio: ["ignore", "ignore", "ignore", "ipc"],
  });
  child.unref();
  child.channel?.unref();
  return child;
}

let idle: ReturnType<typeof spawnWorker> | undefined;
let expiry: NodeJS.Timeout | undefined;
let keepStandby = false;

// A dedicated chat server preloads at most one unassigned process. Embedded
// hosts keep their on-demand expiry, so each tenant need not reserve a process.
export function startHostStandby() {
  keepStandby = true;
  prepareHostWorker();
}

export function prepareHostWorker() {
  if (idle?.connected) {
    expiry?.refresh();
    return;
  }
  try {
    const child = spawnWorker();
    idle = child;
    const forget = () => {
      if (idle !== child) return;
      idle = undefined;
      clearTimeout(expiry);
    };
    child.once("error", forget);
    child.once("exit", forget);
    if (keepStandby) return;
    expiry = setTimeout(() => {
      if (idle !== child) return;
      forget();
      if (child.connected) child.disconnect();
    }, 60_000).unref();
  } catch {
    // An unavailable preload leaves the normal launch path intact.
  }
}

async function launchWorker(operation: Operation) {
  if (operation.context?.interactive && idle?.connected) {
    const child = idle;
    idle = undefined;
    clearTimeout(expiry);
    let failed = false;
    child.once("error", () => {
      failed = true;
    });
    child.send(operation.id, (error) => {
      if (error) failed = true;
    });
    if (keepStandby) setImmediate(prepareHostWorker).unref();
    // After handing off an id, never start a replacement on an uncertain result.
    return () => failed || child.exitCode !== null || child.signalCode !== null;
  }

  if (keepStandby && operation.context?.interactive) prepareHostWorker();
  const log = await open(resolve(directory, `${operation.id}.log`), "a", 0o600);
  try {
    const child = x(
      process.execPath,
      [...workerArgs, import.meta.filename, "--operation", operation.id],
      {
        persist: true,
        nodeOptions: { cwd: root, stdio: ["ignore", log.fd, log.fd] },
      },
    );
    child.process?.unref();
    return () =>
      child.exitCode !== undefined || child.process?.exitCode !== null;
  } finally {
    await log.close();
  }
}

async function startWorker(operation: Operation) {
  await mkdir(execution, { recursive: true, mode: 0o700 });
  const requestFile = resolve(directory, `${operation.id}.json`);
  await writeFileAtomic(requestFile, JSON.stringify(operation), {
    mode: 0o600,
  });
  const exited = await launchWorker(operation);
  for (let attempt = 0; attempt < 100; attempt++) {
    const [running, outcome] = await Promise.all([
      lockedOperation(sessionDirectory(operation), sessionDirectory(operation)),
      readJson<Outcome>(resolve(directory, `${operation.id}.result.json`)),
    ]);
    if (outcome?.operationId === operation.id) {
      if (outcome.error) throw new HostRequestError(outcome.error);
      return;
    }
    if (running?.id === operation.id) return;
    if (exited()) break;
    await delay(50);
  }
  // 不终止未知启动状态的宿主，后续仍按原消息 / 回执核对。
  throw new HostRequestError(
    "宿主启动尚未确认，请查看原消息状态；未终止或替换原运行。",
  );
}

export const main = defineCommand({
  meta: {
    name: "chat-host-worker",
    description: "管理聊天任务的设备连接与成果交付",
  },
  args: {
    operation: {
      type: "string",
      required: true,
      description: "本机已记录的操作 ID",
    },
  },
  async run({ args }) {
    if (!/^[\da-f-]{36}$/u.test(args.operation)) {
      process.exitCode = 1;
      return;
    }
    let operation: Operation | null = null;
    let claimed: Queued | undefined;
    let previousTicket: string | null | undefined;
    let ownsExecution = false;
    let agent: AgentProfile | undefined;
    let release: (() => Promise<void>) | undefined;
    const outcome: Outcome = {
      operationId: args.operation,
      checkedAt: Date.now(),
    };
    try {
      operation = await readJson<Operation>(
        resolve(directory, `${args.operation}.json`),
      );
      if (
        !operation ||
        operation.id !== args.operation ||
        operation.voiceCall !== operation.context?.voiceCall
      )
        throw new HostRequestError("宿主操作记录不完整，未派发。");
      agent = (await loadAgentProfiles(operation.agentId)).find(
        (profile) => profile.id === operation!.agentId,
      );
      if (
        !agent ||
        agent.client.getSafeUserId() !== operation.userId ||
        agent.client.getDeviceId() !== operation.deviceId
      ) {
        throw new HostRequestError("助手身份配置已改变，未派发或替换原运行。");
      }
      const session = sessionDirectory(operation);
      await mkdir(session, { recursive: true, mode: 0o700 });
      release = await lockfile.lock(session);
      if (operation.queueId) {
        const unlock = await lockQueue();
        try {
          const row = await readJson<Queued>(
            resolve(queueDirectory, operation.queueId + ".json"),
          );
          // A prior selection may have lost its place before this child started.
          if (
            !row ||
            row.editLock ||
            row.queueRevision !== operation.queueRevision ||
            row.voiceCall !== operation.voiceCall ||
            !sameRequest(
              row,
              operation.agentId,
              operation.roomId,
              operation.eventId,
            ) ||
            !["queued", "dispatching"].includes(row.state) ||
            (row.retryAfter ?? 0) > Date.now()
          )
            return;
          row.state = "dispatching";
          await saveItem(row);
          claimed = row;
        } finally {
          await unlock();
        }
      }
      ownsExecution = true;
      await writeFileAtomic(
        resolve(session, "active.json"),
        JSON.stringify(operation),
        { mode: 0o600 },
      );
      if (claimed)
        previousTicket = await admissionStamp(
          jobLocation(agent.client, claimed.roomId, claimed.eventId).directory,
        ).catch(() => undefined);
      outcome.result = await runHostRequest({
        agent,
        event: operation.eventId,
        room: operation.roomId,
        resumeOnly: operation.resumeOnly,
        retryAdmission: Boolean(claimed),
        ...(operation.threadRootId !== undefined
          ? { threadRootId: operation.threadRootId }
          : {}),
        ...(operation.context ? { context: operation.context } : {}),
      });
    } catch (error) {
      if (agent && claimed && previousTicket !== undefined) {
        const recovered = await recoverAdmission(
          agent.client,
          claimed,
          previousTicket,
        ).catch(() => undefined);
        if (recovered) {
          outcome.result = recovered;
          return;
        }
      }
      outcome.error =
        error instanceof HostRequestError
          ? error.message
          : "宿主操作未完成，请按原消息与回执核对。";
      process.exitCode = 1;
    } finally {
      outcome.checkedAt = Date.now();
      try {
        if (ownsExecution && agent && operation) {
          const job = jobLocation(
            agent.client,
            operation.roomId,
            operation.eventId,
          );
          await mkdir(job.directory, { recursive: true, mode: 0o700 });
          await writeFileAtomic(
            resolve(job.directory, "observation.json"),
            JSON.stringify(outcome),
            { mode: 0o600 },
          );
        }
        if (claimed) {
          if (outcome.result?.waitReason) {
            claimed.state = "queued";
            if (agent)
              claimed.admission = {
                scope: jobLocation(
                  agent.client,
                  claimed.roomId,
                  claimed.eventId,
                ).scope,
                runId: outcome.result.runId,
              };
            claimed.waitReason = outcome.result.waitReason;
            claimed.capacity = outcome.result.capacity;
            claimed.waitAttempts = (claimed.waitAttempts ?? 0) + 1;
            const now = Date.now();
            // Limit retries for a stuck writer or lost device, not time spent
            // behind earlier messages or waiting for a free device slot.
            if (claimed.waitReason === "device_busy") delete claimed.pauseAt;
            else claimed.pauseAt ??= now + 10 * 60_000;
            claimed.retryAfter =
              now +
              Math.min(
                claimed.waitAttempts * 3000,
                claimed.pauseAt === undefined ? 15000 : 60000,
              );
          } else {
            claimed.state = "dispatched";
            delete claimed.waitReason;
            delete claimed.capacity;
            delete claimed.waitAttempts;
            delete claimed.pauseAt;
            delete claimed.context;
            delete claimed.revisedAttachments;
            delete claimed.retryAfter;
          }
          await saveItem(claimed);
          if (claimed.state === "dispatched" && claimed.admission)
            await discardAdmission(claimed).catch(() => {});
        }
        await writeFileAtomic(
          resolve(directory, `${args.operation}.result.json`),
          JSON.stringify(outcome),
          { mode: 0o600 },
        );
      } finally {
        if (release && operation) {
          try {
            await rm(resolve(sessionDirectory(operation), "active.json"), {
              force: true,
            });
          } finally {
            await release();
          }
        }
      }
    }
  },
});

if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(resolve(process.argv[1])).href
) {
  if (process.argv[2] === "--standby") {
    const id = await new Promise<unknown>((resolve) => {
      if (!process.connected) return resolve(null);
      process.once("message", resolve);
      process.once("disconnect", () => resolve(null));
    });
    if (process.connected) process.disconnect();
    if (typeof id === "string" && /^[\da-f-]{36}$/u.test(id)) {
      const traffic = matrixTraffic();
      process.once("exit", () => {
        try {
          appendFileSync(
            resolve(directory, id + ".log"),
            JSON.stringify({ matrixRequests: traffic.counts }) + "\n",
            { mode: 0o600 },
          );
        } catch {
          // The receipt, not the optional traffic log, records the outcome.
        }
      });
      // Keep the worker's command line contract for profile loaders and the
      // normal CLI parser after transferring ownership from the parent.
      process.argv.splice(2, 1, "--operation", id);
      await runMain(main);
    }
  } else {
    const traffic = matrixTraffic();
    process.once("exit", () =>
      console.log(JSON.stringify({ matrixRequests: traffic.counts })),
    );
    await runMain(main);
  }
}
