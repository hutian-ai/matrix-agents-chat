import { createHash, randomUUID } from "node:crypto";
import { mkdir, open, readFile, readdir, rm } from "node:fs/promises";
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
} from "./dock-host.js";

const root = resolve(import.meta.dirname, "..");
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
  eventId: string;
  resumeOnly: boolean;
  queueId?: string;
  context?: HostContext;
}
interface Outcome {
  operationId: string;
  checkedAt: number;
  result?: HostResult;
  error?: string;
}
interface Queued extends Operation {
  state: "queued" | "paused" | "dispatching" | "dispatched" | "cancelled";
  createdAt: number;
  predecessor?: Operation | undefined;
  waitReason?: NonNullable<HostResult["waitReason"]>;
  pauseAt?: number;
  retryAfter?: number;
  waitAttempts?: number;
  capacity?: HostResult["capacity"];
}
const queueDirectory = resolve(directory, "queue");

const lockQueue = () =>
  lockfile.lock(directory, {
    retries: { retries: 35, minTimeout: 15, maxTimeout: 150 },
  });
const saveItem = (item: Queued) =>
  writeFileAtomic(
    resolve(queueDirectory, item.id + ".json"),
    JSON.stringify(item),
    { mode: 0o600 },
  );

export async function queueEntries() {
  await mkdir(queueDirectory, { recursive: true, mode: 0o700 });
  const entries = await Promise.all(
    (await readdir(queueDirectory))
      .filter((n) => /^[\da-f-]{36}\.json$/i.test(n))
      .map((n) => readJson<Queued>(resolve(queueDirectory, n))),
  );
  return entries
    .filter((q): q is Queued => q !== null)
    .sort((a, b) => a.createdAt - b.createdAt);
}
export async function queuedHostRequests() {
  return (await queueEntries()).filter(
    (q) => q.state === "queued" || q.state === "paused",
  );
}
function sameConversation(
  a: Pick<Operation, "agentId" | "roomId" | "threadRootId">,
  b: Pick<Operation, "agentId" | "roomId" | "threadRootId">,
) {
  return (
    a.agentId === b.agentId &&
    a.roomId === b.roomId &&
    (a.threadRootId ?? null) === (b.threadRootId ?? null)
  );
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
      return;
    if (
      !item ||
      item.roomId !== roomId ||
      !(action === "start"
        ? item.state === "paused"
        : ["queued", "paused"].includes(item.state))
    )
      throw new HostRequestError("排队项已改变，请刷新。");
    item.state = action === "cancel" ? "cancelled" : "queued";
    if (action === "start") {
      if (!item.waitReason) delete item.predecessor;
      delete item.pauseAt;
      delete item.waitAttempts;
      delete item.retryAfter;
    } else delete item.context;
    await saveItem(item);
    if (action === "cancel" && item.waitReason) {
      const agent = (await loadAgentProfiles()).find(
        (profile) =>
          profile.id === item.agentId &&
          profile.client.getSafeUserId() === item.userId &&
          profile.client.getDeviceId() === item.deviceId,
      );
      if (agent) {
        const job = jobLocation(agent.client, item.roomId, item.eventId);
        await rm(resolve(job.directory, "waiting-admission.json"), {
          force: true,
        });
      }
    }
  } finally {
    await release();
  }
}

export async function pumpHostQueue() {
  // Older workers own an exclusive connection until their original run ends.
  if (await legacyHostRequest()) return;
  const running = await activeHostRequests();
  const profiles = await loadAgentProfiles();
  const release = await lockQueue();
  let selected: Operation | undefined;
  try {
    const entries = await queueEntries();
    for (const item of entries) {
      // Check the persisted deadline before dispatch, including after sleep
      // or a host restart. Never pause a worker which has claimed its turn.
      if (
        item.state === "queued" &&
        item.pauseAt !== undefined &&
        Date.now() >= item.pauseAt
      ) {
        item.state = "paused";
        delete item.retryAfter;
        await saveItem(item);
        continue;
      }
      if (
        !(
          ["queued", "dispatching"].includes(item.state) ||
          (item.state === "paused" &&
            !item.waitReason &&
            entries.some(
              (q) => q.id === item.predecessor?.id && q.state === "cancelled",
            ))
        ) ||
        (item.retryAfter ?? 0) > Date.now()
      )
        continue;
      if (
        running.some(
          (op) =>
            sameConversation(op, item) ||
            (op.agentId === item.agentId &&
              op.roomId === item.roomId &&
              (op.threadRootId === undefined ||
                item.threadRootId === undefined)),
        )
      )
        continue;
      const agent = profiles.find(
        (a) =>
          a.id === item.agentId &&
          a.client.getSafeUserId() === item.userId &&
          a.client.getDeviceId() === item.deviceId,
      );
      if (!agent) continue;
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
        if (pred.state !== "cancelled") {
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
      if (item.state === "paused") {
        item.state = "queued";
        await saveItem(item);
      }
      selected = {
        id: randomUUID(),
        agentId: item.agentId,
        roomId: item.roomId,
        ...(item.threadRootId !== undefined
          ? { threadRootId: item.threadRootId }
          : {}),
        eventId: item.eventId,
        userId: item.userId,
        deviceId: item.deviceId,
        resumeOnly: item.resumeOnly,
        queueId: item.id,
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
}: Pick<Operation, "agentId" | "roomId" | "threadRootId">) {
  const key = createHash("sha256")
    .update(
      JSON.stringify(
        threadRootId ? [agentId, roomId, threadRootId] : [agentId, roomId],
      ),
    )
    .digest("hex");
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

/** 网页只启动独立宿主，不持有 Dock 应用连接；进程日志与结果均直接落到私有文件。 */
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
  };
  const sameMember = (op: Operation) =>
    op.agentId === scope.agentId &&
    op.roomId === roomId &&
    op.userId === scope.userId &&
    op.deviceId === scope.deviceId;
  const legacyRoots = new Map<string, string | null | undefined>();
  let release: (() => Promise<void>) | undefined;
  try {
    let pending: Queued[], running: Operation[], lastCreatedAt: number;
    for (;;) {
      release = await lockQueue();
      const operations = await activeHostRequests();
      if (operations.some((op) => sameRequest(op, agent.id, roomId, eventId)))
        return;
      const entries = await queueEntries();
      lastCreatedAt = entries.at(-1)?.createdAt ?? 0;
      const existing = entries.findLast((q) =>
        sameRequest(q, agent.id, roomId, eventId),
      );
      if (existing && (!resumeOnly || existing.state !== "dispatched")) return;
      pending = entries.filter(
        (q) =>
          sameMember(q) &&
          ["queued", "paused", "dispatching"].includes(q.state),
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
      const predecessor = prior && {
        id: prior.id,
        agentId: prior.agentId,
        userId: prior.userId,
        deviceId: prior.deviceId,
        roomId: prior.roomId,
        ...(prior.threadRootId !== undefined
          ? { threadRootId: prior.threadRootId }
          : {}),
        eventId: prior.eventId,
        resumeOnly: prior.resumeOnly,
      };
      await saveItem({
        ...operation,
        state: "queued",
        createdAt: Math.max(Date.now(), lastCreatedAt + 1),
        predecessor,
      });
      return;
    }
    if (active)
      throw new HostRequestError("助手正在处理另一条消息，请等待原任务结束。");
    await startWorker(operation);
  } finally {
    await release?.();
  }
}

async function startWorker(operation: Operation) {
  await mkdir(execution, { recursive: true, mode: 0o700 });
  const requestFile = resolve(directory, `${operation.id}.json`);
  await writeFileAtomic(requestFile, JSON.stringify(operation), {
    mode: 0o600,
  });
  const log = await open(resolve(directory, `${operation.id}.log`), "a", 0o600);
  const child = x(
    process.execPath,
    [
      "--import",
      "tsx",
      resolve(import.meta.dirname, "host-worker.ts"),
      "--operation",
      operation.id,
    ],
    {
      persist: true,
      nodeOptions: { cwd: root, stdio: ["ignore", log.fd, log.fd] },
    },
  );
  child.process?.unref();
  await log.close();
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
    if (child.exitCode !== undefined || child.process?.exitCode !== null) break;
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
    description: "独立持有聊天任务的 Dock 应用连接与交付过程",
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
      if (!operation || operation.id !== args.operation)
        throw new HostRequestError("宿主操作记录不完整，未派发。");
      agent = (await loadAgentProfiles()).find(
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
          // The same lock serializes acknowledgement of removal with the durable dispatch claim.
          if (
            !row ||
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
            delete claimed.retryAfter;
          }
          await saveItem(claimed);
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
)
  await runMain(main);
