import { driverFeature } from "@hutian-device/protocol/workspace-model";
import { readTurnUsage, supportsTurnCheckpoint } from "@hutian-device/protocol";
import { lstat, readFile } from "node:fs/promises";
import { resolve } from "node:path";
import type { HostRequestIdentity } from "../src/host-client.js";
import type { AgentProfile } from "./agents.js";
import { currentAttempt } from "./continuation.js";
import { hasModelLabel, jobLocation } from "./execution-host.js";

type UsageRequest = HostRequestIdentity & { runId: string };
const object = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === "object" && !Array.isArray(value);
const nonempty = (value: unknown): value is string =>
  typeof value === "string" && !!value.trim();

// A receipt or a ready session can predate the first prompt. Only use
// evidence from a matching native turn, including one stopped after it began.
function startedTurn(provider: string, result: Record<string, unknown>) {
  if (result.state === "completed") return true;
  if (provider === "codex")
    return nonempty(result.threadId) && nonempty(result.turnId);
  return (
    nonempty(result.sessionId) &&
    ((result.state === "cancelled" && result.stopReason === "cancelled") ||
      (Array.isArray(result.messages) &&
        result.messages.some(
          (m) =>
            object(m) &&
            nonempty(m.id) &&
            !m.id.startsWith("turninfo_") &&
            nonempty(m.text),
        )))
  );
}

export function validUsageRequests(value: unknown): value is UsageRequest[] {
  return (
    Array.isArray(value) &&
    value.length <= 80 &&
    value.every(
      (row) =>
        object(row) &&
        typeof row.roomId === "string" &&
        row.roomId.startsWith("!") &&
        row.roomId.length <= 500 &&
        typeof row.eventId === "string" &&
        row.eventId.startsWith("$") &&
        row.eventId.length <= 500 &&
        typeof row.agentId === "string" &&
        /^[a-z][a-z0-9-]{0,49}$/u.test(row.agentId) &&
        typeof row.runId === "string" &&
        /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/iu.test(row.runId),
    )
  );
}

async function stored(folder: string, name: string) {
  const file = resolve(folder, name);
  try {
    const info = await lstat(file);
    if (
      !info.isFile() ||
      info.size > 64 * 1024 * 1024 ||
      (process.platform !== "win32" && info.mode & 0o077)
    )
      throw new Error("invalid_usage_record");
    const value: unknown = JSON.parse(await readFile(file, "utf8"));
    if (!object(value)) throw new Error("invalid_usage_record");
    return value;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
}

// Never read cumulative session totals. Partial and recovered counters are
// alternate sources for one run, never additional charges.
function reported(value: unknown, partial = false, recovered = false) {
  const usage = readTurnUsage(value);
  if (!usage) return;
  const {
    inputTokens: input,
    outputTokens: output,
    cachedInputTokens: cacheRead,
    cacheWriteTokens: cacheWrite,
  } = usage;
  return {
    input,
    output,
    ...(cacheRead !== undefined && { cacheRead }),
    ...(cacheWrite !== undefined && { cacheWrite }),
    ...(partial && { partial: true }),
    ...(recovered && { recovered: true }),
  };
}

async function validReceipt(
  job: Record<string, unknown>,
  folder: string,
  attemptId: string,
) {
  // Historical jobs predate Agent-Net and retain their original receipt.
  const receipt = await stored(
    folder,
    job.networkId ? "execution-receipt.json" : "dock-receipt.json",
  );
  if (
    receipt?.version !== 1 ||
    (job.networkId && receipt.clientId !== job.networkId) ||
    !receipt.nodeId ||
    (job.nodeId && receipt.nodeId !== job.nodeId) ||
    receipt.runId !== attemptId ||
    !object(receipt.input) ||
    receipt.input.runId !== attemptId ||
    receipt.input.provider !== job.provider ||
    receipt.input.model !== job.model
  )
    return;
  return true;
}

type Subtotal = ReturnType<typeof reported>;

// Only confirmed continuations of this logical job count. Never walk all of
// attempts/ or use a thread total, which could contain unrelated earlier work.
async function withInterruptedUsage(
  directory: string,
  job: Record<string, unknown>,
  attempt: Awaited<ReturnType<typeof currentAttempt>>,
  usage: Subtotal,
) {
  const seen = new Set([attempt.runId]);
  let child = attempt.runId;
  let folder = attempt.folder;
  let total = usage;
  while (child !== job.runId) {
    const point = await stored(folder, "source.json");
    const parent = point?.runId;
    if (
      !point ||
      typeof parent !== "string" ||
      !/^[a-f0-9-]{36}$/u.test(parent) ||
      seen.has(parent) ||
      (child === attempt.runId && parent !== attempt.link?.previous) ||
      point.provider !== "codex" ||
      !point.nodeId ||
      point.nodeId !== job.nodeId ||
      (job.networkId && point.clientId !== job.networkId) ||
      !point.nativeId ||
      !point.key
    )
      throw new Error("receipt_identity_conflict");
    seen.add(parent);
    const priorFolder =
      parent === job.runId ? directory : resolve(directory, "attempts", parent);
    const [prior, snapshot, valid] = await Promise.all([
      stored(priorFolder, "checkpoint.json"),
      stored(priorFolder, "interrupted.stdout.json"),
      validReceipt(job, priorFolder, parent),
    ]);
    const result = snapshot?.result;
    if (
      !valid ||
      !prior ||
      ![
        "runId",
        "provider",
        "clientId",
        "nodeId",
        "daemonId",
        "nativeId",
        "key",
        "logicalKey",
      ].every((k) => prior[k] === point[k]) ||
      snapshot?.state !== "cancelled" ||
      snapshot.runId !== parent ||
      snapshot.provider !== "codex" ||
      (snapshot.nodeId !== undefined && snapshot.nodeId !== job.nodeId) ||
      !object(result) ||
      result.runId !== parent ||
      result.state !== "cancelled" ||
      result.threadId !== point.nativeId ||
      !result.turnId
    )
      throw new Error("receipt_identity_conflict");
    const part = reported(result.usage, true) ?? reported(snapshot.usage, true);
    if (!total || !part) {
      const known = part ?? total;
      total = known ? { ...known, partial: true } : undefined;
    } else {
      const input = total.input + part.input;
      const output = total.output + part.output;
      if (!Number.isSafeInteger(input + output))
        throw new Error("invalid_usage_record");
      total = {
        input,
        output,
        partial: true,
        ...(total.cacheRead !== undefined &&
          part.cacheRead !== undefined && {
            cacheRead: total.cacheRead + part.cacheRead,
          }),
        ...(total.cacheWrite !== undefined &&
          part.cacheWrite !== undefined && {
            cacheWrite: total.cacheWrite + part.cacheWrite,
          }),
      };
    }
    folder = priorFolder;
    child = parent;
  }
  return total;
}

// This is an offline projection of executions admitted by the local host.
// Neither room contents nor device status are fetched to reconstruct usage.
async function usageFor(row: UsageRequest, agent: AgentProfile) {
  const { roomId, eventId, runId } = row;
  const { scope, directory } = jobLocation(agent.client, roomId, eventId);
  const job = await stored(directory, "job.json");
  if (
    job?.version !== 1 ||
    job.scope !== scope ||
    job.runId !== runId ||
    (job.roomId !== undefined && job.roomId !== roomId) ||
    !job.agentDeviceId ||
    job.agentDeviceId !== agent.client.getDeviceId() ||
    typeof job.provider !== "string" ||
    !job.provider
  )
    return;
  const attempt = await currentAttempt(directory, runId);
  if (attempt.link && !supportsTurnCheckpoint(job.provider)) return;

  // A terminal status can supersede the original response. A dropped
  // connection may leave only a verified subtotal on the device or host.
  function matching(
    snapshot: Awaited<ReturnType<typeof stored>>,
    status: boolean,
  ) {
    if (
      !snapshot ||
      snapshot.runId !== (status ? runId : attempt.runId) ||
      snapshot.attemptId !== (status ? attempt.link?.runId : undefined) ||
      snapshot.provider !== job?.provider ||
      (snapshot.nodeId !== undefined && snapshot.nodeId !== job?.nodeId)
    )
      return;
    return snapshot;
  }
  const status = matching(await stored(directory, "status.stdout.json"), true);
  const run = matching(await stored(attempt.folder, "run.stdout.json"), false);
  const notSubmitted = [status, run].some(
    (s) => s?.submission === "not_submitted",
  );
  let executed = false;
  let usage;
  for (const snapshot of [status, run]) {
    if (!snapshot) continue;
    const result = snapshot.result;
    const terminal = ["completed", "failed", "cancelled"].includes(
      String(snapshot.state),
    );
    if (
      result !== undefined &&
      (!object(result) ||
        result.runId !== attempt.runId ||
        result.state !== snapshot.state)
    )
      continue;
    if (object(result)) executed ||= startedTurn(job.provider, result);
    const candidate =
      reported(
        object(result) ? result.usage : undefined,
        !terminal || (object(result) && result.usagePartial === true),
      ) ??
      reported(snapshot.usage, !terminal || snapshot.usagePartial === true);
    if (candidate && !candidate.partial) {
      usage = candidate;
      break;
    }
    usage ??= candidate;
  }
  if (!usage && job.provider === "codex") {
    const activity = await stored(directory, "activity.json");
    if (
      activity?.version === 1 &&
      activity.runId === runId &&
      activity.attemptId === attempt.link?.runId &&
      Array.isArray(activity.events)
    )
      executed ||= activity.events.some(
        (entry) =>
          object(entry) &&
          entry.type === "event" &&
          object(entry.payload) &&
          entry.payload.type === "codex_event" &&
          entry.payload.kind === "turn_started" &&
          nonempty(entry.payload.threadId) &&
          nonempty(entry.payload.turnId),
      );
    const checkpoint = activity?.usageCheckpoint;
    if (
      activity?.runId === runId &&
      activity.attemptId === attempt.link?.runId &&
      object(checkpoint) &&
      checkpoint.runId === attempt.runId &&
      checkpoint.nodeId === job.nodeId &&
      checkpoint.provider === job.provider
    )
      usage = reported(checkpoint.usage, true);
  }
  if (
    !usage &&
    driverFeature(job.provider, "usageRecovery") &&
    run?.state === "completed"
  ) {
    const extra = await stored(directory, "usage-recovery.json");
    const result = run.result;
    if (
      extra?.version === 1 &&
      extra.runId === runId &&
      extra.nodeId === job.nodeId &&
      extra.provider === job.provider &&
      extra.model === job.model &&
      object(result) &&
      result.runId === runId &&
      result.state === "completed" &&
      result.stopReason === "end_turn" &&
      typeof result.sessionId === "string" &&
      result.sessionId === extra.sessionId &&
      typeof extra.messageId === "string" &&
      Array.isArray(result.messages) &&
      result.messages.at(-1)?.phase === "final_answer" &&
      result.messages.at(-1)?.id === extra.messageId
    )
      usage = reported(extra.usage, false, true);
  }
  if (usage && !(await validReceipt(job, attempt.folder, attempt.runId)))
    return;
  if (attempt.link)
    usage = await withInterruptedUsage(directory, job, attempt, usage);
  const identity = {
    runId,
    provider: job.provider,
    ...(nonempty(job.model) && { model: job.model }),
    ...(hasModelLabel(job) && { modelLabel: job.modelLabel }),
  };
  if (!usage) {
    // A verified continuation already proves its interrupted parent ran.
    if (
      attempt.link ||
      (executed &&
        !notSubmitted &&
        (await validReceipt(job, attempt.folder, attempt.runId)))
    )
      return identity;
    return;
  }
  return { ...identity, ...usage };
}

export async function readRuntimeUsage(
  rows: UsageRequest[],
  agents: AgentProfile[],
) {
  const runs = [];
  const executed = [];
  let incomplete = false;
  const unique = [...new Map(rows.map((row) => [row.runId, row])).values()];
  for (let i = 0; i < unique.length; i += 6) {
    const batch = await Promise.all(
      unique.slice(i, i + 6).map(async (row) => {
        const agent = agents.find((item) => item.id === row.agentId);
        if (!agent?.hostConfigFile) return;
        try {
          return await usageFor(row, agent);
        } catch {
          incomplete = true;
        }
      }),
    );
    for (const usage of batch) {
      if (!usage) continue;
      if ("input" in usage) runs.push(usage);
      else executed.push(usage);
    }
  }
  return { runs, incomplete, ...(executed.length && { executed }) };
}
