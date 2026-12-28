import { readOnlyMode, supportsTurnCheckpoint } from "@hutian-device/protocol";
import { randomUUID } from "node:crypto";
import { mkdir, readFile, readdir } from "node:fs/promises";
import { resolve } from "node:path";
import writeFileAtomic from "write-file-atomic";
import { sealInterruptedHistory } from "./activity-sync.js";
import { readExecution, runSharedExecution } from "./shared-execution.mjs";
import type { DeviceExecutionSnapshot } from "@hutian-device/protocol";

type Job = {
  runId: string;
  provider?: string | undefined;
  nodeId?: string | undefined;
};
type Link = { root: string; previous: string; runId: string };
type Checkpoint = {
  runId: string;
  clientId: string;
  nodeId: string;
  provider: string;
  daemonId: string;
  timeoutMs?: string;
  logicalKey: string;
  key: string;
  nativeId: string;
};

async function read<T>(folder: string, name: string): Promise<T | undefined> {
  try {
    return JSON.parse(await readFile(resolve(folder, name), "utf8"));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
}
const write = (folder: string, name: string, value: unknown) =>
  writeFileAtomic(resolve(folder, name), JSON.stringify(value), {
    mode: 0o600,
  });

export async function currentAttempt(directory: string, root: string) {
  const link = await read<Link>(directory, "continuation.json");
  if (!link) return { folder: directory, runId: root };
  if (
    link.root !== root ||
    !/^[a-f0-9-]{36}$/.test(link.previous) ||
    !/^[a-f0-9-]{36}$/.test(link.runId) ||
    link.runId === root ||
    link.previous === link.runId
  )
    throw new Error("receipt_identity_conflict");
  return {
    folder: resolve(directory, "attempts", link.runId),
    runId: link.runId,
    link,
  };
}

// A started operation without a terminal acknowledgement might already have
// changed the world. Both the ACP and native projections must be settled.
function settled(events: unknown[], threadId: string, turnId: string) {
  let started = false;
  const pending = new Set<string>();
  for (const row of events) {
    const e = row as {
      type: string;
      phase?: string;
      kind?: string;
      threadId?: string;
      turnId?: string;
      toolCallId?: string;
      status?: string;
      item?: { type: string; id: string; status?: string };
      stage?: string;
    };
    if (e.phase === "final_answer") return false;
    if (e.type === "codex_event" && e.kind === "turn_started") {
      if (started || e.turnId !== turnId || e.threadId !== threadId)
        return false;
      started = true;
    }
    if (e.type === "tool_call") {
      if (!e.toolCallId) return false;
      const key = "call:" + e.toolCallId;
      if (e.status === "completed") pending.delete(key);
      else if (e.status) pending.add(key);
    }
    if (
      e.type === "codex_event" &&
      e.item &&
      !["reasoning", "agentMessage", "userMessage", "plan"].includes(
        e.item.type,
      )
    ) {
      const key = "item:" + e.item.id;
      if (!e.item.id) return false;
      if (e.stage === "started") pending.add(key);
      if (e.stage === "completed") {
        if (e.item.status && e.item.status !== "completed") return false;
        pending.delete(key);
      }
    }
  }
  return started && !pending.size;
}

async function stopped(directory: string) {
  const folder = resolve(directory, "commands");
  for (const name of await readdir(folder)) {
    if (
      name.endsWith(".json") &&
      (await read<{ kind: string }>(folder, name))?.kind === "stop"
    )
      return true;
  }
  return false;
}

const withheld = "[[HUTIAN_CHECKPOINT_UNCONFIRMED]]";
const instruction =
  "执行设备重启后恢复原会话。请接着上一个未完成的任务做，先核对原会话中的工具结果和现有成果，直接使用已完成步骤的结果，禁止重跑已执行的命令、工具或重新生成已有成果。只完成明确尚未执行的步骤。若某项操作是否生效无法确认，停下并说明需要核对的内容。不要重试外部提交、发布、发送、付款、删除，也不要沿用过去的审批。需要新的写入权限时请求本次审批。若看到 aborted 等结果不明的操作，或无法安全继续，停止操作，在最终回复开头写 " +
  withheld +
  " 并简述待核对的操作。";

async function submit(directory: string, job: Job, link: Link, retry: boolean) {
  const folder = resolve(directory, "attempts", link.runId);
  const source = await read<Checkpoint>(folder, "source.json");
  const parent =
    link.previous === job.runId
      ? directory
      : resolve(directory, "attempts", link.previous);
  const previous = await read<DeviceExecutionSnapshot>(
    parent,
    "interrupted.stdout.json",
  );
  const input = await read<{
    runId: string;
    provider: string;
    tools?: unknown;
    model?: string;
    config?: Record<string, unknown>;
  }>(directory, "execution-input.json");
  if (
    !source ||
    !input ||
    !previous ||
    previous.state !== "cancelled" ||
    previous.runId !== link.previous ||
    previous.result?.threadId !== source.nativeId ||
    previous.result?.runId !== link.previous ||
    !previous.result?.turnId ||
    input.runId !== job.runId ||
    input.provider !== job.provider ||
    !supportsTurnCheckpoint(input.provider) ||
    source.runId !== link.previous ||
    source.nodeId !== job.nodeId ||
    !source.logicalKey
  )
    throw new Error("receipt_identity_conflict");
  const mode = readOnlyMode(input.provider);
  if (!mode) throw new Error("unconfirmed_collaboration_mode");
  const result = await runSharedExecution([
    "run",

    "--node-id",
    source.nodeId,
    "--run-id",
    link.runId,
    "--provider",
    input.provider,
    "--continue-from",
    link.previous,
    "--session-key",
    source.logicalKey,
    "--interaction-dir",
    directory,
    "--prompt-file",
    resolve(folder, "prompt.txt"),
    "--receipt",
    resolve(folder, "execution-receipt.json"),
    ...(input.tools
      ? ["--caller-tools", resolve(directory, "caller-tools.json")]
      : []),
    ...(input.model ? ["--model", input.model] : []),
    ...(source.timeoutMs ? ["--timeout-ms", source.timeoutMs] : []),
    "--execution-config",
    JSON.stringify({
      ...input.config,
      mode,
      nativeMemory: "disabled",
    }),
    ...(retry ? ["--retry-admission", "yes"] : []),
  ]);
  const observation = JSON.parse(result.stdout);
  if (
    observation.runId !== link.runId ||
    observation.provider !== input.provider ||
    (observation.result && observation.result.runId !== link.runId)
  )
    throw new Error("receipt_identity_conflict");
  await write(folder, "run.stdout.json", observation);
  return observation;
}

// Called under the original job and conversation locks. Only the authorized
// resume worker may advance the chain. Status and history readers never submit.
export async function observeJob(directory: string, job: Job, resume: boolean) {
  const active = await currentAttempt(directory, job.runId);
  const { runId, folder, link } = active;
  const query = {
    receipt: resolve(folder, "execution-receipt.json"),
    runId,
    nodeId: job.nodeId,
    provider: job.provider,
  };
  const pending = {
    runId: job.runId,
    provider: job.provider,
    state: "unknown",
  };
  const project = (
    snapshot: DeviceExecutionSnapshot | null,
    expected = runId,
  ) => {
    if (!snapshot) return null;
    if (snapshot.runId !== expected)
      throw new Error("receipt_identity_conflict");
    if (snapshot.runId === job.runId) return snapshot;
    const messages = snapshot.result?.messages;
    if (
      snapshot.state === "completed" &&
      Array.isArray(messages) &&
      messages.some(
        (m) =>
          m.phase === "final_answer" &&
          typeof m.text === "string" &&
          m.text.trimStart().startsWith(withheld),
      )
    ) {
      return {
        ...pending,
        state: "failed",
        attemptId: snapshot.runId,
        error: "continuation_withheld",
      };
    }
    // Preserve the real native result identity. Matrix delivery is keyed by
    // the original job, whereas every execution attempt owns its own receipt.
    return {
      ...snapshot,
      runId: job.runId,
      attemptId: snapshot.runId,
      state: String(snapshot.state) === "queued" ? "unknown" : snapshot.state,
    };
  };
  if (link) {
    const saved = await read<DeviceExecutionSnapshot>(
      folder,
      "run.stdout.json",
    );
    if (saved && ["completed", "failed", "cancelled"].includes(saved.state)) {
      if (
        saved.runId !== runId ||
        saved.provider !== job.provider ||
        (saved.result && saved.result.runId !== runId)
      )
        throw new Error("receipt_identity_conflict");
      return project(saved);
    }
    const receipt = await read(folder, "execution-receipt.json");
    const waiting = await read(folder, "waiting-admission.json");
    if (!receipt || waiting) {
      if (!resume) return pending;
      if (await stopped(directory)) return { ...pending, state: "cancelled" };
      return project(await submit(directory, job, link, !!waiting));
    }
  }
  const snapshot = await readExecution({ ...query, kind: "status" });
  if (!supportsTurnCheckpoint(job.provider) || snapshot?.state !== "cancelled")
    return project(snapshot);
  const marker = await read<{ runId: string; before: string; after: string }>(
    folder,
    "interruption.json",
  );
  const point = await read<Checkpoint>(folder, "checkpoint.json");
  const result = snapshot.result;
  if (
    !point ||
    !marker ||
    marker.runId !== runId ||
    point.runId !== runId ||
    marker.before !== point.daemonId ||
    !marker.after ||
    marker.before === marker.after ||
    point.provider !== job.provider ||
    point.nodeId !== job.nodeId ||
    result?.state !== "cancelled" ||
    result.runId !== runId ||
    typeof result.turnId !== "string" ||
    !result.turnId ||
    !point.nativeId ||
    result.threadId !== point.nativeId ||
    !Array.isArray(result.messages) ||
    result.messages.some((m) => m.phase === "final_answer") ||
    (await stopped(directory))
  )
    return project(snapshot);
  if (!resume) return pending;
  const blocked = {
    ...pending,
    state: "failed",
    error: "checkpoint_unconfirmed",
  };
  const activity = await read<{
    runId: string;
    interactions: { status: string; decision?: unknown }[];
    commands: { kind: string; status: string }[];
  }>(directory, "activity.json");
  if (
    !activity ||
    activity.runId !== job.runId ||
    snapshot.detailsExpired ||
    snapshot.historyTruncated ||
    activity.commands.some(
      (c) => c.kind === "stop" || c.status !== "confirmed",
    ) ||
    activity.interactions.some(
      (i) =>
        i.status !== "delivered" ||
        (i.decision as { optionId?: string })?.optionId !== "allow_once",
    )
  )
    return blocked;
  const history = await readExecution({ ...query, kind: "history" });
  if (
    !history ||
    history.truncated ||
    !settled(history.events, point.nativeId, result.turnId) ||
    !(await sealInterruptedHistory(directory, runId, history.events))
  )
    return blocked;
  const next = { root: job.runId, previous: runId, runId: randomUUID() };
  const target = resolve(directory, "attempts", next.runId);
  await mkdir(target, { recursive: true, mode: 0o700 });
  await write(folder, "interrupted.stdout.json", snapshot);
  await write(target, "source.json", point);
  await writeFileAtomic(resolve(target, "prompt.txt"), instruction, {
    mode: 0o600,
  });
  // This pointer commits the attempt before any network submission. After
  // a crash the same ID is observed, never replaced by another execution.
  await write(directory, "continuation.json", next);
  return project(await submit(directory, job, next, false), next.runId);
}
