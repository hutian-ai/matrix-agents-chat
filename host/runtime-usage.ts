import { lstat, readFile } from "node:fs/promises";
import { resolve } from "node:path";
import type { HostRequestIdentity } from "../src/host-client.js";
import type { AgentProfile } from "./agents.js";
import { currentAttempt } from "./continuation.js";
import { jobLocation } from "./execution-host.js";

type UsageRequest = HostRequestIdentity & { runId: string };
const object = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === "object" && !Array.isArray(value);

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

const count = (n: unknown): n is number =>
  typeof n === "number" && Number.isSafeInteger(n) && n >= 0;

// Only the per-turn delta has this shape. Never use a session's cumulative
// result.total or count reasoning (part of output) as a second charge.
function reported(value: unknown) {
  if (!object(value)) return;
  const {
    inputTokens: input,
    outputTokens: output,
    cachedInputTokens: cacheRead,
    totalTokens,
  } = value;
  if (
    !count(input) ||
    !count(output) ||
    !count(totalTokens) ||
    input + output !== totalTokens ||
    (cacheRead !== undefined && (!count(cacheRead) || cacheRead > input))
  )
    return;
  return { input, output, ...(cacheRead !== undefined ? { cacheRead } : {}) };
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
  if (attempt.link && job.provider !== "codex") return;

  // The root status projects a continuation under its original Matrix job.
  // The run file, in contrast, always belongs to the native attempt itself.
  function tokens(
    snapshot: Awaited<ReturnType<typeof stored>>,
    status: boolean,
  ) {
    if (
      !snapshot ||
      snapshot.runId !== (status ? runId : attempt.runId) ||
      snapshot.attemptId !== (status ? attempt.link?.runId : undefined) ||
      snapshot.provider !== job?.provider ||
      (snapshot.nodeId !== undefined && snapshot.nodeId !== job?.nodeId) ||
      !["completed", "failed", "cancelled"].includes(String(snapshot.state)) ||
      !object(snapshot.result) ||
      snapshot.result.runId !== attempt.runId ||
      snapshot.result.state !== snapshot.state
    )
      return;
    return reported(snapshot.result.usage);
  }
  const usage =
    tokens(await stored(directory, "status.stdout.json"), true) ??
    tokens(await stored(attempt.folder, "run.stdout.json"), false);
  if (!usage) return;

  // Historical jobs predate Agent-Net and retain their original receipt.
  const receipt = await stored(
    attempt.folder,
    job.networkId ? "execution-receipt.json" : "dock-receipt.json",
  );
  if (
    receipt?.version !== 1 ||
    (job.networkId && receipt.clientId !== job.networkId) ||
    !receipt.nodeId ||
    (job.nodeId && receipt.nodeId !== job.nodeId) ||
    receipt.runId !== attempt.runId ||
    !object(receipt.input) ||
    receipt.input.runId !== attempt.runId ||
    receipt.input.provider !== job.provider ||
    receipt.input.model !== job.model
  )
    return;
  const model = receipt.input.model;
  return {
    runId,
    provider: job.provider,
    ...(typeof model === "string" && model ? { model } : {}),
    ...usage,
  };
}

export async function readRuntimeUsage(
  rows: UsageRequest[],
  agents: AgentProfile[],
) {
  const runs = [];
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
    for (const usage of batch) if (usage) runs.push(usage);
  }
  return { runs, incomplete };
}
