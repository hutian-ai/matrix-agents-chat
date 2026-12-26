import { applySyncedHistory } from "./activity-sync.js";
import { createHash } from "node:crypto";
import { mkdir, readFile } from "node:fs/promises";
import lockfile from "proper-lockfile";
import writeFileAtomic from "write-file-atomic";
import { resolve } from "node:path";
import type { MatrixClient } from "matrix-js-sdk";
import {
  jobLocation,
  inspectHostRequest,
  HostRequestError,
} from "./execution-host.js";

// A lost worker may leave a live snapshot even after the coordinator
// recovered the result. Only use a pair of timestamps from the same clock.
// A continuation's last attempt alone cannot time the entire job.
async function recoveredTiming(
  directory: string,
  runId: string,
  provider?: string,
) {
  const status = await readFile(
    resolve(directory, "status.stdout.json"),
    "utf8",
  )
    .then((text) => JSON.parse(text))
    .catch(() => null);
  if (
    !provider ||
    status?.runId !== runId ||
    status.provider !== provider ||
    status.attemptId ||
    status.state !== "completed" ||
    (status.result?.runId !== undefined && status.result.runId !== runId)
  )
    return;
  const { startedAt, finishedAt } = status.timing ?? {};
  if (
    Number.isSafeInteger(startedAt) &&
    Number.isSafeInteger(finishedAt) &&
    startedAt > 0 &&
    finishedAt >= startedAt &&
    Number.isFinite(new Date(finishedAt).getTime())
  )
    return {
      startedAt: new Date(startedAt).toISOString(),
      finishedAt: new Date(finishedAt).toISOString(),
    };
}

export async function readHostActivity(
  agent: MatrixClient,
  roomId: string,
  eventId: string,
) {
  const { directory } = jobLocation(agent, roomId, eventId);
  try {
    const value = JSON.parse(
      await readFile(resolve(directory, "activity.json"), "utf8"),
    );
    const job = await inspectHostRequest(agent, roomId, eventId);
    if (!job || value.runId !== job.runId || value.version !== 1) return null;
    await applySyncedHistory(directory, value);
    const confirmed = ["replied", "completed", "skipped"].includes(job.state)
      ? "completed"
      : ["failed", "cancelled"].includes(job.state)
        ? job.state
        : null;
    if (confirmed) {
      // A worker holds this run's lock through the final activity write.
      // A stale snapshot must offer resume after a process interruption.
      if (value.outputProgress && !(await lockfile.check(directory))) {
        delete value.outputProgress;
        value.outputsState = "unconfirmed";
        value.outputsIssue = "unconfirmed";
      }
      if (confirmed === "completed" && !value.finishedAt && !value.attemptId) {
        const timing = await recoveredTiming(
          directory,
          job.runId,
          job.provider,
        );
        if (timing) Object.assign(value, timing);
      }
      value.state = confirmed;
      value.steering = false;
      value.interactions = value.interactions.map(
        (request: Record<string, unknown>) =>
          ["pending", "submitting"].includes(String(request.status))
            ? { ...request, status: "expired" }
            : request,
      );
      // A pre-dispatch failure leaves the initial pending snapshot behind.
      // Only positive non-submission evidence rules out files on the device.
      if (job.notSubmitted && !value.attemptId && !value.outputs?.length)
        value.outputsState = "none";
      else if (
        !value.outputProgress &&
        (!value.outputsState || value.outputsState === "pending")
      )
        value.outputsState = "unconfirmed";
    }
    value.outputsState ??= value.outputs?.length ? "available" : "none";
    // Output content lives behind a separate authenticated endpoint.
    return {
      ...value,
      canCheckOutputs:
        (confirmed === "cancelled" || confirmed === "failed") &&
        (!job.notSubmitted || Boolean(value.attemptId)) &&
        value.outputsState === "none" &&
        !value.outputsChecked &&
        // A steering flag alone can be present even when the provider never started.
        Boolean(
          value.historyBefore ||
          value.events?.some(
            (entry: { type: string }) => entry.type === "event",
          ),
        ),
      outputs: (value.outputs ?? []).map((output: Record<string, unknown>) => {
        const metadata = { ...output };
        delete metadata.contentBase64;
        return metadata;
      }),
    };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw new HostRequestError("原运行的过程暂不可读取。");
  }
}

/** Return tool identities only. An unidentified rejection must remain distinguishable from no rejection. */
export function rejectedPermissionTools(
  interactions: Array<{
    decision?: string | { optionId?: string; action?: string };
    options?: Array<{ optionId: string; kind: string }>;
    details?: {
      nativeMcpToolCall?: { server: string; tool: string };
      _meta?: { claudeCode?: { toolName?: string } };
    };
  }>,
) {
  const result = new Set<string | null>();
  for (const { decision, options, details } of interactions) {
    const choice =
      typeof decision === "object" && decision ? decision : undefined;
    const kind =
      choice?.optionId &&
      options?.find((o) => o.optionId === choice.optionId)?.kind;
    if (choice?.optionId && !kind) {
      result.add(null);
      continue;
    }
    if (
      decision !== "deny" &&
      kind !== "reject_once" &&
      kind !== "reject_always" &&
      choice?.action !== "decline" &&
      choice?.action !== "cancel"
    )
      continue;
    const native = details?.nativeMcpToolCall;
    const name =
      native?.server && native.tool
        ? `mcp__${native.server}__${native.tool}`
        : details?._meta?.claudeCode?.toolName;
    result.add(
      typeof name === "string" && /^[\w.-]{1,512}$/.test(name) ? name : null,
    );
  }
  return [...result];
}

export async function sendHostControl(
  agent: MatrixClient,
  roomId: string,
  eventId: string,
  input: {
    id: string;
    runId: string;
    kind: "steer" | "stop" | "respond";
    queueId?: string;
    text?: string;
    requestId?: string;
    response?: unknown;
  },
  beforeAccept?: () => Promise<void>,
) {
  const { directory } = jobLocation(agent, roomId, eventId);
  const folder = resolve(directory, "commands");
  await mkdir(folder, { recursive: true, mode: 0o700 });
  const payload = JSON.stringify(input);
  const fingerprint = createHash("sha256").update(payload).digest("hex");
  const path = resolve(folder, `${input.id}.json`);
  const release = await lockfile.lock(folder, {
    retries: { retries: 5, minTimeout: 10, maxTimeout: 100 },
  });
  try {
    try {
      const original = JSON.parse(await readFile(path, "utf8"));
      if (original.fingerprint !== fingerprint)
        throw new HostRequestError("同一操作编号不能用于不同内容。");
      return { accepted: true, id: input.id, reused: true };
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    const activity = await readHostActivity(agent, roomId, eventId);
    if (
      !activity ||
      activity.runId !== input.runId ||
      activity.state !== "running"
    )
      throw new HostRequestError("原运行当前不能接收操作，请刷新核对。");
    if (input.kind === "steer" && !activity.steering)
      throw new HostRequestError("原运行当前不支持补充。");
    if (beforeAccept) await beforeAccept();
    // The SDK reader can only see a complete command, including after a crash.
    await writeFileAtomic(
      path,
      JSON.stringify({ ...input, fingerprint, attemptId: activity.attemptId }),
      {
        mode: 0o600,
      },
    );
    return { accepted: true, id: input.id, reused: false };
  } finally {
    await release();
  }
}
