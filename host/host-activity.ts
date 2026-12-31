import { applySyncedHistory } from "./activity-sync.js";
import { currentAttempt } from "./continuation.js";
import { outputReferences } from "./output-transfer.mjs";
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

// Reconcile only the read projection. Never rewrite an interrupted worker's
// snapshot or treat the absence of transferred files as proof of no delivery.
async function recoveredActivity(
  directory: string,
  job: {
    runId: string;
    provider?: string | undefined;
    nodeId?: string | undefined;
  },
  attemptId: string | undefined,
  checkOutputs: boolean,
) {
  const status = await readFile(
    resolve(directory, "status.stdout.json"),
    "utf8",
  )
    .then((text) => JSON.parse(text))
    .catch(() => null);
  if (
    !job.provider ||
    status?.runId !== job.runId ||
    status.provider !== job.provider ||
    (status.nodeId !== undefined && status.nodeId !== job.nodeId) ||
    status.attemptId !== attemptId ||
    status.state !== "completed" ||
    (status.result?.runId !== undefined &&
      status.result.runId !== (attemptId ?? job.runId))
  )
    return;
  const recovered: {
    startedAt?: string;
    finishedAt?: string;
    outputsState?: "none";
  } = {};
  // A continuation's last attempt alone cannot time the entire job.
  const { startedAt, finishedAt } = status.timing ?? {};
  if (
    !attemptId &&
    Number.isSafeInteger(startedAt) &&
    Number.isSafeInteger(finishedAt) &&
    startedAt > 0 &&
    finishedAt >= startedAt &&
    Number.isFinite(new Date(finishedAt).getTime())
  )
    Object.assign(recovered, {
      startedAt: new Date(startedAt).toISOString(),
      finishedAt: new Date(finishedAt).toISOString(),
    });
  const result = status.result;
  if (
    checkOutputs &&
    status.detailsExpired === false &&
    result?.state === "completed" &&
    result.runId === (attemptId ?? job.runId) &&
    Array.isArray(result.messages) &&
    result.messages.some(
      (m: { phase?: string; text?: string }) =>
        m?.phase === "final_answer" &&
        typeof m.text === "string" &&
        m.text.trim(),
    )
  ) {
    try {
      const attempt = await currentAttempt(directory, job.runId);
      if (attempt.runId !== result.runId) return recovered;
      const input = JSON.parse(
        await readFile(resolve(attempt.folder, "execution-input.json"), "utf8"),
      );
      // Match the normal execution path, including explicitly declared files.
      if (
        input.runId === attempt.runId &&
        input.provider === job.provider &&
        !outputReferences(
          input.outputDirectory,
          result.messages,
          input.deliveryFile,
        ).size
      )
        recovered.outputsState = "none";
    } catch {
      // Leave incomplete or mismatched receipts available for manual checks.
    }
  }
  return recovered;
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
      const checkOutputs =
        !value.outputProgress &&
        !value.outputsIssue &&
        !value.outputs?.length &&
        (!value.outputsState ||
          value.outputsState === "pending" ||
          value.outputsState === "unconfirmed");
      if (
        confirmed === "completed" &&
        (checkOutputs || (!value.finishedAt && !value.attemptId))
      ) {
        const recovered = await recoveredActivity(
          directory,
          job,
          value.attemptId,
          checkOutputs,
        );
        if (recovered?.outputsState)
          value.outputsState = recovered.outputsState;
        if (!value.finishedAt && recovered?.finishedAt) {
          value.startedAt = recovered.startedAt;
          value.finishedAt = recovered.finishedAt;
        }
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
