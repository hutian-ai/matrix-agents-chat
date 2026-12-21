import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import lockfile from "proper-lockfile";
import writeFileAtomic from "write-file-atomic";
import { currentAttempt } from "./continuation.js";
import { readSharedDock } from "./shared-execution.mjs";
import type { MatrixClient } from "matrix-js-sdk";
import {
  HostRequestError,
  inspectHostRequest,
  jobLocation,
} from "./dock-host.js";

/** Read-only collection from the original run. Never prepares or executes again. */
export async function retrieveHostOutputs(
  agent: MatrixClient,
  roomId: string,
  eventId: string,
  runId: string,
) {
  const job = await inspectHostRequest(agent, roomId, eventId);
  if (
    !job ||
    job.runId !== runId ||
    !["replied", "completed", "failed", "cancelled"].includes(job.state)
  )
    throw new HostRequestError("请先确认原运行已结束。");
  const { directory } = jobLocation(agent, roomId, eventId);
  // Coordinate with the writer of this run's activity, including another retrieval.
  const release = await lockfile
    .lock(directory)
    .catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ELOCKED")
        throw new HostRequestError("原工作正在保存结果，请稍后核对。");
      throw error;
    });
  try {
    const attempt = await currentAttempt(directory, runId);
    const outputs = await readSharedDock({
      kind: "outputs",
      config: resolve(directory, "dock-client.json"),
      receipt: resolve(attempt.folder, "dock-receipt.json"),
      runId: attempt.runId,
      nodeId: job.nodeId,
      provider: job.provider,
    });
    const activity = JSON.parse(
      await readFile(resolve(directory, "activity.json"), "utf8"),
    );
    if (
      activity.runId !== runId ||
      (activity.attemptId ?? runId) !== attempt.runId
    )
      throw new HostRequestError("原过程与成果不一致。");
    await writeFileAtomic(
      resolve(directory, "outputs.json"),
      JSON.stringify(outputs),
      { mode: 0o600 },
    );
    activity.outputs = outputs.map(({ reference, name, sha256 }) => ({
      reference,
      name,
      sha256,
    }));
    activity.outputsState = outputs.length ? "available" : "none";
    activity.revision++;
    await writeFileAtomic(
      resolve(directory, "activity.json"),
      JSON.stringify(activity),
      { mode: 0o600 },
    );
    return { count: outputs.length };
  } catch (error) {
    const reason = (error as Error).message;
    if (reason === "receipt_identity_conflict")
      throw new HostRequestError("原成果的执行身份不一致。");
    if (reason === "device_offline")
      throw new HostRequestError("原执行设备当前离线。");
    if (reason === "execution_unconfirmed")
      throw new HostRequestError("原运行终态或成果尚未确认。");
    throw error;
  } finally {
    await release();
  }
}
