import { fork } from "node:child_process";
import { localRoot } from "../src/local-root.mjs";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";
import lockfile from "proper-lockfile";
import writeFileAtomic from "write-file-atomic";
import { currentAttempt } from "./continuation.js";
import {
  outputIssue,
  type OutputCollection,
  type OutputProgress,
  type StoredOutput,
} from "./output-transfer.mjs";
import { readExecution } from "./shared-execution.mjs";
import type { MatrixClient } from "matrix-js-sdk";
import {
  HostRequestError,
  inspectHostRequest,
  jobLocation,
} from "./execution-host.js";

/** Read-only collection from the original run. Never prepares or executes again. */
export async function retrieveHostOutputs(
  agent: MatrixClient,
  roomId: string,
  eventId: string,
  runId: string,
  background = false,
) {
  const job = await inspectHostRequest(agent, roomId, eventId);
  if (
    !job ||
    job.runId !== runId ||
    !["replied", "completed", "failed", "cancelled"].includes(job.state)
  )
    throw new HostRequestError("请先确认原运行已结束。");
  const { directory, scope } = jobLocation(agent, roomId, eventId);
  if (!background) return collect(directory, job);

  // A browser only waits for admission. The worker keeps the original lock
  // and can share its device connection with other runs after the tab closes.
  await new Promise<void>((accept, reject) => {
    const child = fork(new URL(import.meta.url), [scope, runId], {
      execArgv: import.meta.filename.endsWith(".ts")
        ? ["--import", import.meta.resolve("tsx")]
        : [],
      cwd: localRoot,
      stdio: ["ignore", "ignore", "ignore", "ipc"],
      detached: true,
    });
    let settled = false;
    const deadline = setTimeout(() => finish(false), 10000);
    function finish(ok: boolean) {
      if (settled) return;
      settled = true;
      clearTimeout(deadline);
      if (child.connected) child.disconnect();
      child.unref();
      if (ok) accept();
      else
        reject(new HostRequestError("无法确认补取是否已开始，请查看原运行。"));
    }
    child.once("message", (value) => finish(value === "accepted"));
    child.once("error", () => finish(false));
    child.once("exit", () => finish(false));
  });
  return { accepted: true, threadRootId: job.threadRootId ?? null };
}

type Original = {
  runId: string;
  nodeId?: string | undefined;
  provider?: string | undefined;
};
async function collect(directory: string, job: Original, started?: () => void) {
  const { runId } = job;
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
    const activity = JSON.parse(
      await readFile(resolve(directory, "activity.json"), "utf8"),
    );
    if (
      activity.runId !== runId ||
      (activity.attemptId ?? runId) !== attempt.runId
    )
      throw new HostRequestError("原过程与成果不一致。");
    const save = async (progress?: OutputProgress) => {
      activity.outputProgress = progress;
      activity.revision++;
      await writeFileAtomic(
        resolve(directory, "activity.json"),
        JSON.stringify(activity),
        { mode: 0o600 },
      );
    };
    delete activity.outputsIssue;
    activity.outputsState = "pending";
    await save({ stage: "preparing" });
    started?.();
    let collection: OutputCollection;
    try {
      const result = await readExecution({
        kind: "outputs",
        onProgress: save,

        receipt: resolve(attempt.folder, "execution-receipt.json"),
        runId: attempt.runId,
        nodeId: job.nodeId,
        provider: job.provider,
      });
      collection = result;
    } catch (error) {
      if (
        error instanceof Error &&
        error.message === "receipt_identity_conflict"
      ) {
        activity.outputsState = "unconfirmed";
        await save();
        throw new HostRequestError("原成果的执行身份不一致。");
      }
      collection = { outputs: [], issue: outputIssue(error) };
    }
    const { issue, outputs } = collection;
    if (issue && activity.outputs?.length) {
      const previous: StoredOutput[] = JSON.parse(
        await readFile(resolve(directory, "outputs.json"), "utf8"),
      );
      for (const file of previous) {
        if (!outputs.some((next) => next.reference === file.reference))
          outputs.push(file);
      }
    }
    if (outputs.length) {
      if (issue)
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
    }
    activity.outputsIssue = issue;
    activity.outputsChecked = true;
    activity.outputsState = issue
      ? "unconfirmed"
      : activity.outputs.length
        ? "available"
        : "none";
    await save();
    return { count: activity.outputs.length, issue };
  } finally {
    await release();
  }
}

if (
  process.argv[1] &&
  pathToFileURL(process.argv[1]).href === import.meta.url &&
  process.send
) {
  const [, , scope, runId] = process.argv;
  const accepted = () => {
    if (process.connected) process.send?.("accepted", () => {});
  };
  void (async () => {
    if (!scope || !/^[a-f0-9]{64}$/.test(scope) || !runId)
      throw new Error("invalid_run");
    const directory = resolve(localRoot, ".local/agent-host", scope);
    const job = JSON.parse(
      await readFile(resolve(directory, "job.json"), "utf8"),
    );
    if (job.scope !== scope || job.runId !== runId)
      throw new Error("invalid_run");
    try {
      await collect(directory, job, accepted);
    } catch (error) {
      // A second tab may already be following the same retrieval.
      const current = JSON.parse(
        await readFile(resolve(directory, "activity.json"), "utf8"),
      );
      if (
        current.runId === runId &&
        current.outputProgress &&
        (await lockfile.check(directory))
      )
        return accepted();
      throw error;
    }
  })().catch(() => {
    if (process.connected) process.send?.("failed", () => {});
    process.exitCode = 1;
  });
}
