import { readFile, readdir } from "node:fs/promises";
import { basename, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import lockfile from "proper-lockfile";
import writeFileAtomic from "write-file-atomic";
import {
  appendActivityEvent,
  type ActivityPage,
  type PublicEvent,
} from "./activity-events.mjs";
import { readSharedDock } from "./shared-execution.mjs";

type Identity = { runId: string; nodeId: string; provider: string };
type Job = Identity & {
  scope: string;
  version: number;
  interactive: boolean;
  connectionFile: string;
};
type Activity = {
  attemptId?: string;
  attemptStart?: number;
  runId: string;
  revision: number;
  state: string;
  events: PublicEvent[];
  historyTruncated: boolean;
  historyBefore?: number;
};
type Checkpoint = Identity & {
  after: number;
  status:
    | "pending"
    | "verified"
    | "restored"
    | "expired"
    | "absent"
    | "truncated"
    | "conflict";
  events?: PublicEvent[];
};
type Replay = Pick<
  Activity,
  "runId" | "events" | "historyBefore" | "attemptId"
> & {
  after: number;
  offset: number;
};

async function read<T>(
  directory: string,
  name: string,
): Promise<T | undefined> {
  try {
    return JSON.parse(await readFile(resolve(directory, name), "utf8"));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
    throw error;
  }
}
const write = (directory: string, name: string, value: unknown) =>
  writeFileAtomic(resolve(directory, name), JSON.stringify(value), {
    mode: 0o600,
  });

// Never touch the worker's ledger, controls, approvals, attachments or reply.
// Only the public timeline is replaced, after all older pages are durable.
export async function applySyncedHistory(
  directory: string,
  activity: Activity,
) {
  const replay = await read<Replay>(directory, "activity-synced.json");
  if (
    !replay ||
    replay.runId !== activity.runId ||
    replay.attemptId !== activity.attemptId
  )
    return;
  activity.events = replay.events;
  activity.revision += replay.offset;
  activity.historyTruncated = false;
  if (replay.historyBefore) activity.historyBefore = replay.historyBefore;
  else delete activity.historyBefore;
}

async function localEvents(directory: string, activity: Activity) {
  const pages = [activity.events.filter((e) => e.type === "event")];
  let cursor =
    activity.historyBefore ??
    (activity.historyTruncated ? activity.events[0]?.sequence : undefined);
  let missing = false;
  while (cursor) {
    const page = await read<ActivityPage>(
      directory,
      `activity-before-${cursor}.json`,
    );
    if (!page) {
      missing = true;
      break;
    }
    if (
      page.runId !== activity.runId ||
      page.before !== cursor ||
      (page.nextBefore !== null && page.nextBefore >= cursor)
    )
      throw new Error("history_identity_conflict");
    pages.push(page.events);
    cursor = page.nextBefore ?? undefined;
  }
  return { events: pages.reverse().flat(), missing };
}

// The wire callback has no durable sequence. Match in order, never by a
// set of payloads: a command can legitimately emit the same line twice.
function matches(local: PublicEvent, remote: PublicEvent) {
  const a = local.payload,
    b = remote.payload;
  if (isDeepStrictEqual(a, b)) return true;
  if (a.type !== b.type) return false;
  if (
    a.type === "text_delta" &&
    typeof a.text === "string" &&
    typeof b.text === "string"
  ) {
    return (
      a.messageId === b.messageId &&
      a.stream === b.stream &&
      a.phase === b.phase &&
      b.text.startsWith(a.text)
    );
  }
  if (
    a.type === "codex_event" &&
    a.stage === "updated" &&
    b.stage === "updated"
  ) {
    const x = a.item as { type?: string; id?: string } | undefined;
    const y = b.item as typeof x;
    return (
      x?.type === "reasoning" &&
      y?.type === "reasoning" &&
      !!x.id &&
      x.id === y.id
    );
  }
  return false;
}

async function publish(
  directory: string,
  activity: Activity,
  events: PublicEvent[],
  after: number,
) {
  const local = await localEvents(directory, activity);
  // Earlier attempts have already been reconciled before hand-off. Only
  // compare this device receipt with the suffix that belongs to it.
  if (activity.attemptId) {
    if (!activity.attemptStart || local.missing) return "conflict";
    events = [
      ...local.events.filter((e) => e.sequence <= activity.attemptStart!),
      ...events,
    ];
  }
  let index = 0,
    changed = local.missing || local.events.length !== events.length;
  for (const row of events) {
    const seen = local.events[index];
    if (!seen || !matches(seen, row)) continue;
    if (!isDeepStrictEqual(seen.payload, row.payload)) changed = true;
    else row.at = seen.at;
    index++;
  }
  // A device with less history than this Mac must never erase local rows.
  if (index !== local.events.length) return "conflict";
  if (!changed) return "verified";
  const previous = await read<Replay>(directory, "activity-synced.json");
  if (
    previous?.runId === activity.runId &&
    previous.attemptId === activity.attemptId &&
    previous.after === after
  )
    return "restored";
  // Allocate fresh cursors. Readers of the old snapshot can finish paging
  // through its immutable files even if publication is interrupted.
  const start = activity.revision + (previous?.offset ?? 0) + 1;
  const rows = events.map((row, i) => ({ ...row, sequence: start + i }));
  let nextBefore: number | null = null,
    pos = 0;
  while (rows.length - pos > 300) {
    const before = rows[pos + 100]!.sequence;
    await write(directory, `activity-before-${before}.json`, {
      runId: activity.runId,
      before,
      nextBefore,
      events: rows.slice(pos, pos + 100),
    });
    pos += 100;
    nextBefore = before;
  }
  await write(directory, "activity-synced.json", {
    runId: activity.runId,
    attemptId: activity.attemptId,
    after,
    offset: start + rows.length,
    events: rows.slice(pos),
    historyBefore: nextBefore,
  });
  return "restored";
}

// The worker already owns the job lock. Seal all of the interrupted
// attempt, including events that never made it through live callbacks.
export async function sealInterruptedHistory(
  directory: string,
  runId: string,
  history: unknown[],
) {
  const activity = await read<Activity>(directory, "activity.json");
  if (!activity || (activity.attemptId ?? activity.runId) !== runId)
    return false;
  const events: PublicEvent[] = [];
  for (const payload of history)
    appendActivityEvent(events, "event", payload, events.length + 1, "");
  return (await publish(directory, activity, events, -1)) !== "conflict";
}

// A worker holds this job's lock for the duration of the live callback stream.
// Never wait on the network with a job lock, or contend with an active writer.
async function syncBatch(directory: string) {
  const job = await read<Job>(directory, "job.json");
  if (
    !job ||
    job.scope !== basename(directory) ||
    job.version !== 1 ||
    !job.interactive ||
    job.connectionFile !== "dock-client.json" ||
    !job.nodeId ||
    !job.provider ||
    !job.runId
  )
    return "done";
  if (await lockfile.check(directory)) return "busy";
  const activity = await read<Activity>(directory, "activity.json");
  if (!activity || activity.runId !== job.runId || activity.state === "queued")
    return "done";
  const { nodeId, provider } = job;
  const runId = activity.attemptId ?? job.runId;
  if (activity.attemptId && !/^[a-f0-9-]{36}$/.test(runId)) return "done";
  const attempt = activity.attemptId
    ? resolve(directory, "attempts", runId)
    : directory;
  const identity = { runId, nodeId, provider };
  const file = "activity-sync.json";
  const saved = await read<Checkpoint>(attempt, file);
  if (
    saved &&
    (saved.runId !== runId ||
      saved.nodeId !== nodeId ||
      saved.provider !== provider ||
      saved.status !== "pending")
  )
    return "done";
  const after = saved?.after ?? 0;
  const batch = await readSharedDock({
    ...identity,
    kind: "historySync",
    after,
    config: resolve(directory, job.connectionFile),
    receipt: resolve(attempt, "dock-receipt.json"),
  });
  if ("unavailable" in batch || batch.truncated) {
    await write(attempt, file, {
      ...identity,
      after,
      status: "unavailable" in batch ? batch.unavailable : "truncated",
    });
    return "done";
  }
  const events = saved?.events ?? [];
  for (const entry of batch.entries)
    appendActivityEvent(events, "event", entry.payload, entry.sequence, "");
  const checkpoint = { ...identity, after: batch.after };
  if (!batch.drained || batch.state === "running") {
    if (!saved || batch.after !== after)
      await write(attempt, file, {
        ...checkpoint,
        status: "pending",
        events,
      });
    return batch.drained ? "busy" : "more";
  }
  if (await lockfile.check(directory)) return "busy";
  const current = await read<Activity>(directory, "activity.json");
  if (
    current?.runId !== job.runId ||
    current.attemptId !== activity.attemptId ||
    current.revision !== activity.revision
  )
    return "busy";
  const status = await publish(directory, activity, events, batch.after);
  await write(attempt, file, { ...checkpoint, status });
  return "done";
}

// Only one bounded batch at a time, sharing the worker's original Dock client.
// Startup also finds runs whose worker or host died before a terminal notice.
export function historySync(root: string) {
  const queue = new Map<string, { due: number; wait: number }>();
  let closed = false,
    working = false;
  function schedule(scope: string) {
    if (!closed && /^[a-f0-9]{64}$/.test(scope) && !queue.has(scope)) {
      queue.set(scope, { due: Date.now(), wait: 2000 });
      wake();
    }
  }
  async function scan() {
    for (const scope of await readdir(root)) schedule(scope);
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  function wake() {
    if (closed || working || timer || !queue.size) return;
    timer = setTimeout(() => {
      timer = undefined;
      void pump();
    }, 500);
    timer.unref();
  }
  async function pump() {
    working = true;
    try {
      // Drain already verified jobs quickly on startup. Yield between
      // network batches so UI and live workers can use the same connection.
      for (const [scope, item] of queue) {
        if (closed) break;
        if (item.due > Date.now()) continue;
        queue.delete(scope);
        const result = await syncBatch(resolve(root, scope)).catch(
          () => "retry",
        );
        if (result === "done") continue;
        if (!closed) {
          const delay =
            result === "retry" ? item.wait : result === "more" ? 0 : 5000;
          queue.set(scope, {
            due: Date.now() + delay,
            wait: Math.min(60000, delay * 2 || 2000),
          });
        }
        break;
      }
    } finally {
      working = false;
      wake();
    }
  }
  return {
    scan,
    schedule,
    close() {
      closed = true;
      clearTimeout(timer);
    },
  };
}
