import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import writeFileAtomic from "write-file-atomic";
import {
  appendActivityEvent,
  type ActivityPage,
  type PublicEvent,
} from "./activity-events.mjs";
import { readSharedDock } from "./shared-execution.mjs";

type OriginalRun = {
  runId: string;
  nodeId?: string | undefined;
  provider?: string | undefined;
};

const recovering = new Map<string, Promise<boolean>>();
const pageFile = (directory: string, before: number) =>
  resolve(directory, `activity-before-${before}.json`);

// Old hosts discarded the start of a run. Only join Dock's observations
// when the entire retained public suffix agrees after the same projection.
// Dock's sequence includes other runs and carries no wall-clock timestamps.
async function recoverPrefix(
  directory: string,
  job: OriginalRun,
  before: number,
  tail: PublicEvent[],
) {
  const history = await readSharedDock({
    ...job,
    kind: "history",
    config: resolve(directory, "dock-client.json"),
    receipt: resolve(directory, "dock-receipt.json"),
  });
  if (!history || history.truncated) return false;
  const events: PublicEvent[] = [];
  for (const payload of history.events)
    appendActivityEvent(events, "event", payload, events.length + 1, "");
  const offset = events.length - tail.length;
  if (
    !tail.length ||
    offset < 0 ||
    offset >= before ||
    !tail.every((entry, i) =>
      isDeepStrictEqual(entry.payload, events[offset + i]?.payload),
    )
  )
    return false;
  events.length = offset;
  // These are ordering keys for the recovered prefix, not Dock IDs.
  let nextBefore: number | null = null;
  for (let start = 0; start < offset || start === 0; start += 100) {
    const end = Math.min(start + 100, offset);
    const cursor = end === offset ? before : events[end]!.sequence;
    const page: ActivityPage = {
      runId: job.runId,
      before: cursor,
      nextBefore,
      events: events.slice(start, end),
    };
    await writeFileAtomic(pageFile(directory, cursor), JSON.stringify(page), {
      mode: 0o600,
    });
    nextBefore = cursor;
  }
  return true;
}

export async function readActivityPage(
  directory: string,
  job: OriginalRun,
  activity: { historyTruncated: boolean; events: PublicEvent[] },
  before: number,
): Promise<ActivityPage | null> {
  const path = pageFile(directory, before);
  let text: string;
  try {
    text = await readFile(path, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    if (!activity.historyTruncated || before !== activity.events[0]?.sequence)
      return null;
    let pending = recovering.get(path);
    if (!pending) {
      pending = recoverPrefix(
        directory,
        job,
        before,
        activity.events.filter((e) => e.type === "event"),
      ).finally(() => recovering.delete(path));
      recovering.set(path, pending);
    }
    if (!(await pending)) return null;
    text = await readFile(path, "utf8");
  }
  const page: ActivityPage = JSON.parse(text);
  if (
    page.runId !== job.runId ||
    page.before !== before ||
    (page.nextBefore !== null &&
      !(page.nextBefore > 0 && page.nextBefore < before)) ||
    !page.events.every(
      (entry, i) =>
        entry.type === "event" &&
        entry.sequence < before &&
        entry.sequence > (page.events[i - 1]?.sequence ?? 0),
    )
  )
    return null;
  return page;
}
