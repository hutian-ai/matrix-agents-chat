import { access, appendFile, readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
const root = resolve(import.meta.dirname, "..");
export class HostRequestError extends Error {}
export function jobLocation(_agent, room, event) {
  return { directory: resolve(root, "records", room, event) };
}
// This executor only writes worker observations, never a device job.
export async function inspectHostRequest() {
  return null;
}
export async function runHostRequest({ event, context }) {
  await appendFile(
    resolve(root, "runs"),
    JSON.stringify({ event, prior: context?.continuationReplyId }) + "\n",
  );
  while (
    await access(resolve(root, "hold-execution")).then(
      () => true,
      () => false,
    )
  )
    await delay(10);
  const state = await readFile(resolve(root, "outcome-" + event), "utf8").catch(
    () => "replied",
  );
  return {
    state,
    runId: event,
    ...(state === "queued" ? { waitReason: "device_busy" } : {}),
    ...(state === "replied" ? { replyEventId: "reply-" + event } : {}),
  };
}
