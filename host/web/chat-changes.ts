import { historySync } from "../activity-sync.js";
import { randomUUID } from "node:crypto";
import { mkdir, watch } from "node:fs/promises";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { Method, type ISyncResponse, type MatrixClient } from "matrix-js-sdk";

// A cursor is an invalidation hint. Room history, receipts and execution
// records are always read through their normal authorized endpoints.
export async function chatChanges(client: MatrixClient, local: string) {
  const generation = randomUUID();
  const stop = new AbortController();
  let revision = 0,
    allRooms = 0;
  const rooms = new Map<string, number>();
  const listeners = new Set<() => void>();
  function changed(ids?: string[]) {
    revision++;
    if (ids) for (const id of ids) rooms.set(id, revision);
    else allRooms = revision;
    for (const notify of listeners) notify();
  }

  async function observeMatrix() {
    let since: string | undefined;
    const filter = JSON.stringify({
      presence: { types: [] },
      to_device: { types: [] },
      account_data: { types: [] },
      room: {
        timeline: {
          types: [
            "m.room.message",
            "m.room.redaction",
            "m.room.member",
            "m.room.name",
            "m.room.topic",
            "m.room.encryption",
            "m.room.create",
          ],
          limit: 1,
        },
        account_data: { types: ["m.fully_read", "m.tag"] },
        ephemeral: { types: [] },
      },
    });
    while (!stop.signal.aborted) {
      try {
        const batch: ISyncResponse = await client.http.authedRequest(
          Method.Get,
          "/sync",
          {
            ...(since ? { since } : {}),
            timeout: since ? 30000 : 0,
            set_presence: "offline",
            filter,
          },
          undefined,
          { abortSignal: stop.signal, localTimeoutMs: 40000 },
        );
        const updates = batch.rooms;
        const ids = Object.entries(updates?.join ?? {})
          .filter(
            ([, room]) =>
              room.timeline?.limited ||
              room.timeline?.events?.length ||
              room.state?.events?.length ||
              room.account_data?.events?.length,
          )
          .map(([id]) => id);
        ids.push(
          ...Object.keys(updates?.leave ?? {}),
          ...Object.keys(updates?.invite ?? {}),
        );
        if (!since)
          changed(); // Reconcile changes during initial subscription or recovery.
        else if (ids.length) changed(ids);
        since = batch.next_batch;
      } catch {
        if (stop.signal.aborted) return;
        since = undefined;
        await delay(2000, undefined, { signal: stop.signal });
      }
    }
  }

  const paths = ["agent-host", "host-worker"];
  await Promise.all(
    paths.map((path) =>
      mkdir(resolve(local, path), { recursive: true, mode: 0o700 }),
    ),
  );
  const history = historySync(resolve(local, "agent-host"));
  // Native workers write atomically in independent processes. Ignore token
  // deltas here; the per-run activity subscription already delivers those.
  async function observeWorkers(path: string) {
    while (!stop.signal.aborted) {
      try {
        for await (const { filename } of watch(resolve(local, path), {
          recursive: true,
          signal: stop.signal,
        })) {
          if (path === "agent-host" && filename) {
            const [scope, name] = filename.split(/[/\\]/);
            if (
              scope &&
              [
                "attention.json",
                "observation.json",
                "job.json",
                "dock-receipt.json",
              ].includes(name ?? "")
            )
              history.schedule(scope);
          }
          if (
            filename &&
            /(?:^|[/\\])(?:active|job|attention|observation|activity-synced)\.json$|(?:^|[/\\])queue[/\\][\da-f-]+\.json$/.test(
              filename,
            )
          )
            changed();
        }
      } catch {
        if (stop.signal.aborted) return;
      }
      if (path === "agent-host") await history.scan().catch(() => {});
      changed();
      await delay(2000, undefined, { signal: stop.signal });
      changed();
    }
  }
  for (const path of paths) void observeWorkers(path).catch(() => {});
  await history.scan();
  void observeMatrix().catch(() => {});
  function cursor(room?: string) {
    return (
      generation +
      ":" +
      (room ? Math.max(allRooms, rooms.get(room) ?? 0) : revision)
    );
  }
  return {
    close: () => {
      history.close();
      stop.abort();
    },
    async wait(previous: string, signal: AbortSignal, room?: string) {
      if (cursor(room) === previous && !signal.aborted) {
        await new Promise<void>((done) => {
          const finish = () => {
            clearTimeout(timer);
            listeners.delete(notify);
            signal.removeEventListener("abort", finish);
            done();
          };
          const notify = () => {
            if (cursor(room) !== previous) finish();
          };
          const timer = setTimeout(finish, 24000);
          listeners.add(notify);
          signal.addEventListener("abort", finish, { once: true });
        });
      }
      return { cursor: cursor(room) };
    },
  };
}
