import { historySync } from "../activity-sync.js";
import { randomUUID } from "node:crypto";
import { mkdir, readFile, watch } from "node:fs/promises";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

// A cursor is an invalidation hint. Room history, receipts and execution
// records are always read through their normal authorized endpoints.
export async function chatChanges(
  local: string,
  scopeFor: (
    agentId: string,
    roomId: string,
    eventId: string,
  ) => string | undefined,
) {
  const generation = randomUUID();
  const stop = new AbortController();
  let revision = 0,
    allRooms = 0;
  const rooms = new Map<string, number>();
  const listeners = new Set<() => void>();
  let directoryRevision = 0;
  let directoryReset = 0;
  const previews = new Map<string, number>();
  function changed(ids?: string[], directory = true, previewIds?: string[]) {
    revision++;
    if (directory) {
      directoryRevision = revision;
      if (previewIds) for (const id of previewIds) previews.set(id, revision);
      if (!previewIds || previews.size > 512) {
        directoryReset = revision;
        previews.clear();
      }
    }
    if (ids) for (const id of ids) rooms.set(id, revision);
    else allRooms = revision;
    for (const notify of listeners) notify();
  }

  // Execution observers share the file watchers but ignore Matrix updates,
  // raw activity deltas and replay bookkeeping. A cursor grants no access.
  let workerRevision = 0;
  let allWorkers = 0;
  let scopeFloor = 0;
  const workerRooms = new Map<string, number>();
  const scopes = new Map<string, number>();
  function workerUpdate(
    room?: string,
    scope?: string,
    replay = false,
    directory = true,
  ) {
    if (!replay) {
      workerRevision++;
      if (!room) allWorkers = workerRevision;
      else {
        workerRooms.set(room, workerRevision);
        if (scope) {
          scopes.set(scope, workerRevision);
          if (scopes.size > 4096) {
            scopeFloor = workerRevision;
            scopes.clear();
          }
        } else {
          // An older worker may have no recoverable execution key.
          scopeFloor = workerRevision;
        }
      }
    }
    const affected = room ? [room] : undefined;
    changed(affected, directory, affected);
  }

  const paths = ["agent-host", "host-worker"];
  await Promise.all(
    paths.map((path) =>
      mkdir(resolve(local, path), { recursive: true, mode: 0o700 }),
    ),
  );
  const history = historySync(resolve(local, "agent-host"));
  // active.json is removed on completion. Remember its last room for the
  // unlink notification; older workers and unreadable records invalidate all.
  const activeRooms = new Map<
    string,
    { roomId: string; scope: string | undefined }
  >();
  async function workerChanged(path: string, filename: string) {
    const active = filename.endsWith("active.json");
    const replay = filename.endsWith("activity-synced.json");
    // Previews only display active/approval state. A queue reorder, a device
    // receipt or a history replay must not reload every tab's directory.
    const directory = active || filename.endsWith("attention.json");
    const folder = filename.split(/[/\\]/)[0];
    const jobScope =
      path === "agent-host" && folder && /^[a-f0-9]{64}$/.test(folder)
        ? folder
        : undefined;
    const file =
      path === "agent-host"
        ? resolve(local, path, filename.split(/[/\\]/)[0]!, "job.json")
        : resolve(local, path, filename);
    try {
      const { roomId, agentId, eventId } = JSON.parse(
        await readFile(file, "utf8"),
      );
      if (typeof roomId === "string" && roomId.startsWith("!")) {
        const scope =
          jobScope ??
          (typeof agentId === "string" && typeof eventId === "string"
            ? scopeFor(agentId, roomId, eventId)
            : undefined);
        if (active) activeRooms.set(file, { roomId, scope });
        workerUpdate(roomId, scope, replay, directory);
        return;
      }
    } catch {
      const previous = activeRooms.get(file);
      if (previous) {
        activeRooms.delete(file);
        workerUpdate(previous.roomId, previous.scope);
        return;
      }
    }
    workerUpdate(undefined, undefined, replay, directory);
  }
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
                "execution-receipt.json",
              ].includes(name ?? "")
            )
              history.schedule(scope);
          }
          if (
            filename &&
            /(?:^|[/\\])(?:active|job|attention|observation|execution-receipt|activity-synced)\.json$|(?:^|[/\\])queue[/\\][\da-f-]+\.json$/.test(
              filename,
            )
          )
            await workerChanged(path, filename);
        }
      } catch {
        if (stop.signal.aborted) return;
      }
      if (path === "agent-host") await history.scan().catch(() => {});
      workerUpdate();
      await delay(2000, undefined, { signal: stop.signal });
      workerUpdate();
    }
  }
  for (const path of paths) void observeWorkers(path).catch(() => {});
  await history.scan();

  function cursor(room?: string) {
    return (
      generation +
      ":" +
      (room ? Math.max(allRooms, rooms.get(room) ?? 0) : directoryRevision)
    );
  }
  return {
    matrix: (ids?: string[], previewIds?: string[]) =>
      changed(ids, true, previewIds),
    close: () => {
      history.close();
      stop.abort();
    },
    async wait(
      previous: string,
      signal: AbortSignal,
      room?: string,
      execution = false,
      scope?: string,
    ) {
      const current = () => {
        if (!execution) return cursor(room);
        const change = scope
          ? Math.max(allWorkers, scopeFloor, scopes.get(scope) ?? 0)
          : room
            ? Math.max(allWorkers, workerRooms.get(room) ?? 0)
            : workerRevision;
        return generation + ":worker:" + change;
      };
      if (current() === previous && !signal.aborted) {
        await new Promise<void>((done) => {
          const finish = () => {
            clearTimeout(timer);
            listeners.delete(notify);
            signal.removeEventListener("abort", finish);
            done();
          };
          const notify = () => {
            if (current() !== previous) finish();
          };
          const timer = setTimeout(finish, 24000);
          listeners.add(notify);
          signal.addEventListener("abort", finish, { once: true });
        });
      }
      // Bound the wait even during a continuous stream. Do not delay an
      // initial subscription or a keep-alive. The latest cursor covers the burst.
      if (previous && !signal.aborted && previous !== current())
        await delay(execution ? 40 : 160, undefined, { signal }).catch(
          () => {},
        );
      // A reset covers joins, leaves, room metadata, lost watches and
      // restarts. Only changes entirely after that boundary are patchable.
      const from = Number(previous.slice(generation.length + 1));
      const patch =
        !room &&
        !execution &&
        previous.startsWith(generation + ":") &&
        Number.isSafeInteger(from) &&
        from >= directoryReset &&
        from < directoryRevision;
      return {
        cursor: current(),
        ...(patch
          ? {
              previewIds: [...previews]
                .filter(([, rev]) => rev > from)
                .map(([id]) => id),
            }
          : {}),
        ...(execution ? { source: "execution" } : {}),
      };
    },
  };
}
