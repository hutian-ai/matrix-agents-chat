import { AsyncLocalStorage } from "node:async_hooks";
import { subscribe } from "node:diagnostics_channel";

// Count native fetch starts separately from completed Synapse requests.
// Never retain a raw path, query string, Matrix identifier or header.
export function matrixTraffic() {
  const scope = new AsyncLocalStorage<string>();
  const counts: Record<string, number> = {};
  subscribe("undici:request:create", (data) => {
    const path = (data as { request?: { path?: string } })?.request?.path;
    if (typeof path !== "string" || !path.startsWith("/_matrix/client/"))
      return;
    const type =
      path.match(
        /^\/_matrix\/client\/[^/?]+\/(?:rooms\/[^/?]+\/)?(sync|account\/whoami|state\/m\.room\.(?:create|member|encryption)|event|context|send|joined_members|messages|read_markers)(?:[/?]|$)/,
      )?.[1] ?? "other";
    const key = (scope.getStore() ?? "background") + " " + type;
    counts[key] = (counts[key] ?? 0) + 1;
  });
  return {
    counts,
    trace<T>(path: string, next: () => T) {
      const source =
        /^\/api\/(?:rooms\/(?:directory|read|previews)|rooms|room|messages?|state|agent(?:\/(?:status|activity-changes))?|chat\/changes)$/.test(
          path,
        )
          ? path
          : "other";
      return scope.run(source, next);
    },
  };
}
