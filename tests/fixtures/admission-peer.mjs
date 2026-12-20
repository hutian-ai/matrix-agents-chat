// Only loaded by the isolated admission regression test's Node import hook.
import { appendFileSync } from "node:fs";

export const loadClientOptions = async () => ({ clientId: "test-client" });
export class ServerClient {
  node(nodeId) {
    const mode = process.env.ADMISSION_TEST_CASE;
    let callback;
    return {
      nodeId,
      connected: true,
      daemonId: "boot",
      onExecutionCallback(handler) {
        callback = handler;
        return () => {};
      },
      async request(method, input) {
        appendFileSync(
          process.env.ADMISSION_TEST_TRACE,
          JSON.stringify({ method, input }) + "\n",
        );
        if (method === "inventory" && mode === "inventory-busy")
          throw new Error("busy");
        if (method === "inventory")
          return {
            daemonId: "boot",
            ...(mode === "windows" ? { platform: { platform: "win32" } } : {}),
            activeRunIds: ["occupied"],
            concurrency: { enabled: true, maximum: 1 },
            providers: [
              {
                key: "test",
                status: mode === "missing-provider" ? "unavailable" : "ready",
                capabilities: { promptCapabilities: { image: true } },
              },
            ],
          };
        if (method === "prepare") {
          if (mode === "prepare-busy") throw new Error("session_busy");
          if (mode === "prepare-storage-full")
            throw new Error("resource_exhausted:managed_state_bytes");
          if (mode === "windows" || mode === "windows-legacy")
            return {
              outputDirectory: "C:\\Dock\\output",
              skillDirectory: "C:\\Dock\\input",
            };
          return {
            outputDirectory: "/test/output",
            skillDirectory: "/test/input",
          };
        }
        if (method === "execute") {
          if (mode === "busy-after-ready")
            await callback(
              { runId: input.runId, kind: "ready", payload: {} },
              { daemonId: "boot", nodeId },
            );
          if (!["success", "windows", "windows-legacy"].includes(mode))
            throw new Error(mode === "busy-after-ready" ? "device_busy" : mode);
          return {
            provider: "test",
            result: {
              state: "completed",
              messages: [{ phase: "final_answer", text: "ok" }],
            },
          };
        }
        throw new Error("unexpected method " + method);
      },
    };
  }
  async close() {}
}
