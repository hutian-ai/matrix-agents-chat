import { runExecution } from "../../host/execution-runtime.mjs";
import { TestConnection } from "./admission-peer.mjs";

// Only this isolated subprocess owns its fake caller catalog.
globalThis.fetch = async (url) => {
  if (String(url) !== "http://127.0.0.1:3341/api/context-tools")
    throw new Error("unexpected test URL");
  return process.env.ADMISSION_TEST_CASE === "revoked-grant"
    ? new Response(null, { status: 403 })
    : Response.json({ definitions: [] });
};

const result = await runExecution(process.argv.slice(2), {
  identity: { clientId: "test-client", endpoint: "ws://127.0.0.1:3358" },
  connection: new TestConnection(),
  subscribe: (peer, _runId, callback) => peer.onExecutionCallback(callback),
});
process.stdout.write(result.stdout);
process.exitCode = result.exitCode;
