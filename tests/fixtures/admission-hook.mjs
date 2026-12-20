import { registerHooks } from "node:module";
registerHooks({
  resolve(name, context, next) {
    if (name === "@harness-dock/client")
      return {
        shortCircuit: true,
        url: new URL("./admission-peer.mjs", import.meta.url).href,
      };
    return next(name, context);
  },
});

// Only this isolated subprocess owns its fake caller catalog.
globalThis.fetch = async (url) => {
  if (String(url) !== "http://127.0.0.1:3341/api/context-tools")
    throw new Error("unexpected test URL");
  return process.env.ADMISSION_TEST_CASE === "revoked-grant"
    ? new Response(null, { status: 403 })
    : Response.json({ definitions: [] });
};
