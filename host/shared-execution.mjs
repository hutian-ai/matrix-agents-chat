// The first independent worker holds the authenticated Dock clients until all
// admitted calls finish. Other workers submit once over this private socket.
import { createServer, request } from "node:http";
import { mkdir, readFile, rm, stat } from "node:fs/promises";
import writeFileAtomic from "write-file-atomic";
import { basename, dirname, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import lockfile from "proper-lockfile";
import { ServerClient, loadClientOptions } from "@harness-dock/client";
import { runExecution } from "./dock-runtime.mjs";
import { collectOutputs } from "./output-transfer.mjs";
import { runtimeInventory } from "./runtime-inventory.mjs";

const directory = resolve(import.meta.dirname, "../.local/agent-host");
const socketPath = resolve(directory, "execution.sock");

const readErrors = new Set([
  "receipt_identity_conflict",
  "device_offline",
  "execution_unconfirmed",
  "invalid_run_receipt_permissions",
  "connection_identity_changed",
  "file_limits_exceeded",
  "preparation_not_found",
  "output_changed",
  "device_disconnected",
]);

async function readDock(query, connect) {
  const options = await loadClientOptions(query.config);
  if (query.kind === "inventory") {
    if (query.clientId !== options.clientId)
      throw new Error("connection_identity_changed");
    const client = connect(options);
    await client.ready;
    return {
      clientId: options.clientId,
      ...(await runtimeInventory(client, query.nodeId)),
    };
  }
  if (!["status", "outputs", "history", "historySync"].includes(query.kind))
    throw new Error("invalid_request");
  const file = await stat(query.receipt);
  if (
    !file.isFile() ||
    file.size > 64 * 1024 * 1024 ||
    (process.platform !== "win32" && file.mode & 0o077)
  )
    throw new Error("invalid_run_receipt_permissions");
  const receipt = JSON.parse(await readFile(query.receipt, "utf8"));
  if (
    receipt.version !== 1 ||
    receipt.clientId !== options.clientId ||
    !receipt.nodeId ||
    (query.nodeId && receipt.nodeId !== query.nodeId) ||
    !query.runId ||
    receipt.runId !== query.runId ||
    receipt.input?.runId !== query.runId ||
    !receipt.input.provider ||
    (query.provider && receipt.input.provider !== query.provider)
  )
    throw new Error("receipt_identity_conflict");
  const client = connect(options);
  await client.ready;
  const peer = client.node(receipt.nodeId);
  if (!peer?.connected) throw new Error("device_offline");
  const id = { runId: receipt.runId };
  const snapshot = async () => {
    const original = await peer.request("getExecution", id, 8000);
    if (
      original &&
      (original.runId !== id.runId ||
        original.provider !== receipt.input.provider ||
        (original.result?.runId !== undefined &&
          original.result.runId !== id.runId))
    )
      throw new Error("receipt_identity_conflict");
    return original;
  };
  let original = await snapshot();
  if (query.kind === "historySync" || query.kind === "history") {
    // The legacy on-demand read returns a full prefix. Background downloads
    // commit their own cursor and yield the shared connection every five pages.
    const sync = query.kind === "historySync";
    if (!original || original.detailsExpired)
      return sync ? { unavailable: original ? "expired" : "absent" } : null;
    const entries = [];
    let after = sync ? query.after : 0;
    if (!Number.isSafeInteger(after) || after < 0)
      throw new Error("invalid_request");
    let drained = false;
    for (let i = 0; !sync || i < 5; i++) {
      const page = await peer.request("events", { ...id, after }, 8000);
      if (!page.length) {
        drained = true;
        break;
      }
      for (const entry of page) {
        if (!Number.isSafeInteger(entry.sequence) || entry.sequence <= after)
          throw new Error("execution_unconfirmed");
        after = entry.sequence;
        if (entry.kind === "event") entries.push(entry);
      }
    }
    const truncated = original.historyTruncated;
    return sync
      ? { entries, after, drained, state: original.state, truncated }
      : { events: entries.map((entry) => entry.payload), truncated };
  }
  if (query.kind === "outputs") {
    if (
      !original ||
      !["completed", "failed", "cancelled"].includes(original.state)
    )
      throw new Error("execution_unconfirmed");
    if (!query.transfer) return peer.request("collect", id, 8000);
    const attempt = dirname(resolve(query.receipt));
    const root =
      basename(dirname(attempt)) === "attempts"
        ? dirname(dirname(attempt))
        : attempt;
    if (
      dirname(root) !== directory ||
      !/^[a-f0-9]{64}$/.test(basename(root)) ||
      (attempt !== root && basename(attempt) !== id.runId)
    )
      throw new Error("receipt_identity_conflict");
    return collectOutputs(peer, id.runId, root, undefined, query.onProgress);
  }
  if (original?.state === "unknown") {
    // Reconcile replaces unknown with the native turn's terminal state.
    // Preserve evidence of an abandoned running row BEFORE that transition.
    // A normal cancel, transport error or timeout already has a result.
    if (
      original.provider === "codex" &&
      !original.result &&
      peer.daemonId &&
      !original.detailsExpired &&
      !original.historyTruncated
    ) {
      const folder = dirname(query.receipt);
      const point = await readFile(resolve(folder, "checkpoint.json"), "utf8")
        .then(JSON.parse)
        .catch(() => null);
      if (
        point?.runId === id.runId &&
        point.clientId === receipt.clientId &&
        point.nodeId === receipt.nodeId &&
        point.daemonId &&
        point.daemonId !== peer.daemonId
      )
        await writeFileAtomic(
          resolve(folder, "interruption.json"),
          JSON.stringify({
            runId: id.runId,
            before: point.daemonId,
            after: peer.daemonId,
          }),
          { mode: 0o600 },
        );
    }
    try {
      await peer.request("reconcile", id, 45000);
    } catch {
      return original;
    }
    original = await snapshot();
  }
  return original;
}

function perform(path, args, shared) {
  return path === "/read"
    ? readDock(args, shared.connect)
    : runExecution(args, shared);
}

function callOwner(path, args) {
  return new Promise((accept, reject) => {
    const req = request(
      { socketPath, path, method: "POST", agent: false },
      async (res) => {
        try {
          res.setEncoding("utf8");
          let body = "";
          for await (const chunk of res) {
            body += chunk;
            // Only opted-in reads stream newline-delimited progress. The last
            // record remains the original JSON result, including on old owners.
            if (!args.onProgress) continue;
            let end;
            while ((end = body.indexOf("\n")) >= 0) {
              await args.onProgress(JSON.parse(body.slice(0, end)));
              body = body.slice(end + 1);
            }
          }
          if (res.statusCode !== 200) {
            // Previous workers return an empty 500 for an unknown socket route.
            if (path === "/read" && res.statusCode === 500 && !body)
              throw Object.assign(new Error("shared_read_unavailable"), {
                code: "OLD_OWNER",
              });
            throw new Error(
              readErrors.has(body) ? body : "execution_unconfirmed",
            );
          }
          const result = JSON.parse(body);
          if (args.onProgress && result?.transferError)
            throw new Error(result.transferError);
          accept(result);
        } catch (error) {
          reject(error);
        }
      },
    );
    req.on("error", reject);
    req.end(
      JSON.stringify(
        args.onProgress ? { ...args, streamProgress: true } : args,
      ),
    );
  });
}

async function ownConnection(path, args, release) {
  const clients = new Map();
  const subscriptions = new Map();
  const shared = {
    connect(options) {
      const key = JSON.stringify([options.endpoint, options.clientId]);
      const existing = clients.get(key);
      if (existing) {
        if (
          existing.options.token !== options.token ||
          existing.options.identity?.bindingId !==
            options.identity?.bindingId ||
          existing.options.identity?.handle !== options.identity?.handle ||
          existing.options.identity?.origin !== options.identity?.origin ||
          existing.options.ca !== options.ca
        )
          throw new Error("connection_identity_changed");
        return existing.client;
      }
      const client = new ServerClient(options);
      clients.set(key, { client, options });
      return client;
    },
    subscribe(peer, runId, handler) {
      let handlers = subscriptions.get(peer);
      if (!handlers) {
        handlers = new Map();
        peer.onExecutionCallback((call, context) => {
          const route = handlers.get(call.runId);
          if (!route) throw new Error("callback_expired");
          return route(call, context);
        });
        subscriptions.set(peer, handlers);
      }
      if (handlers.has(runId)) throw new Error("duplicate_run");
      handlers.set(runId, handler);
      return () => handlers.delete(runId);
    },
  };
  let inFlight = 1;
  let closing = false;
  const server = createServer(async (req, res) => {
    inFlight++;
    try {
      if (req.method !== "POST" || !["/run", "/read"].includes(req.url))
        throw new Error("invalid_request");
      req.setEncoding("utf8");
      let body = "";
      for await (const chunk of req) {
        body += chunk;
        if (body.length > 131072) throw new Error("invalid_request");
      }
      const argv = JSON.parse(body);
      if (
        req.url === "/run" &&
        (!Array.isArray(argv) || !argv.every((x) => typeof x === "string"))
      )
        throw new Error("invalid_request");
      if (
        req.url === "/read" &&
        argv.kind === "outputs" &&
        argv.streamProgress
      ) {
        argv.onProgress = (progress) => {
          if (res.destroyed) throw new Error("execution_unconfirmed");
          res.write(JSON.stringify(progress) + "\n");
        };
      }
      res.end(JSON.stringify(await perform(req.url, argv, shared)));
    } catch (error) {
      const reason = readErrors.has(error.message)
        ? error.message
        : "execution_unconfirmed";
      if (res.headersSent) res.end(JSON.stringify({ transferError: reason }));
      else res.writeHead(500).end(reason);
    } finally {
      finish();
    }
  });
  server.timeout = 0;
  function finish() {
    if (--inFlight === 0 && !closing) {
      closing = true;
      server.close(async () => {
        try {
          await Promise.allSettled(
            [...clients.values()].map(({ client }) => client.close()),
          );
        } finally {
          await release();
        }
      });
    }
  }
  try {
    await rm(socketPath, { force: true });
    await new Promise((ok, fail) => {
      server.once("error", fail);
      server.listen(socketPath, ok);
    });
  } catch (error) {
    await release();
    throw error;
  }
  try {
    return await perform(path, args, shared);
  } finally {
    finish();
  }
}

async function useConnection(path, args, independentWorker) {
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const deadline = Date.now() + 8000;
  for (;;) {
    // Retry only connection refusal before submission. Never replay an accepted call.
    try {
      return await callOwner(path, args);
    } catch (error) {
      if (!["ENOENT", "ECONNREFUSED"].includes(error.code)) throw error;
    }
    let release;
    try {
      release = await lockfile.lock(directory);
    } catch (error) {
      if (error.code !== "ELOCKED") throw error;
      if (path === "/read" && Date.now() >= deadline) throw error;
      await delay(100);
      continue;
    }
    if (independentWorker) return ownConnection(path, args, release);
    // The HTTP service may observe an idle device. Only an independent worker
    // can take ownership of executions that must survive an HTTP restart.
    let client;
    try {
      return await readDock(
        args,
        (options) =>
          (client = new ServerClient({ ...options, connectTimeoutMs: 6000 })),
      );
    } finally {
      try {
        await client?.close();
      } finally {
        await release();
      }
    }
  }
}

export const runSharedExecution = (args) => useConnection("/run", args, true);
export const readSharedDock = (query) =>
  useConnection(
    "/read",
    query,
    query.kind === "status" ||
      (query.kind === "outputs" && query.independentWorker === true),
  );
