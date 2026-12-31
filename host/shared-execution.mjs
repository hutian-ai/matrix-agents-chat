import { driverFeature } from "@hutian-device/protocol/workspace-model";
// The long-lived controller owns sessions across requests. Native work stays on its device.
import { supportsTurnCheckpoint } from "@hutian-device/protocol";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { parentPort, workerData } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { createServer, request } from "node:http";
import { lstat, mkdir, readFile, rm, stat } from "node:fs/promises";
import writeFileAtomic from "write-file-atomic";
import { basename, dirname, relative, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import lockfile from "proper-lockfile";
import { startController } from "@hutian-device/agent-net/controller";
import { runExecution } from "./execution-runtime.mjs";
import { recoverInputFiles } from "./input-files.mjs";
import { collectOutputs, outputReferences } from "./output-transfer.mjs";
import { runtimeInventory } from "./runtime-inventory.mjs";
import { localRoot } from "../src/local-root.mjs";

const directory = resolve(localRoot, ".local/agent-host");
const socketFile = resolve(
  process.env.HUTIAN_EXECUTION_SOCKET || resolve(directory, "agent-net.sock"),
);
// Darwin can silently truncate long sockaddr_un paths, even through Node.
// Use the same file relative to the host's working directory when shorter.
const shortPath = relative(process.cwd(), socketFile);
const socketPath =
  Buffer.byteLength(shortPath) < Buffer.byteLength(socketFile)
    ? shortPath
    : socketFile;
function checkSocket() {
  if (
    Buffer.byteLength(socketPath) > (process.platform === "darwin" ? 103 : 107)
  )
    throw Error("execution_socket_path_too_long");
}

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

async function readExecutionState(query, shared) {
  const { identity: options, connection: client } = shared;
  if (query.kind === "identity") return options;
  if (query.kind === "waitForExecutionSlot") {
    await client.ready;
    if (!query.nodeId) throw Error("invalid_request");
    const peer = client.node(query.nodeId);
    if (!peer?.connected) throw Error("device_offline");
    const daemon = peer.daemonId;
    const result = await peer.request("waitForExecutionSlot", {}, 5500);
    if (
      !peer.connected ||
      peer !== client.node(query.nodeId) ||
      peer.daemonId !== daemon ||
      typeof result?.available !== "boolean"
    )
      throw Error("execution_unconfirmed");
    return { available: result.available };
  }
  if (query.kind === "inventory") {
    await client.ready;
    return {
      ...options,
      ...(await runtimeInventory(client, query.nodeId, query.provider)),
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
    // The on-demand read returns a full prefix. Background downloads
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
    const input = JSON.parse(
      await readFile(resolve(attempt, "execution-input.json"), "utf8"),
    );
    if (input.runId !== id.runId || input.provider !== receipt.input.provider)
      throw Error("receipt_identity_conflict");
    const references = outputReferences(
      input.outputDirectory,
      original.result?.messages,
      driverFeature(input.provider, "declaredOutput")
        ? input.deliveryFile
        : undefined,
    );
    return collectOutputs(peer, id.runId, root, references, query.onProgress);
  }
  if (original?.state === "unknown") {
    // Reconcile replaces unknown with the native turn's terminal state.
    // Preserve evidence of an abandoned running row BEFORE that transition.
    // A normal cancel, transport error or timeout already has a result.
    if (
      supportsTurnCheckpoint(original.provider) &&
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

// Private application socket only. The workspace selects the registered
// resource device. A tool argument can never choose a peer or an RPC method.
async function resourceRequest({ clientId, nodeId, request }, shared) {
  if (!clientId || clientId !== shared.identity.clientId || !nodeId)
    throw Error("connection_identity_changed");
  const client = shared.connection;
  await client.ready;
  const peer = client.node(nodeId);
  if (!peer?.connected || !peer.daemonId) throw Error("device_offline");
  const daemonId = peer.daemonId;
  if (request.delivery) {
    const recipient = client.node(request.delivery.nodeId);
    // A client predating direct receipt support needs the normal API result.
    if (!recipient?.connected || !(await supportsDelivery(recipient)))
      delete request.delivery;
  }
  if (!peer.connected || peer.daemonId !== daemonId)
    throw Error("connection_identity_changed");
  const result = await peer.request("resources.hutian", request, 55_000);
  if (!peer.connected || client.node(nodeId)?.daemonId !== daemonId)
    throw Error("connection_identity_changed");
  return result;
}

const deliveryPeers = new WeakMap();
async function supportsDelivery(peer) {
  const daemonId = peer.daemonId;
  if (!daemonId) return false;
  if (deliveryPeers.get(peer) === daemonId) return true;
  const status = await peer
    .request("resources.supported", {}, 2500)
    .catch(() => null);
  if (status?.resourceDelivery !== 1 || peer.daemonId !== daemonId)
    return false;
  deliveryPeers.set(peer, daemonId);
  return true;
}

// Share only identical, outstanding metadata reads on one authenticated
// session. No completed result or inference survives as a cache entry.
const pendingModels = new WeakMap();
const metadataBudget = new Map([
  ["tags", 5000],
  ["discover", 5500],
  ["discoverAssistance", 12000],
  ["capabilities", 12000],
]);
async function modelRequest({ clientId, nodeId, request }, shared, response) {
  if (!clientId || clientId !== shared.identity.clientId || !nodeId)
    throw Error("connection_identity_changed");
  const budget = metadataBudget.get(request.op);
  const deadlineAt =
    Date.now() + (budget ?? (request.op === "similarity" ? 45000 : 160000));
  const client = shared.connection;
  await client.ready;
  const peer = client.node(nodeId);
  if (!peer?.connected || !peer.daemonId) throw Error("device_offline");
  const timeoutMs = deadlineAt - Date.now();
  if (timeoutMs <= 0 || response.destroyed)
    throw Error("execution_unconfirmed");
  const key =
    budget && request.body === undefined ? JSON.stringify(request) : undefined;
  let reads = pendingModels.get(peer);
  if (key && !reads) pendingModels.set(peer, (reads = new Map()));
  let entry = key && reads.get(key);
  if (!entry) {
    const abort = new AbortController();
    const signal = AbortSignal.any([
      abort.signal,
      AbortSignal.timeout(timeoutMs),
    ]);
    const result = peer.request(
      "models.ollama",
      { ...request, requestId: randomUUID(), deadlineAt, timeoutMs },
      timeoutMs,
      signal,
    );
    entry = { abort, result, waiting: 0 };
    if (key) reads.set(key, entry);
  }
  entry.waiting++;
  let waiting = true;
  const leave = () => {
    if (!waiting) return;
    waiting = false;
    if (--entry.waiting === 0) {
      if (key && reads.get(key) === entry) reads.delete(key);
      entry.abort.abort();
    }
  };
  response.once("close", leave);
  try {
    const result = await entry.result;
    if (!peer.connected || client.node(nodeId) !== peer)
      throw Error("connection_identity_changed");
    return result;
  } finally {
    response.off("close", leave);
    leave();
  }
}
function perform(path, args, shared, response) {
  if (path === "/ollama") return modelRequest(args, shared, response);
  if (path === "/resource") return resourceRequest(args, shared);
  if (path === "/manage") return shared.manage(args);
  if (path === "/read") return readExecutionState(args, shared);
  return runExecution(args, shared);
}

function callOwner(path, args) {
  checkSocket();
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
            // record remains the original JSON result.
            if (!args.onProgress) continue;
            let end;
            while ((end = body.indexOf("\n")) >= 0) {
              await args.onProgress(JSON.parse(body.slice(0, end)));
              body = body.slice(end + 1);
            }
          }
          if (res.statusCode !== 200) {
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

// A killed worker can leave a fresh lock. Stay within the API's startup
// deadline and only retry acquisition, never controller startup or a job.
async function acquireController(account) {
  const stale = 10000;
  const deadline = Date.now() + stale + 1500;
  for (;;) {
    try {
      return await lockfile.lock(directory, { stale, update: 2000 });
    } catch (error) {
      if (!account || error.code !== "ELOCKED" || Date.now() >= deadline)
        throw error;
      await delay(250);
    }
  }
}

// Account workers inherit neither a process-wide relay address nor the
// installation's controller credentials. Only the API opens this worker.
async function ownConnection(account) {
  checkSocket();
  if (!account) process.umask(0o077);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const release = await acquireController(account);
  await recoverInputFiles(directory);
  // Only the host selects data-path discovery. Neither a task nor an
  // invitation can provide an address, a STUN server or a listening port.
  const direct = process.env.HUTIAN_AGENT_NET_DIRECT;
  const shared = await startController(
    resolve(directory, "agent-net", ...(account ? [account.grant] : [])),
    account
      ? { port: 0, direct }
      : {
          port: Number(process.env.HUTIAN_AGENT_NET_PORT || 3358),
          address: process.env.HUTIAN_AGENT_NET_URL,
          direct,
        },
  );
  const activation = new AbortController();
  let inFlight = 0,
    closing = false;
  const server = createServer(async (req, res) => {
    inFlight++;
    try {
      if (
        req.method !== "POST" ||
        !["/run", "/read", "/manage", "/resource", "/ollama"].includes(req.url)
      )
        throw new Error("invalid_request");
      req.setEncoding("utf8");
      let body = "";
      const limit =
        req.url === "/ollama"
          ? 1536 * 1024
          : req.url === "/resource"
            ? 1024 * 1024
            : 131072;
      let bytes = 0;
      for await (const chunk of req) {
        body += chunk;
        if ((bytes += Buffer.byteLength(chunk)) > limit)
          throw new Error("invalid_request");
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
      const result = await perform(req.url, argv, shared, res);
      if (!res.destroyed) res.end(JSON.stringify(result));
    } catch (error) {
      if (res.destroyed) return;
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
    inFlight--;
    if (closing && !inFlight) shutdown();
  }
  function shutdown() {
    closing = true;
    activation.abort();
    if (inFlight) return;
    server.close(async () => {
      try {
        await shared.close();
      } finally {
        await release();
        process.exit(0);
      }
    });
  }
  // Do not remove a user's file or a symbolic link supplied as a socket path.
  const previous = await lstat(socketPath).catch((error) => {
    if (error.code !== "ENOENT") throw error;
  });
  if (previous) {
    if (!previous.isSocket() || previous.uid !== process.getuid?.())
      throw Error("invalid_execution_socket");
    await rm(socketPath);
  }
  await new Promise((ok, fail) => {
    server.once("error", fail);
    server.listen(socketPath, ok);
  });
  shared.connection.activate(activation.signal);
  if (account) {
    const { endpoint } = await shared.manage({ kind: "status" });
    const url = new URL("http://" + endpoint);
    if (url.hostname !== "127.0.0.1" || !url.port)
      throw Error("invalid_account_controller");
    parentPort.once("message", shutdown);
    parentPort.postMessage({
      identity: shared.identity,
      port: Number(url.port),
    });
    return;
  }
  process.once("disconnect", shutdown);
  process.once("SIGTERM", shutdown);
  if (!process.connected) shutdown();
}

// Fork a single owner with a lifetime independent of any submitted HTTP request.
// An HTTP restart lets the old process finish admitted actions before releasing the lock.
export function superviseExecution() {
  let stopping = false,
    child,
    restart;
  function launch() {
    if (stopping) return;
    child = fork(fileURLToPath(import.meta.url), ["--owner"], {
      stdio: ["ignore", "ignore", "inherit", "ipc"],
      execArgv: [],
      detached: true,
    });
    child.once("exit", () => {
      if (!stopping) restart = setTimeout(launch, 2000);
    });
  }
  launch();
  return () => {
    stopping = true;
    clearTimeout(restart);
    if (child?.connected) child.disconnect();
  };
}
async function useConnection(path, args) {
  const deadline = Date.now() + 6500;
  for (;;) {
    try {
      return await callOwner(path, args);
    } catch (error) {
      if (
        !["ENOENT", "ECONNREFUSED"].includes(error.code) ||
        Date.now() >= deadline
      )
        throw error;
      await delay(120);
    }
  }
}
export const runSharedExecution = (args) => useConnection("/run", args);
export const readExecution = (query) => useConnection("/read", query);
export const executionIdentity = () => readExecution({ kind: "identity" });
if (parentPort && workerData?.mode === "account-execution") {
  if (
    !process.env.HUTIAN_CHAT_HOME ||
    !process.env.HUTIAN_EXECUTION_SOCKET ||
    !/^[a-f0-9]{64}$/.test(workerData.grant)
  )
    throw Error("invalid_account_controller");
  await ownConnection(workerData);
}
if (
  process.argv[1] === fileURLToPath(import.meta.url) &&
  process.argv[2] === "--owner" &&
  process.send
) {
  await ownConnection().catch((error) => {
    if (error.code !== "ELOCKED")
      console.error("Agent-Net startup failed", error.code ?? error.name);
    process.exit(1);
  });
}
