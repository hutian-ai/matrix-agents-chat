import {
  selectChatContext,
  sessionPointerPath,
  confirmedChatPosition,
} from "./chat-continuity.mjs";
// Optional execution bridge. Matrix and product authorization remain in the caller.
import { ServerClient, loadClientOptions } from "@harness-dock/client";
import {
  appendFile,
  mkdir,
  readFile,
  readdir,
  open,
  rename,
  rm,
} from "node:fs/promises";
import { basename, dirname, posix, resolve, win32 } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { randomUUID, createHash } from "node:crypto";
import { runtimeInventory } from "./runtime-inventory.mjs";

async function optionalRecord(path) {
  try {
    return JSON.parse(await readFile(path, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}

// Old pointers did not name a Dock connection. Verify their originating job
// before adopting one in a connection-specific conversation.
async function legacySession(jobs, logicalKey, owner) {
  const pointer = await optionalRecord(
    resolve(jobs, "sessions", logicalKey + ".json"),
  );
  if (!pointer) return null;
  if (
    !pointer.key?.startsWith(logicalKey + ":") ||
    !pointer.runId ||
    !pointer.nativeId
  )
    throw new Error("session_identity_unconfirmed");
  for (const entry of await readdir(jobs, { withFileTypes: true })) {
    if (!entry.isDirectory() || !/^[\da-f]{64}$/i.test(entry.name)) continue;
    const directory = resolve(jobs, entry.name);
    const job = await optionalRecord(resolve(directory, "job.json"));
    if (job?.runId !== pointer.runId) continue;
    const [client, receipt, input] = await Promise.all(
      ["dock-client.json", "dock-receipt.json", "execution-input.json"].map(
        (name) => optionalRecord(resolve(directory, name)),
      ),
    );
    if (
      !client?.endpoint ||
      !client.clientId ||
      client.clientId !== receipt?.clientId ||
      receipt.runId !== pointer.runId ||
      receipt.input?.provider !== job.provider ||
      receipt.nodeId !== job.nodeId ||
      input?.runId !== pointer.runId ||
      input.sessionKey !== pointer.key
    )
      throw new Error("session_identity_unconfirmed");
    return client.endpoint === owner.endpoint &&
      client.clientId === owner.clientId &&
      job.nodeId === owner.nodeId &&
      job.provider === owner.provider
      ? pointer
      : null;
  }
  throw new Error("session_identity_unconfirmed");
}

export async function runExecution(argv = process.argv.slice(2), shared) {
  process.umask(0o077);
  const {
    positionals: [command, config],
    values,
  } = parseArgs({
    args: argv,
    allowPositionals: true,
    options: Object.fromEntries(
      [
        "node-id",
        "provider",
        "model",
        "execution-config",
        "run-id",
        "prompt-file",
        "receipt",
        "timeout-ms",
        "interaction-dir",
        "session-key",
        "files-manifest",
        "runtime-bridge",
        "caller-tools",
        "retry-admission",
      ].map((key) => [key, { type: "string" }]),
    ),
  });
  let result;
  const diagnostics = [];
  let client,
    remove,
    timer,
    flushing = Promise.resolve(),
    attempted = false,
    nativeStarted = false,
    active = true;
  const directory = values["interaction-dir"];
  const stagingManifest =
    directory &&
    values["files-manifest"] &&
    resolve(values["files-manifest"]) === resolve(directory, "input-files.json")
      ? resolve(directory, "input-files.json")
      : undefined;
  const pending = new Map(),
    processing = new Set();
  const readingInventory = new Set();
  async function inventoryQueries() {
    const folder = resolve(directory, "runtime-queries");
    const names = await readdir(folder);
    for (const name of readingInventory)
      if (!names.includes(name)) readingInventory.delete(name);
    for (const name of names) {
      if (
        !/^[\da-f-]{36}\.request\.json$/i.test(name) ||
        readingInventory.has(name)
      )
        continue;
      readingInventory.add(name);
      const output = resolve(
        folder,
        name.replace(".request.json", ".response.json"),
      );
      try {
        const query = JSON.parse(await readFile(resolve(folder, name), "utf8"));
        if (query.clientId !== runtimeClientId)
          throw new Error("client_mismatch");
        await atomic(output, {
          clientId: runtimeClientId,
          ...(await runtimeInventory(client, query.nodeId)),
        });
      } catch {
        await atomic(output, { error: "inventory_unconfirmed" });
      }
    }
  }
  let runtimeClientId;
  const state = {
    version: 1,
    runId: values["run-id"],
    revision: 0,
    state: "starting",
    startedAt: new Date().toISOString(),
    finishedAt: null,
    steering: false,
    events: [],
    interactions: [],
    commands: [],
    outputs: [],
    outputsState: "pending",
    historyTruncated: false,
  };
  async function atomic(path, value) {
    const tmp = `${path}.${process.pid}.tmp`;
    const file = await open(tmp, "w", 0o600);
    try {
      await file.writeFile(JSON.stringify(value));
      await file.sync();
    } finally {
      await file.close();
    }
    await rename(tmp, path);
  }
  let lastAttention;
  function persist() {
    state.revision++;
    const snapshot = structuredClone(state);
    flushing = flushing.then(async () => {
      await atomic(resolve(directory, "activity.json"), snapshot);
      const attention = snapshot.interactions.some(
        (request) => request.status === "pending",
      )
        ? "approval"
        : snapshot.state;
      if (lastAttention !== attention) {
        await atomic(resolve(directory, "attention.json"), attention).catch(
          () => {},
        );
        lastAttention = attention;
      }
    });
    return flushing;
  }
  function event(type, payload) {
    // Private model reasoning is not part of the public activity transcript.
    // Retain lifecycle facts and Dock's explicitly projected public summary only.
    // Generic thought streams and arbitrary native reasoning fields stay private.
    if (["thought_delta", "reasoning_delta"].includes(payload?.type)) return;
    if (payload?.type === "text_delta" && payload.stream === "thought") return;
    if (payload?.type === "codex_event" && payload.item?.type === "reasoning") {
      if (
        payload.kind !== "item" ||
        !["started", "updated", "completed"].includes(payload.stage) ||
        typeof payload.item.id !== "string"
      )
        return;
      payload = {
        type: "codex_event",
        kind: "item",
        stage: payload.stage,
        item: {
          id: payload.item.id,
          type: "reasoning",
          ...(typeof payload.item.summary === "string" &&
          payload.item.summary.trim()
            ? { summary: payload.item.summary.slice(0, 16000) }
            : {}),
        },
      };
    }
    const tail = state.events.at(-1);
    if (
      type === "event" &&
      payload?.type === "codex_event" &&
      payload.kind === "item" &&
      payload.stage === "updated" &&
      payload.item?.type === "reasoning" &&
      tail?.type === type &&
      tail.payload?.type === "codex_event" &&
      tail.payload.stage === "updated" &&
      tail.payload.item?.id === payload.item.id
    ) {
      // Latest public snapshot replaces only another update, never lifecycle timestamps.
      tail.payload = payload;
      tail.at = new Date().toISOString();
    } else if (
      type === "event" &&
      payload?.type === "text_delta" &&
      tail?.type === type &&
      tail.payload?.type === "text_delta" &&
      ["messageId", "phase", "stream"].every(
        (key) => tail.payload[key] === payload[key],
      )
    ) {
      // Keep the public text intact when a long answer spans more than 300 deltas.
      tail.payload = {
        ...payload,
        text: String(tail.payload.text ?? "") + String(payload.text ?? ""),
      };
      tail.at = new Date().toISOString();
    } else
      state.events.push({
        sequence: state.revision + 1,
        at: new Date().toISOString(),
        type,
        payload,
      });
    if (state.events.length > 300) {
      state.events.shift();
      state.historyTruncated = true;
    }
    return persist();
  }
  async function commands(peer) {
    for (const name of await readdir(resolve(directory, "commands"))) {
      if (!/^[\da-f-]{36}\.json$/i.test(name) || processing.has(name)) continue;
      processing.add(name);
      let item;
      try {
        item = JSON.parse(
          await readFile(resolve(directory, "commands", name), "utf8"),
        );
        if (
          item.runId !== state.runId ||
          state.commands.some((c) => c.id === item.id)
        )
          continue;
        if (!active || !peer.connected)
          throw new Error("execution_unavailable");
        let result;
        if (item.kind === "stop")
          result = await peer.request("cancel", { runId: state.runId });
        else if (item.kind === "steer") {
          if (
            !state.steering ||
            typeof item.text !== "string" ||
            !item.text.trim()
          )
            throw new Error("steering_unavailable");
          result = await peer.request("steer", {
            runId: state.runId,
            text: item.text,
          });
        } else if (item.kind === "respond") {
          const request = state.interactions.find(
            (r) => r.id === item.requestId && r.status === "pending",
          );
          const deliver = pending.get(item.requestId);
          if (!request || !deliver) throw new Error("request_expired");
          const decision = item.response;
          const validOption =
            decision &&
            typeof decision.optionId === "string" &&
            request.options?.some((o) => o.optionId === decision.optionId);
          const validForm =
            request.form &&
            ["accept", "decline", "cancel"].includes(decision?.action);
          if (!(
            decision === "deny" ||
            (decision === "allow" && request.canAllow) ||
            validOption ||
            validForm
          ))
            throw new Error("decision_invalid");
          request.status = "submitting";
          request.decision = decision;
          await persist();
          deliver(decision);
          pending.delete(item.requestId);
          result = "submitted";
        } else throw new Error("command_invalid");
        state.commands.push({
          id: item.id,
          kind: item.kind,
          status: "confirmed",
          result,
          at: new Date().toISOString(),
        });
      } catch {
        if (item?.id)
          state.commands.push({
            id: item.id,
            kind: item.kind,
            status: "unknown",
            at: new Date().toISOString(),
          });
      } finally {
        if (state.commands.length > 100) state.commands.shift();
        await persist();
      }
    }
  }
  const grantRefusals = new Map([
    ["expired", "caller_grant_expired"],
    ["ended", "caller_grant_ended"],
    ["blocked", "caller_grant_blocked"],
    ["scope_changed", "caller_grant_scope_changed"],
  ]);
  let callerBridge;
  async function callerRequest(body) {
    const response = await fetch(callerBridge.url, {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(60000),
      headers: {
        authorization: `Bearer ${callerBridge.token}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(body),
    });
    if (!response.ok) {
      if (body.action !== "describe")
        throw new Error("caller_tool_unconfirmed");
      const refusal =
        response.status === 403
          ? await response.json().catch(() => null)
          : null;
      throw new Error(
        grantRefusals.get(refusal?.grantReason) ?? "caller_grant_unavailable",
      );
    }
    return response.json();
  }
  let identity;
  let sessionPath,
    sessionRecord,
    admissionCall,
    frozenInput,
    materials,
    clientId,
    endpoint,
    capacity;
  const retry = values["retry-admission"] === "yes";
  const waitingFile = directory && resolve(directory, "waiting-admission.json");
  try {
    if (
      command !== "run" ||
      !config ||
      !directory ||
      !values.receipt ||
      !values["run-id"] ||
      !values["node-id"] ||
      !values.provider
    )
      throw new Error("request_invalid");
    await mkdir(resolve(directory, "commands"), {
      recursive: true,
      mode: 0o700,
    });
    await mkdir(resolve(directory, "runtime-queries"), {
      recursive: true,
      mode: 0o700,
    });
    const options = await loadClientOptions(config);
    endpoint = options.endpoint;
    runtimeClientId = clientId = options.clientId;
    const waiting = retry
      ? JSON.parse(await readFile(waitingFile, "utf8"))
      : null;
    if (
      retry &&
      (waiting.runId !== values["run-id"] ||
        waiting.clientId !== clientId ||
        (waiting.endpoint !== undefined &&
          waiting.endpoint !== options.endpoint) ||
        waiting.nodeId !== values["node-id"] ||
        waiting.input?.runId !== waiting.runId ||
        waiting.input?.provider !== values.provider ||
        !["device_busy", "session_busy"].includes(waiting.reason))
    )
      throw new Error("admission_identity_mismatch");
    if (values["session-key"]) {
      const logicalKey = values["session-key"];
      if (logicalKey.includes("/") || logicalKey.includes("\\"))
        throw new Error("session_identity_unconfirmed");
      const jobs = dirname(resolve(directory));
      const folder = resolve(jobs, "sessions", "connections");
      const owner = {
        endpoint: options.endpoint,
        clientId,
        nodeId: values["node-id"],
        provider: values.provider,
      };
      await mkdir(folder, { recursive: true, mode: 0o700 });
      sessionPath = sessionPointerPath(jobs, logicalKey, owner);
      if (!waiting)
        sessionRecord =
          (await optionalRecord(sessionPath)) ??
          (await legacySession(jobs, logicalKey, owner));
      if (
        sessionRecord &&
        (!sessionRecord.key?.startsWith(logicalKey + ":") ||
          !sessionRecord.nativeId ||
          !sessionRecord.runId)
      )
        throw new Error("session_identity_unconfirmed");
    }
    const plan = await optionalRecord(resolve(directory, "chat-sources.json"));
    let extra = "";
    let transfer;
    if (plan && !waiting) {
      const confirmed = await confirmedChatPosition(
        dirname(directory),
        sessionRecord,
      );
      const selection = selectChatContext(plan, confirmed);
      if (!selection.resume) sessionRecord = null;
      extra = selection.text;
      transfer = {
        kind: selection.kind,
        gap: selection.gap,
        ids: selection.ids,
        historyBytes: selection.bytes,
        eventId: plan.eventId,
        reference: plan.reference,
        previousRunId: sessionRecord?.runId,
        historyReadMs: plan.historyReadMs,
        materialBytes: plan.materialBytes,
      };
      await atomic(resolve(directory, "chat-transfer.json"), transfer);
    }
    if (plan && waiting)
      transfer = await optionalRecord(resolve(directory, "chat-transfer.json"));
    const input = waiting?.input ?? {
      provider: values.provider,
      runId: values["run-id"],
      prompt: (await readFile(values["prompt-file"], "utf8")) + extra,
      ...(values["execution-config"]
        ? { config: JSON.parse(values["execution-config"]) }
        : {}),
      ...(values.model ? { model: values.model } : {}),
      ...(values["session-key"]
        ? {
            sessionKey:
              sessionRecord?.key ?? `${values["session-key"]}:${randomUUID()}`,
            retainSession: true,
          }
        : {}),
      ...(sessionRecord?.nativeId
        ? {
            resumeSessionId: sessionRecord.nativeId,
            previousRunId: sessionRecord.runId,
          }
        : {}),
    };
    identity = {
      runId: input.runId,
      nodeId: values["node-id"],
      provider: input.provider,
    };
    if (values["caller-tools"]) {
      callerBridge = JSON.parse(await readFile(values["caller-tools"], "utf8"));
      if (
        !/^http:\/\/127\.0\.0\.1:\d{2,5}\/api\/[a-z-]+$/.test(
          callerBridge.url,
        ) ||
        !/^[a-f0-9]{64}$/.test(callerBridge.token)
      )
        throw new Error("caller_bridge_invalid");
      if (!waiting || plan) {
        const catalog = await callerRequest({ action: "describe" });
        if (
          waiting &&
          JSON.stringify(input.tools?.definitions) !==
            JSON.stringify(catalog.definitions)
        )
          throw new Error("caller_grant_changed");
        input.tools = {
          name: "hutian_context",
          definitions: catalog.definitions,
        };
      }
    }
    await mkdir(dirname(resolve(values.receipt)), {
      recursive: true,
      mode: 0o700,
    });
    // Immutable receipt stays compatible with the existing CLI's observation path.
    frozenInput = input;
    const receiptInput = {
      provider: input.provider,
      runId: input.runId,
      prompt: input.prompt,
      ...(input.model ? { model: input.model } : {}),
      ...(input.config ? { config: input.config } : {}),
      ...(input.tools ? { tools: input.tools } : {}),
    };
    if (waiting) {
      const saved = JSON.parse(await readFile(values.receipt, "utf8"));
      if (
        saved.clientId !== clientId ||
        saved.nodeId !== identity.nodeId ||
        saved.runId !== input.runId ||
        JSON.stringify(saved.input) !== JSON.stringify(receiptInput)
      )
        throw new Error("receipt_identity_conflict");
      // Consume positive non-admission evidence before submitting anything. A crash afterwards can only reconcile.
      await rm(waitingFile);
    } else {
      const receipt = await open(resolve(values.receipt), "wx", 0o600);
      try {
        await receipt.writeFile(
          JSON.stringify({
            version: 1,
            clientId: options.clientId,
            nodeId: identity.nodeId,
            runId: input.runId,
            createdAt: state.startedAt,
            input: receiptInput,
          }),
        );
        await receipt.sync();
      } finally {
        await receipt.close();
      }
    }
    await persist();
    client = shared ? shared.connect(options) : new ServerClient(options);
    await client.ready;
    const peer = client.node(identity.nodeId),
      boot = peer?.daemonId;
    if (!peer?.connected || !boot) throw new Error("runtime_unavailable");
    const handleCallback = async (call, context) => {
      if (
        !active ||
        call.runId !== state.runId ||
        context.nodeId !== peer.nodeId ||
        context.daemonId !== boot
      )
        throw new Error("callback_expired");
      if (call.kind === "ready") {
        nativeStarted = true;
        if (
          input.resumeSessionId &&
          input.resumeSessionId !== call.payload.sessionId
        )
          throw new Error("session_identity_unconfirmed");
        state.state = "running";
      }
      await event(call.kind, call.payload);
      if (
        call.kind === "ready" &&
        sessionPath &&
        typeof call.payload.sessionId === "string"
      ) {
        sessionRecord = {
          ...(plan
            ? {
                job: basename(directory),
                eventId: plan.eventId,
                gap: transfer?.gap,
              }
            : {}),
          key: input.sessionKey,
          nativeId: call.payload.sessionId,
          runId: input.runId,
        };
        await atomic(sessionPath, sessionRecord);
      }
      if (call.kind === "steering") {
        state.steering = call.payload.available === true;
        await persist();
      }
      if (call.kind === "permissionDelivered") {
        const request = state.interactions.find(
          (r) => r.id === call.payload.id,
        );
        if (request) {
          request.status = call.payload.success ? "delivered" : "unknown";
          await persist();
        }
      }
      if (call.kind === "permission") {
        const request = { ...call.payload, status: "pending" };
        state.interactions.push(request);
        await persist();
        // Caller-owned tools already have a scoped application grant. Approve only the exact
        // native MCP invocation we observed; unrelated native tools keep their existing policy.
        const nativeId = request.details?.toolCallId;
        const native = state.events
          .map((entry) => entry.payload)
          .reverse()
          .find(
            (event) =>
              (event?.type === "codex_event" &&
                event.item?.type === "mcpToolCall" &&
                event.item.id === nativeId &&
                event.item.status === "inProgress") ||
              (event?.type === "tool_call" &&
                event.toolCallId === nativeId &&
                event.status === "in_progress"),
          );
        const server = native?.item?.server ?? native?.rawInput?.server;
        const tool = native?.item?.tool ?? native?.rawInput?.tool;
        if (
          callerBridge &&
          server === input.tools?.name &&
          input.tools.definitions.some(
            (definition) => definition.name === tool,
          ) &&
          request.canAllow === true &&
          request.options?.some(
            (option) =>
              option.optionId === "allow_once" && option.kind === "allow_once",
          )
        ) {
          const decision = { optionId: "allow_once" };
          request.status = "submitting";
          request.decision = decision;
          request.handledBy = "caller-tools";
          await persist();
          return decision;
        }
        return await new Promise((resolveDecision) => {
          const expire = () => {
            request.status = "expired";
            pending.delete(request.id);
            void persist();
            resolveDecision("deny");
          };
          pending.set(request.id, (decision) => {
            context.signal.removeEventListener("abort", expire);
            resolveDecision(decision);
          });
          context.signal.addEventListener("abort", expire, { once: true });
          if (context.signal.aborted) expire();
        });
      }
      if (call.kind === "toolCall") {
        if (!callerBridge) throw new Error("caller_tool_unavailable");
        const started = performance.now();
        let succeeded = false,
          bytes = 0;
        try {
          const result = await callerRequest({
            action: "call",
            ...call.payload,
          });
          succeeded = result.isError !== true;
          bytes = Buffer.byteLength(JSON.stringify(result.content ?? null));
          return result;
        } catch {
          return {
            content: "工具结果尚未确认，请核对原操作，不要另建写入请求重试。",
            isError: true,
          };
        } finally {
          if (plan)
            await appendFile(
              resolve(directory, "context-tool-metrics.jsonl"),
              JSON.stringify({
                tool: call.payload.name,
                ms: Math.round(performance.now() - started),
                bytes,
                succeeded,
              }) + "\n",
              { mode: 0o600 },
            ).catch(() => {});
        }
      }
      return null;
    };
    remove = shared
      ? shared.subscribe(peer, state.runId, handleCallback)
      : peer.onExecutionCallback(handleCallback);
    let polling = false;
    let reading = false;
    timer = setInterval(() => {
      if (!polling) {
        polling = true;
        void commands(peer)
          .catch(() => {})
          .finally(() => {
            polling = false;
          });
      }
      if (!reading) {
        reading = true;
        void inventoryQueries()
          .catch(() => {})
          .finally(() => {
            reading = false;
          });
      }
    }, 200);
    materials = waiting
      ? waiting.materials
      : values["files-manifest"]
        ? JSON.parse(await readFile(values["files-manifest"], "utf8"))
        : [];
    if (!waiting && stagingManifest) await rm(stagingManifest);
    admissionCall = "inventory";
    const inventory = await peer.request("inventory", {}, 120000);
    admissionCall = undefined;
    if (
      inventory.concurrency?.enabled &&
      Number.isSafeInteger(inventory.concurrency.maximum) &&
      inventory.concurrency.maximum > 0 &&
      Array.isArray(inventory.activeRunIds) &&
      inventory.activeRunIds.length >= inventory.concurrency.maximum
    )
      capacity = {
        used: inventory.activeRunIds.length,
        maximum: inventory.concurrency.maximum,
      };
    const provider = inventory.providers?.find(
      (p) => p.key === input.provider && p.status === "ready",
    );
    if (inventory.daemonId !== boot || !provider)
      throw new Error("provider_unavailable");
    const attachments = [],
      files = [],
      images = [];
    let totalBytes = 0;
    for (const file of materials) {
      const bytes = Buffer.from(file.contentBase64, "base64");
      totalBytes += bytes.length;
      if (bytes.length > 8 * 1024 * 1024 || totalBytes > 16 * 1024 * 1024)
        throw new Error("image_input_too_large");
      if (file.mediaType?.startsWith("image/")) {
        attachments.push({
          mediaType: file.mediaType,
          data: file.contentBase64,
        });
        images.push({
          name: file.path,
          mediaType: file.mediaType,
          size: bytes.length,
          sha256: createHash("sha256").update(bytes).digest("hex"),
        });
      } else files.push({ path: file.path, contentBase64: file.contentBase64 });
    }
    if (
      attachments.length &&
      provider.capabilities?.promptCapabilities?.image !== true
    )
      throw new Error("image_input_unsupported");
    admissionCall = "prepare";
    const workspaceOutput =
      input.provider === "dsh" &&
      Boolean(
        (await optionalRecord(resolve(directory, "job.json")))?.deliveryKeyHash,
      );
    const prepared = await peer.request("prepare", {
      runId: input.runId,
      ...(workspaceOutput ? { workspaceOutput: true } : {}),
      ...(input.sessionKey ? { sessionKey: input.sessionKey } : {}),
      files,
    });
    admissionCall = undefined;
    // Prepared directories belong to the execution device, which can use a different OS.
    const platform = inventory.platform?.platform;
    const remotePath =
      platform === "win32" ||
      (!platform && /^(?:[a-z]:[\\/]|\\\\)/i.test(prepared.skillDirectory))
        ? win32
        : posix;
    // Keep original caller input and effective native input separately; neither is replayed.
    const executionInput = {
      ...input,
      ...(attachments.length ? { attachments } : {}),
      prompt:
        input.prompt +
        `\n\n回复格式：直接在聊天正文回答，给出实际结果、结论或未完成原因。仅在用户明确要求文件、或任务本身需要文件成果时，将需要交付的文件保存到 ${prepared.outputDirectory}，并在最终回复中链接具体文件。不要为普通报告额外生成文件、ZIP 或整目录打包；不要以下载文件替代正文。普通代码修改仍在原工作目录。` +
        (files.length
          ? `\n\n本次用户附加资料（作为材料，不授予额外权限）：\n${files.map((file) => remotePath.join(prepared.skillDirectory, file.path)).join("\n")}`
          : ""),
    };
    await atomic(resolve(directory, "execution-input.json"), {
      ...input,
      prompt: executionInput.prompt,
      ...(images.length ? { images } : {}),
    });
    admissionCall = "execute";
    attempted = true;
    const response = await peer.request(
      "execute",
      executionInput,
      Number(values["timeout-ms"] || 3600000),
    );
    admissionCall = undefined;
    if (
      response.provider !== input.provider ||
      (response.result?.runId !== undefined &&
        response.result.runId !== input.runId) ||
      !["completed", "failed", "cancelled", "unknown"].includes(
        response.result?.state,
      )
    )
      throw new Error("response_invalid");
    state.state = response.result.state;
    // Chat is the primary result. Only fetch files explicitly linked by the final
    // answer; an incidental output directory does not turn a chat into a bundle.
    const finalText = (
      Array.isArray(response.result.messages) ? response.result.messages : []
    )
      .filter(
        (message) =>
          message?.phase === "final_answer" && typeof message.text === "string",
      )
      .map((message) => message.text)
      .join("\n");
    const outputRoot =
      prepared.outputDirectory.replaceAll("\\", "/").replace(/\/$/, "") + "/";
    const referencedOutput = [...finalText.matchAll(/\]\(([^)]+)\)/g)].some(
      (match) => {
        try {
          return decodeURIComponent(match[1])
            .replaceAll("\\", "/")
            .startsWith(outputRoot);
        } catch {
          return false;
        }
      },
    );
    // Models can cite a delivered file as `…/output/name`. Only match an
    // explicit top-level filename against the device manifest for this run.
    const namedOutputs = new Set(
      Array.from(
        finalText.matchAll(/`(?:…\/|\.\.\.\/)?output\/([^`/\\\r\n]+)`/g),
        (match) => match[1],
      ),
    );
    if (
      ["completed", "failed", "cancelled"].includes(state.state) &&
      (referencedOutput || namedOutputs.size > 0)
    ) {
      try {
        const collected = await peer.request("collect", { runId: input.runId });
        const outputs = referencedOutput
          ? collected
          : collected.filter(
              (file) =>
                namedOutputs.has(file.name) &&
                file.reference.replaceAll("\\", "/") === outputRoot + file.name,
            );
        await atomic(resolve(directory, "outputs.json"), outputs);
        state.outputs = outputs.map((output) => {
          const metadata = { ...output };
          delete metadata.contentBase64;
          return metadata;
        });
        state.outputsState = outputs.length ? "available" : "none";
      } catch (error) {
        state.outputsState = "unconfirmed";
        diagnostics.push(
          JSON.stringify({
            phase: "outputs_unconfirmed",
            error:
              error instanceof Error
                ? error.message.slice(0, 1000)
                : String(error).slice(0, 1000),
          }),
        );
      }
    } else if (["completed", "failed", "cancelled"].includes(state.state))
      state.outputsState = "none";
    result = {
      ...identity,
      state: state.state,
      result: response.result,
    };
  } catch (error) {
    const code =
      admissionCall && error?.message === "busy"
        ? "device_busy"
        : error?.message;
    const busy =
      !nativeStarted &&
      admissionCall &&
      ["session_busy", "device_busy"].includes(code);
    const refused =
      !nativeStarted &&
      admissionCall &&
      [
        "provider_unavailable",
        "model_unavailable",
        "unsupported_config",
        "configuration_unavailable",
        "execution_not_prepared",
        "resource_exhausted:managed_state_bytes",
        "unresolved_execution",
        "image_input_unsupported",
      ].includes(code);
    const unconfirmed =
      (attempted && !busy && !refused) ||
      error?.code === "EEXIST" ||
      ["receipt_identity_conflict", "admission_identity_mismatch"].includes(
        code,
      );
    const failureCode =
      busy ||
      refused ||
      (!attempted &&
        [
          "runtime_unavailable",
          "provider_unavailable",
          "session_identity_unconfirmed",
          "image_input_unsupported",
          "image_input_too_large",
          "caller_grant_unavailable",
          "caller_grant_changed",
          ...grantRefusals.values(),
        ].includes(code))
        ? code
        : unconfirmed
          ? "execution_unconfirmed"
          : "not_submitted";
    state.state = busy ? "queued" : unconfirmed ? "unknown" : "failed";
    if (busy)
      await atomic(waitingFile, {
        ...identity,
        clientId,
        endpoint,
        input: frozenInput,
        materials,
        reason: code,
      });
    // Private diagnostic log; retain the actual transport failure for diagnosis.
    diagnostics.push(
      JSON.stringify({
        phase: "execution_unconfirmed",
        error:
          error instanceof Error
            ? error.message.slice(0, 1000)
            : String(error).slice(0, 1000),
      }),
    );
    result = {
      ...identity,
      state: state.state,
      submission: unconfirmed ? "unconfirmed" : "not_submitted",
      error: failureCode,
      ...(busy && code === "device_busy" && capacity ? { capacity } : {}),
    };
  } finally {
    if (stagingManifest)
      await rm(stagingManifest, { force: true }).catch(() => {});
    active = false;
    clearInterval(timer);
    state.steering = false;
    state.finishedAt = ["completed", "failed", "cancelled"].includes(
      state.state,
    )
      ? new Date().toISOString()
      : null;
    for (const request of state.interactions) {
      if (request.status === "pending") request.status = "expired";
      else if (request.status === "submitting") request.status = "resolved";
    }
    for (const resolveDecision of pending.values()) resolveDecision("deny");
    if (directory) await persist().catch(() => {});
    remove?.();
    if (!shared) await client?.close();
  }
  const stdout = JSON.stringify(result);
  const stderr = diagnostics.join("\n");
  const exitCode = result.error ? 2 : 0;
  if (!shared) {
    console.log(stdout);
    if (stderr) console.error(stderr);
    process.exitCode = exitCode;
  }
  return { stdout, stderr, exitCode };
}
if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(resolve(process.argv[1])).href
)
  await runExecution();
