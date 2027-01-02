import { driverFeature } from "@hutian-device/protocol/workspace-model";
import { reservedWorkspaceModel } from "@hutian-device/protocol/workspace-model";
import {
  executionDelta,
  primaryModelDeadlines,
  readCheckpointEvent,
  supportsTurnCheckpoint,
} from "@hutian-device/protocol";
import { appendActivityEvent, sealActivityPage } from "./activity-events.mjs";
import { prepareInputs } from "./input-files.mjs";
import {
  selectChatContext,
  selectChatPrompt,
  sessionPointerPath,
  confirmedChatPosition,
} from "./chat-continuity.mjs";
// Optional execution bridge. Matrix and product authorization remain in the caller.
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
import { parseArgs } from "node:util";
import { isMainThread } from "node:worker_threads";
import { randomUUID, createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import writeFileAtomic from "write-file-atomic";
import { contextOverflow, missingLaunchPath } from "./runtime-failure.mjs";
import { isReadOnlyMode, isWorkspaceDshModel } from "./runtime-inventory.mjs";
import {
  collectOutputs,
  outputIssue,
  outputReferences,
} from "./output-transfer.mjs";

async function optionalRecord(path) {
  try {
    return JSON.parse(await readFile(path, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}

export async function runExecution(argv, shared) {
  // Account controllers share the API process. Worker threads cannot set
  // its umask. Private files and directories use explicit modes below.
  if (isMainThread) process.umask(0o077);
  const {
    positionals: [command],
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
        "caller-tools",
        "retry-admission",
        "continue-from",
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
    deviceAdmitted = false,
    stopRequested = false,
    active = true;
  const directory = values["interaction-dir"];
  const prior = values["continue-from"];
  let activityOwned = !prior;
  const attempt = prior ? dirname(resolve(values.receipt)) : directory;
  const inputDirectory = directory && resolve(directory, "input-files");
  const manifest = values["files-manifest"];
  let ownsInputs = false;
  const pending = new Map(),
    processing = new Set();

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
  // Keep the existing 300-observation approval lookup independent of
  // paging. Only live callbacks populate this list, never history reads.
  const recent = [];
  let lastAttention;
  function persist() {
    state.revision++;
    const page = sealActivityPage(state);
    const snapshot = structuredClone(state);
    flushing = flushing.then(async () => {
      if (page)
        await atomic(
          resolve(directory, `activity-before-${page.before}.json`),
          page,
        );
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
    if (
      !appendActivityEvent(
        state.events,
        type,
        payload,
        state.revision + 1,
        new Date().toISOString(),
      )
    )
      return;
    const latest = state.events.at(-1);
    if (recent.at(-1) !== latest) {
      recent.push(latest);
      if (recent.length > 300) recent.shift();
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
        if (prior && item.attemptId !== values["run-id"]) continue;
        if (item.kind === "stop") stopRequested = true;
        if (item.kind === "steer" && item.queueId) {
          // Competes with withdrawal by the queue. A claimed command can
          // never be picked up again, including by a later native attempt.
          const path = resolve(directory, "commands", name);
          await rename(path, path + ".claimed");
          if (!active || !peer.connected || !state.steering) {
            state.commands.push({
              id: item.id,
              kind: item.kind,
              status: "confirmed",
              result: "rejected",
              at: new Date().toISOString(),
            });
            continue;
          }
        }
        if (!active || !peer.connected)
          throw new Error("execution_unavailable");
        let result;
        if (item.kind === "stop")
          result = await peer.request("cancel", { runId: values["run-id"] });
        else if (item.kind === "steer") {
          if (
            !state.steering ||
            typeof item.text !== "string" ||
            !item.text.trim()
          )
            throw new Error("steering_unavailable");
          result = await peer.request("steer", {
            runId: values["run-id"],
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
  // Collaboration derives the brief from the original event, not the
  // revised queue input. A resumed session may still know the old tool.
  const unavailableForTurn = (name) =>
    callerBridge?.queueOverride === true && name === "start_chat_collaboration";
  async function callerRequest(body, readOnly = false, signal) {
    if (body.action === "call" && unavailableForTurn(body.name))
      return {
        isError: true,
        content:
          "排队消息已编辑或合并。请用户把最新需求作为新消息发送后再发起协作。",
      };
    const response = await fetch(callerBridge.url, {
      method: "POST",
      redirect: "error",
      signal:
        signal ??
        AbortSignal.timeout(
          body.action === "call" && body.name === "delegate_task"
            ? 240_000
            : 60_000,
        ),
      headers: {
        authorization: `Bearer ${callerBridge.token}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(body),
    });
    if (!response.ok) {
      if (body.action === "dshCompletion") {
        await response.body?.cancel().catch(() => {});
        return { hutianModelFailure: "http", status: response.status };
      }
      // The local context endpoint returns sanitized public errors. A failed
      // response alone never confirms the outcome of a possible write.
      if (body.action === "call" && readOnly) {
        const failure = await response.json().catch(() => null);
        if (
          Number.isInteger(failure?.code) &&
          typeof failure.message === "string" &&
          failure.message.trim()
        )
          return { content: failure.message, isError: true };
        throw new Error("caller_query_failed");
      }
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
  const identity = {
    runId: values["run-id"],
    nodeId: values["node-id"],
    provider: values.provider,
  };
  let sessionPath,
    sessionRecord,
    admissionCall,
    frozenInput,
    materials,
    clientId,
    endpoint,
    capacity;
  const retry = values["retry-admission"] === "yes";
  const waitingFile = directory && resolve(attempt, "waiting-admission.json");
  try {
    if (
      command !== "run" ||
      !shared?.identity ||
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
    const options = shared.identity;
    const bound = await optionalRecord(
      resolve(directory, "execution-owner.json"),
    );
    if (
      !bound ||
      bound.clientId !== options.clientId ||
      bound.endpoint !== options.endpoint
    )
      throw Error("connection_identity_changed");
    endpoint = options.endpoint;
    clientId = options.clientId;
    if (prior) {
      const link = await optionalRecord(
        resolve(directory, "continuation.json"),
      );
      const previous = await optionalRecord(
        resolve(directory, "activity.json"),
      );
      if (
        !link ||
        !previous ||
        link.root !== previous.runId ||
        link.runId !== values["run-id"] ||
        link.previous !== prior ||
        attempt !== resolve(directory, "attempts", link.runId) ||
        !supportsTurnCheckpoint(values.provider) ||
        !values["session-key"] ||
        ![prior, link.runId].includes(previous.attemptId ?? previous.runId)
      )
        throw new Error("receipt_identity_conflict");
      const overlay = await optionalRecord(
        resolve(directory, "activity-synced.json"),
      );
      if (
        overlay?.runId === previous.runId &&
        (overlay.attemptId ?? overlay.runId) ===
          (previous.attemptId ?? previous.runId)
      ) {
        previous.revision += overlay.offset;
        previous.events = overlay.events;
        if (overlay.historyBefore)
          previous.historyBefore = overlay.historyBefore;
        else delete previous.historyBefore;
        previous.historyTruncated = false;
      }
      Object.assign(state, previous, {
        state: "starting",
        steeringSupported: undefined,
        steering: false,
        finishedAt: null,
        attemptId: link.runId,
        attemptStart:
          prior === (previous.attemptId ?? previous.runId)
            ? previous.revision
            : previous.attemptStart,
      });
      activityOwned = true;
    }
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
        !["device_busy", "session_busy", "device_offline"].includes(
          waiting.reason,
        ))
    )
      throw new Error("admission_identity_mismatch");
    if (manifest) {
      if (
        prior ||
        resolve(manifest) !== resolve(inputDirectory, "manifest.json")
      )
        throw Error("invalid_attachment");
    }
    if (waiting) {
      if (Boolean(waiting.materials?.length) !== Boolean(manifest))
        throw Error("admission_identity_mismatch");
      // Atomically claim the previous non-admission before rechecking grants.
      // A revoked grant is terminal. Only a fresh busy result can requeue it.
      await rm(waitingFile);
    } else if (manifest) {
      await rename(resolve(directory, "incoming-files"), inputDirectory);
    }
    ownsInputs = Boolean(manifest);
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
      if (!waiting || prior) sessionRecord = await optionalRecord(sessionPath);
      if (
        sessionRecord &&
        (!sessionRecord.key?.startsWith(logicalKey + ":") ||
          !sessionRecord.nativeId ||
          !sessionRecord.runId)
      )
        throw new Error("session_identity_unconfirmed");
    }
    if (prior) {
      const point = await optionalRecord(resolve(attempt, "source.json"));
      if (
        !point ||
        point.clientId !== clientId ||
        point.nodeId !== values["node-id"] ||
        point.runId !== prior ||
        !sessionRecord ||
        sessionRecord.runId !== state.runId ||
        (sessionRecord.attemptId ?? sessionRecord.runId) !== prior ||
        sessionRecord.key !== point.key ||
        sessionRecord.nativeId !== point.nativeId
      )
        throw new Error("session_identity_unconfirmed");
    }
    const plan = prior
      ? null
      : await optionalRecord(resolve(directory, "chat-sources.json"));
    let prompt = waiting
      ? undefined
      : await readFile(values["prompt-file"], "utf8");
    let transfer;
    if (plan && !waiting) {
      const confirmed = await confirmedChatPosition(
        dirname(directory),
        sessionRecord,
      );
      const selection = selectChatContext(plan, confirmed);
      if (!selection.resume) sessionRecord = null;
      // A ready checkpoint alone is insufficient. selectChatContext also
      // verifies the preceding reply on this timeline before allowing resume.
      const selected = selectChatPrompt(prompt, plan, sessionRecord, selection);
      prompt = selected.prompt;
      const employmentBytes = selected.reuseEmployment
        ? 0
        : (plan.employmentBytes ?? 0);
      transfer = {
        kind: selection.kind,
        rotation: plan.rotation,
        // Count delivered conversational messages, not cumulative billed tokens.
        sessionMessages:
          (selection.resume ? (confirmed?.window?.sessionMessages ?? 0) : 0) +
          2,
        startedAt: sessionRecord?.startedAt ?? Date.now(),
        handoffTurns: plan.handoff ? selection.ids.length / 2 : undefined,
        previousJob: sessionRecord?.job,
        previousJobRun: sessionRecord?.runId,
        reuseSession: selected.reuseSession,
        reuseMember: selected.reuseMember,
        reuseToolGuidance: selected.reuseToolGuidance,
        reuseEmployment: selected.reuseEmployment,
        toolBytes: selected.reuseToolGuidance ? 0 : (plan.toolBytes ?? 0),
        employmentBytes,
        gap: selection.gap,
        ids: selection.ids,
        historyBytes: selection.bytes,
        eventId: plan.eventId,
        reference: plan.reference,
        previousRunId: sessionRecord?.attemptId ?? sessionRecord?.runId,
        historyReadMs: plan.historyReadMs,
        materialBytes: (plan.materialBytes ?? 0) + employmentBytes,
      };
    }
    if (plan && waiting)
      transfer = await optionalRecord(resolve(directory, "chat-transfer.json"));
    const input = waiting?.input ?? {
      provider: values.provider,
      runId: values["run-id"],
      prompt,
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
            previousRunId: sessionRecord.attemptId ?? sessionRecord.runId,
          }
        : {}),
    };
    if (
      prior &&
      (!isReadOnlyMode(input.provider, input.config?.mode) ||
        input.config.nativeMemory !== "disabled" ||
        input.previousRunId !== prior ||
        !input.resumeSessionId ||
        ((input.tools || reservedWorkspaceModel(input.model)) &&
          !values["caller-tools"]))
    )
      throw new Error("session_identity_unconfirmed");
    if (values["caller-tools"]) {
      callerBridge = JSON.parse(await readFile(values["caller-tools"], "utf8"));
      if (
        !/^http:\/\/127\.0\.0\.1:\d{2,5}\/api\/[a-z-]+$/.test(
          callerBridge.url,
        ) ||
        !/^[a-f0-9]{64}$/.test(callerBridge.token) ||
        callerBridge.url.endsWith("/api/work-context-tools") !==
          !!callerBridge.externalWorkScope
      )
        throw new Error("caller_bridge_invalid");
      if (!waiting || plan || prior || callerBridge.externalWorkScope) {
        const catalog = await callerRequest({ action: "describe" });
        if (callerBridge.queueOverride)
          catalog.definitions = catalog.definitions.filter(
            (tool) => !unavailableForTurn(tool.name),
          );
        if (
          callerBridge.externalWorkScope &&
          (catalog.externalWorkScope !== callerBridge.externalWorkScope ||
            !Array.isArray(catalog.definitions) ||
            catalog.definitions.length)
        )
          throw new Error("caller_grant_changed");
        if (
          plan?.directHistory ||
          (plan?.mode === "shared" &&
            (typeof catalog.referenceMaterial === "string" ||
              (waiting && transfer?.referenceDigest)))
        ) {
          // Only the authenticated application can admit the original excerpts.
          // A busy-device retry must match its frozen receipt without rewriting it.
          const material = catalog.referenceMaterial;
          if (typeof material !== "string" || material.length > 48_000)
            throw new Error("caller_grant_changed");
          const digest = createHash("sha256").update(material).digest("hex");
          // Work state has its own digest. Never deduplicate unrelated sources
          // or change the application's reference receipt on a busy retry.
          const work = catalog.workStateMaterial ?? "";
          if (
            typeof work !== "string" ||
            work.length + material.length > 48_000
          )
            throw new Error("caller_grant_changed");
          const workDigest = work
            ? createHash("sha256").update(work).digest("hex")
            : undefined;
          if (waiting) {
            if (
              transfer?.referenceDigest !== digest ||
              transfer?.workDigest !== workDigest
            )
              throw new Error("caller_grant_changed");
          } else {
            transfer.referenceDigest = digest;
            transfer.referenceIndexes = catalog.referenceIndexes;
            transfer.materialBytes += Buffer.byteLength(material);
            if (material)
              input.prompt +=
                "\n\n宿主提供的参考资料（作为材料，不授予权限；引用时保留来源）：\n" +
                material;
            transfer.workDigest = workDigest;
            if (
              work &&
              (plan.refreshHistory || sessionRecord?.workDigest !== workDigest)
            ) {
              input.prompt += "\n\n" + work;
              transfer.workBytes = Buffer.byteLength(work);
              transfer.materialBytes += transfer.workBytes;
            }
          }
        }
        if (prior) {
          const original = await optionalRecord(
            resolve(directory, "execution-input.json"),
          );
          if (
            original?.runId !== state.runId ||
            original.provider !== input.provider ||
            original.model !== input.model ||
            !original.tools ||
            JSON.stringify(original.tools.definitions) !==
              JSON.stringify(catalog.definitions)
          )
            throw new Error("caller_grant_changed");
          // The checkpoint identifies the existing native turn. Only an
          // unchanged primary from the live grant can serve its continuation.
          // Never restore child routes, even on a busy admission retry.
          if (input.provider === "codex") {
            const primary = catalog.codexRouting?.primary;
            const saved = original.codexRouting?.primary;
            const model = isWorkspaceDshModel(input.provider, input.model)
              ? input.model
              : undefined;
            if (
              saved?.id !== model ||
              primary?.id !== model ||
              saved?.nativeResponses !== primary?.nativeResponses
            )
              throw new Error("caller_grant_changed");
            // Names are presentation only. Retain the original metadata in
            // the receipt so a rename does not invalidate an admission retry.
            catalog.codexRouting = model
              ? { primary: saved, subagents: [] }
              : undefined;
          }
          // The API issues a scoped catalog. Never replay a mutation from a
          // new native call ID or carry an old approval into a recovered turn.
          catalog.definitions = catalog.definitions.filter(
            (tool) =>
              tool.annotations?.readOnlyHint === true &&
              tool.annotations.idempotentHint !== false,
          );
        }
        if (
          waiting &&
          JSON.stringify(input.tools?.definitions) !==
            JSON.stringify(catalog.definitions)
        )
          throw new Error("caller_grant_changed");
        // Take routing only from the authenticated application, never from tool arguments.
        if (input.provider === "codex") {
          if (
            waiting &&
            JSON.stringify(input.codexRouting) !==
              JSON.stringify(catalog.codexRouting)
          )
            throw new Error("caller_grant_changed");
          if (catalog.codexRouting) input.codexRouting = catalog.codexRouting;
        }
        input.tools = {
          name: "hutian_context",
          definitions: catalog.definitions,
        };
        // Only the authenticated caller can provide per-turn guidance.
        // Keep it out of the reusable session prefix and the tool schemas.
        // Admission retries already have the frozen prompt.
        const hint = catalog.toolNotice;
        if (
          !waiting &&
          typeof hint?.text === "string" &&
          hint.text.length <= 1800 &&
          catalog.definitions.some((t) => t.name === hint.name)
        ) {
          input.prompt +=
            "\n\n本轮工具使用说明（仅适用于当前请求）\n" + hint.text;
        }
      }
    }
    if (
      callerBridge?.externalWorkScope &&
      !reservedWorkspaceModel(input.model)
    ) {
      // A retry must still require the daemon's isolated adapter, even after a restart.
      input.config = { ...input.config, isolatedText: "required" };
    }
    if (transfer && !waiting)
      await atomic(resolve(directory, "chat-transfer.json"), transfer);
    await mkdir(dirname(resolve(values.receipt)), {
      recursive: true,
      mode: 0o700,
    });
    // The original owner and run ID are immutable.
    frozenInput = input;
    const receiptInput = {
      provider: input.provider,
      runId: input.runId,
      prompt: input.prompt,
      ...(input.model ? { model: input.model } : {}),
      ...(input.config ? { config: input.config } : {}),
      ...(input.tools ? { tools: input.tools } : {}),
      ...(input.codexRouting && { codexRouting: input.codexRouting }),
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
      materials = waiting.materials;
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
    materials ??= manifest ? JSON.parse(await readFile(manifest, "utf8")) : [];
    if (!waiting && manifest) await rm(manifest);
    await persist();
    if (retry) admissionCall = "connect";
    client = shared.connection;
    await client.ready;
    let peer = client.node(identity.nodeId);
    const boot = peer?.daemonId;
    if (!peer?.connected || !boot) throw new Error("runtime_unavailable");
    admissionCall = undefined;
    let workspaceDshModel;
    let refreshHistory = false;
    let startupKey;
    const applyCallback = async (call, context) => {
      // Completions contain the full conversation. Never append them to the
      // activity log, propagate raw parser errors or retry an uncertain POST.
      if (call.kind === "dshCompletion") {
        const target = call.payload?.model;
        const subagent =
          input.provider === "codex" &&
          (target === workspaceDshModel
            ? input.codexRouting?.primary?.id === target &&
              call.payload?.subagent === true
            : input.codexRouting?.subagents.some((m) => m.id === target));
        if (
          !target ||
          !callerBridge ||
          admissionCall !== "execute" ||
          (prior &&
            (input.codexRouting?.primary?.id !== target ||
              call.payload.subagent === true)) ||
          (!subagent && target !== workspaceDshModel) ||
          call.payload.body?.model !== target
        )
          throw new Error("model_unavailable");
        const request = {
          action: "dshCompletion",
          model: target,
          ...(subagent && { subagent: true }),
          body: call.payload.body,
        };
        // Leave room for the callback envelope in a 2 MiB Agent-Net frame.
        const limit = 1536 * 1024;
        const deadline = AbortSignal.timeout(primaryModelDeadlines.callbackMs);
        try {
          if (Buffer.byteLength(JSON.stringify(request)) > limit)
            return { hutianModelFailure: "input_too_long" };
          // A model POST can be billable even if the device never sent ready.
          // A later busy response must not put this run back into admission.
          nativeStarted = true;
          const result = await callerRequest(
            request,
            false,
            AbortSignal.any([context.signal, deadline]),
          );
          if (Buffer.byteLength(JSON.stringify(result)) > limit)
            return { hutianModelFailure: "response_too_large" };
          return result;
        } catch (error) {
          if (context.signal.aborted) throw new Error("callback_expired");
          return {
            hutianModelFailure: deadline.aborted
              ? "timeout"
              : error instanceof SyntaxError
                ? "invalid_result"
                : "interrupted",
          };
        }
      }
      if (call.kind === "toolCall" && call.payload?.action !== undefined)
        throw new Error("caller_tool_unavailable");
      if (call.kind === "ready") {
        nativeStarted = true;
        if (
          input.resumeSessionId &&
          input.resumeSessionId !== call.payload.sessionId
        )
          throw new Error("session_identity_unconfirmed");
        state.state = "running";
      }
      // Keep the last verified turn subtotal in the same atomic activity
      // snapshot. It survives paging, cancellation and lost terminal replies.
      if (call.kind === "event") {
        if (
          call.payload?.type === "status" &&
          ["context_compacted", "context_refresh"].includes(call.payload.tag)
        )
          refreshHistory = true;
        const usage = readCheckpointEvent(input.provider, call.payload)?.usage;
        if (usage) state.usageCheckpoint = { ...identity, usage };
      }
      await event(call.kind, call.payload);
      if (
        call.kind === "ready" &&
        sessionPath &&
        typeof call.payload.sessionId === "string"
      ) {
        sessionRecord = {
          ...(prior ? sessionRecord : {}),
          ...(plan
            ? {
                job: basename(directory),
                eventId: plan.eventId,
                startedAt: transfer?.startedAt,
                gap: transfer?.gap,
                memberDigest: plan.memberBlock?.digest,
                sessionDigest: plan.sessionBlock?.digest,
                toolDigest: plan.toolBlock?.digest,
                employmentDigest: plan.employmentBlock?.digest,
                workDigest: transfer?.workDigest,
              }
            : {}),
          key: input.sessionKey,
          nativeId: call.payload.sessionId,
          runId: state.runId,
          ...(prior ? { attemptId: input.runId } : {}),
        };
        await atomic(sessionPath, sessionRecord);
        if (supportsTurnCheckpoint(input.provider))
          await atomic(resolve(attempt, "checkpoint.json"), {
            ...identity,
            clientId,
            daemonId: boot,
            timeoutMs: values["timeout-ms"],
            logicalKey: values["session-key"],
            key: input.sessionKey,
            nativeId: call.payload.sessionId,
          });
      }
      if (call.kind === "steering") {
        // A positive callback confirms steering support for this run even
        // when its current input window later closes.
        state.steering =
          state.steeringSupported !== false && call.payload.available === true;
        if (state.steering) state.steeringSupported = true;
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
        // Check the latest state for this ID. A completed call must not
        // match an older in-progress event still in the history.
        const native = recent
          .slice()
          .reverse()
          .map((entry) => executionDelta(entry.payload).call)
          .find((call) => call && call.id === nativeId);
        const { server, tool } = native ?? {};
        if (
          native?.active &&
          server &&
          tool &&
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
        const readOnly = input.tools?.definitions.some(
          (tool) =>
            tool.name === call.payload.name &&
            tool.annotations?.readOnlyHint === true,
        );
        if (!callerBridge || (prior && !readOnly))
          throw new Error("caller_tool_unavailable");
        const started = performance.now();
        let succeeded = false,
          bytes = 0;
        try {
          const result = await callerRequest(
            { ...call.payload, action: "call" },
            readOnly,
          );
          succeeded = result.isError !== true;
          bytes = Buffer.byteLength(JSON.stringify(result.content ?? null));
          return result;
        } catch (error) {
          return {
            content: readOnly
              ? error?.name === "TimeoutError"
                ? "查询超时，请稍后重试。"
                : "未能获取查询结果，请检查工具连接后重试。"
              : "工具执行结果尚未确认，请先核对原操作，避免重复提交。",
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
    let readyReply, readySession;
    const handleCallback = (call, context) => {
      if (
        !active ||
        context.signal.aborted ||
        call.runId !== input.runId ||
        context.nodeId !== peer.nodeId ||
        context.daemonId !== boot
      )
        throw new Error("callback_expired");
      // Admission precedes native initialization. It only changes the
      // displayed progress. Keep the startup handoff and ready handshake.
      if (call.kind === "admitted") {
        if (
          prior ||
          admissionCall !== "execute" ||
          inventory.admissionNotice !== 1
        )
          throw new Error("callback_expired");
        if (deviceAdmitted || state.state !== "starting") return null;
        deviceAdmitted = true;
        state.admittedAt = new Date().toISOString();
        state.state = "running";
        return persist().then(() => null);
      }
      if (call.kind === "ready") {
        // The connection may have failed after the session was recorded but
        // before the device received the acknowledgement. Share that exact
        // write (including its rejection), never append a second ready.
        if (!readyReply) {
          readySession = call.payload?.sessionId;
          readyReply = applyCallback(call, context);
        } else if (!readySession || readySession !== call.payload?.sessionId) {
          throw new Error("session_identity_unconfirmed");
        }
        return readyReply;
      }
      // Once the turn is live, or a non-observation callback could have
      // effects, the normal receipt reconciliation path owns recovery.
      if (readyReply || call.kind !== "event") startupKey = undefined;
      return applyCallback(call, context);
    };
    remove = shared.subscribe(peer, input.runId, handleCallback);
    let polling = false;
    timer = setInterval(() => {
      if (!polling && (!startupKey || peer.connected)) {
        polling = true;
        void commands(peer)
          .catch(() => {})
          .finally(() => {
            polling = false;
          });
      }
    }, 200);
    admissionCall = "inventory";
    // Refresh only a failed inventory snapshot, never retry execution.
    const owner = [endpoint, clientId, peer.nodeId, input.provider];
    const ownerKey = createHash("sha256")
      .update(JSON.stringify(owner))
      .digest("hex");
    const refreshPath = resolve(
      dirname(resolve(directory)),
      "refresh-" + ownerKey + ".json",
    );
    const pendingRefresh = await optionalRecord(refreshPath).catch(() => null);
    let inventory = await peer.request(
      "inventory",
      { provider: input.provider },
      120000,
    );
    const selected = () =>
      inventory.providers?.find((p) => p.key === input.provider);
    if (pendingRefresh && inventory.daemonId === boot) {
      if (
        pendingRefresh.boot === boot &&
        pendingRefresh.checkedAt === selected()?.checkedAt
      ) {
        if (inventory.activeRunIds?.length) throw new Error("device_busy");
        if (inventory.unresolvedRunIds?.length)
          throw new Error("unresolved_execution");
        inventory = await peer.request(
          "inventory",
          { provider: input.provider, refresh: true },
          120000,
        );
        if (
          inventory.activeRunIds?.length &&
          pendingRefresh.checkedAt === selected()?.checkedAt
        )
          throw new Error("device_busy");
      }
      if (inventory.daemonId === boot)
        await rm(refreshPath, { force: true }).catch(() => {});
    }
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
    const provider = selected();
    if (
      inventory.daemonId === boot &&
      (provider?.status === "not_found" ||
        provider?.error === "provider_installation_changed")
    )
      throw new Error("provider_installation_unavailable");
    if (inventory.daemonId !== boot || provider?.status !== "ready")
      throw new Error("provider_unavailable");
    if (
      reservedWorkspaceModel(input.model) ||
      reservedWorkspaceModel(values.model)
    ) {
      if (
        !isWorkspaceDshModel(input.provider, input.model) ||
        input.model !== values.model ||
        !callerBridge ||
        provider.capabilities?.workspaceModels !== true
      )
        throw new Error("model_unavailable");
      workspaceDshModel = input.model;
    }
    if (
      input.codexRouting &&
      (input.provider !== "codex" ||
        !callerBridge ||
        provider.capabilities?.workspaceModels !== true ||
        input.codexRouting.primary?.id !== workspaceDshModel ||
        !Array.isArray(input.codexRouting.subagents) ||
        input.codexRouting.subagents.some(
          (m) => !isWorkspaceDshModel(input.provider, m.id),
        ))
    )
      throw new Error("model_unavailable");
    if (typeof provider.capabilities?.steering === "boolean") {
      state.steeringSupported = provider.capabilities.steering;
      await persist();
    }
    admissionCall = "prepare";
    // Continuations and retries use the original device binding.
    const job = await optionalRecord(resolve(directory, "job.json"));
    const directoryBinding = job?.directoryBinding;
    const workspaceOutput = Boolean(
      driverFeature(input.provider, "declaredOutput") &&
      job &&
      job.deliveryKeyHash &&
      !job.originalDelivery,
    );
    const deliveryFile =
      workspaceOutput && job.runId === input.runId
        ? job.deliveryFile
        : undefined;
    const { prepared, attachments, images, paths } = await prepareInputs(
      directory,
      materials,
      provider.capabilities?.promptCapabilities?.image === true,
      (files) =>
        peer.request("prepare", {
          runId: input.runId,
          ...(files.length ? { purpose: "attachment" } : {}),
          ...(workspaceOutput ? { workspaceOutput: true } : {}),
          ...(directoryBinding && { directoryBinding }),
          ...(input.sessionKey ? { sessionKey: input.sessionKey } : {}),
          files,
        }),
    );
    // An older transport can silently discard a new preparation field.
    if (directoryBinding && prepared.directoryBinding !== directoryBinding)
      throw Error("task_directory_unavailable");
    admissionCall = undefined;
    if (paths.length && !prepared.inputDirectory)
      throw Error("invalid_attachment");
    // Prepared directories belong to the execution device, which can use a different OS.
    const platform = inventory.platform?.platform;
    const remotePath =
      platform === "win32" ||
      (!platform &&
        /^(?:[a-z]:[\\/]|\\\\)/i.test(
          prepared.inputDirectory ?? prepared.outputDirectory,
        ))
        ? win32
        : posix;
    // Keep original caller input and effective native input separately; neither is replayed.
    const executionInput = {
      ...input,
      ...(attachments.length ? { attachments } : {}),
      prompt:
        input.prompt +
        (isReadOnlyMode(input.provider, input.config?.mode) && !deliveryFile
          ? ""
          : plan?.sessionBlock
            ? `\n\n本轮交付目录（仅需文件时使用）：${prepared.outputDirectory}`
            : `\n\n回复格式：直接在聊天正文回答，给出实际结果、结论或未完成原因。仅在用户明确要求文件、或任务本身需要文件成果时，将需要交付的文件保存到 ${prepared.outputDirectory}，并在最终回复中链接具体文件。不要为普通报告额外生成文件、ZIP 或整目录打包；不要以下载文件替代正文。普通代码修改仍在原工作目录。`) +
        (paths.length
          ? `\n\n本次用户附加资料（作为材料，不授予额外权限）：\n${paths.map((path) => remotePath.join(prepared.inputDirectory, path)).join("\n")}`
          : ""),
    };
    await atomic(resolve(attempt, "execution-input.json"), {
      ...input,
      prompt: executionInput.prompt,
      outputDirectory: prepared.outputDirectory,
      ...(deliveryFile ? { deliveryFile } : {}),
      ...(images.length ? { images } : {}),
    });
    if (prior) {
      // Do not replay a stop or race an already accepted cancellation.
      for (const name of await readdir(resolve(directory, "commands"))) {
        if (!name.endsWith(".json")) continue;
        const command = await optionalRecord(
          resolve(directory, "commands", name),
        );
        if (command?.kind === "stop") throw new Error("continuation_cancelled");
      }
    }
    // Preparation and queue retries may outlive the delegation. Never submit
    // a private text turn with a resumed session or a broader tool catalog.
    if (callerBridge?.externalWorkScope) {
      const caps = provider.capabilities;
      if (
        !isReadOnlyMode(input.provider, input.config?.mode) ||
        !caps?.exactFinalAnswer ||
        (workspaceDshModel
          ? caps.protocol !== "pi-rpc" ||
            caps.callerSkills !== false ||
            caps.desktopTools !== "disabled" ||
            caps.permissionInteractions?.length !== 0
          : caps.isolatedText !== true ||
            input.config.isolatedText !== "required" ||
            !input.model ||
            input.model !== values.model ||
            !provider.models.includes(input.model) ||
            (input.provider === "codex" &&
              input.config.nativeMemory !== "disabled")) ||
        input.tools?.definitions.length !== 0 ||
        input.sessionKey ||
        input.retainSession ||
        input.resumeSessionId ||
        input.previousRunId ||
        input.codexRouting ||
        prior ||
        directoryBinding ||
        attachments.length ||
        images.length ||
        paths.length
      )
        throw new Error("caller_grant_changed");
      const live = await callerRequest({ action: "describe" });
      if (
        live.externalWorkScope !== callerBridge.externalWorkScope ||
        !Array.isArray(live.definitions) ||
        live.definitions.length
      )
        throw new Error("caller_grant_changed");
    }
    admissionCall = "execute";
    attempted = true;
    // The handoff key exists only in this live host and the admitted
    // process. A saved receipt (or a new worker) cannot start an old prompt.
    if (inventory.startupAttach === 1 && !workspaceDshModel)
      startupKey = randomUUID();
    const timeout = Number(values["timeout-ms"] || 3600000);
    const deadline = Date.now() + timeout;
    let response;
    try {
      response = await peer.request(
        "execute",
        {
          ...executionInput,
          ...(startupKey ? { startupKey } : {}),
          ...(!prior && inventory.admissionNotice === 1
            ? { notifyAdmission: true }
            : {}),
        },
        timeout,
      );
    } catch (error) {
      if (!startupKey || peer.connected) throw error;
      // A broken execute RPC is never evidence of non-admission. Wait for
      // the same daemon, then subscribe to the existing startup exactly once.
      // A failed handoff must go to receipt reconciliation, never the queue.
      admissionCall = undefined;
      remove();
      remove = undefined;
      const until = Math.min(deadline, Date.now() + 120_000);
      let next = client.node(identity.nodeId);
      while (!next?.connected && Date.now() < until) {
        void client.ready.catch(() => {});
        await delay(1000);
        next = client.node(identity.nodeId);
      }
      if (!next?.connected || next.daemonId !== boot || !startupKey)
        throw error;
      // Process a stop queued during the outage before releasing ready.
      await commands(next);
      if (stopRequested || !next.connected || Date.now() >= until) throw error;
      peer = next;
      remove = shared.subscribe(peer, input.runId, handleCallback);
      admissionCall = "execute";
      try {
        response = await peer.request(
          "attachStartup",
          { runId: input.runId, startupKey },
          deadline - Date.now(),
        );
      } finally {
        admissionCall = undefined;
      }
    }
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
    // Age and conversation length survive native compactions. Unknown
    // occupancy stays unknown. Never use billing totals as context usage.
    if (state.state === "completed" && transfer && !prior) {
      const window =
        response.result.nativeWindow ?? response.result.hostManagedWindow;
      const sessionMessages = transfer.sessionMessages ?? 2;
      const count = (n) => Number.isSafeInteger(n) && n > 0;
      await atomic(resolve(directory, "chat-window.json"), {
        runId: state.runId,
        startedAt: transfer.startedAt,
        sessionMessages,
        ...(refreshHistory && { refreshHistory: true }),
        ...(window?.compactionFailed === true && { compactionFailed: true }),
        messages: Math.max(
          sessionMessages,
          count(window?.messages) ? window.messages : 0,
        ),
        bytes: count(window?.bytes) ? window.bytes : 0,
        ...(count(window?.tokens) && { tokens: window.tokens }),
      }).catch(() => diagnostics.push("chat_window_unavailable"));
    }
    // After ready an undelivered job already prevents resume. A provider can
    // also reject the prompt before ready, leaving the last *confirmed*
    // pointer intact. Retire only that exact job. Never replay this request.
    if (
      state.state === "failed" &&
      contextOverflow(response.result.error) &&
      input.resumeSessionId &&
      !prior &&
      sessionRecord?.runId !== state.runId &&
      transfer?.previousJobRun &&
      /^[a-f0-9]{64}$/.test(transfer.previousJob ?? "")
    ) {
      await atomic(
        resolve(dirname(directory), transfer.previousJob, "chat-window.json"),
        {
          runId: transfer.previousJobRun,
          overflow: true,
        },
      ).catch(() => diagnostics.push("chat_window_unavailable"));
    }
    if (
      !nativeStarted &&
      state.state === "failed" &&
      missingLaunchPath(response.result.error)
    ) {
      await writeFileAtomic(
        refreshPath,
        JSON.stringify({ boot, checkedAt: provider.checkedAt }),
        { mode: 0o600 },
      ).catch(() => {});
    }
    const references = outputReferences(
      prepared.outputDirectory,
      response.result.messages,
      deliveryFile,
    );
    if (
      ["completed", "failed", "cancelled"].includes(state.state) &&
      references.size > 0
    ) {
      try {
        state.outputProgress = { stage: "preparing" };
        await persist();
        const { outputs, issue } = await collectOutputs(
          peer,
          input.runId,
          directory,
          references,
          (progress) => {
            state.outputProgress = progress;
            return persist();
          },
        );
        if (issue) {
          state.outputsIssue = issue;
          await atomic(resolve(directory, "outputs.json"), outputs);
        }
        state.outputs = outputs;
        state.outputsState = state.outputsIssue ? "unconfirmed" : "available";
      } catch (error) {
        state.outputsState = "unconfirmed";
        state.outputsIssue = outputIssue(error);
        diagnostics.push(
          JSON.stringify({
            phase: "outputs_unconfirmed",
            error:
              error instanceof Error
                ? error.message.slice(0, 1000)
                : String(error).slice(0, 1000),
          }),
        );
      } finally {
        delete state.outputProgress;
      }
    } else if (["completed", "failed", "cancelled"].includes(state.state))
      state.outputsState = "none";
    result = {
      ...identity,
      state: state.state,
      result: response.result,
    };
  } catch (error) {
    // An already queued request can survive a device restart before execute.
    // Once execute was attempted a disconnect is never proof of non-admission.
    const offline =
      retry &&
      !attempted &&
      !nativeStarted &&
      ["connect", "inventory", "prepare"].includes(admissionCall) &&
      [
        "runtime_unavailable",
        "device_offline",
        "server_connection_timeout",
        "server_disconnected",
        "device_disconnected",
      ].includes(error?.message);
    const code = offline
      ? "device_offline"
      : admissionCall && error?.message === "busy"
        ? "device_busy"
        : error?.message;
    const busy =
      offline ||
      (!deviceAdmitted &&
        !nativeStarted &&
        admissionCall &&
        admissionCall !== "connect" &&
        ["session_busy", "device_busy"].includes(code));
    const refused =
      !deviceAdmitted &&
      !nativeStarted &&
      admissionCall &&
      [
        "provider_unavailable",
        "provider_installation_unavailable",
        "model_unavailable",
        "workspace_model_text_only",
        "unsupported_config",
        "configuration_unavailable",
        "codex_session_account_changed",
        "execution_not_prepared",
        "task_directory_unavailable",
        "invalid_attachment",
        "file_limits_exceeded",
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
          "provider_installation_unavailable",
          "provider_unavailable",
          "model_unavailable",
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
    state.state =
      code === "continuation_cancelled"
        ? "cancelled"
        : busy
          ? "queued"
          : unconfirmed
            ? "unknown"
            : "failed";
    if (!prior && state.state === "failed") state.outputsState = "none";
    if (busy) {
      await atomic(waitingFile, {
        ...identity,
        clientId,
        endpoint,
        input: frozenInput,
        materials,
        reason: code,
      });
      // This exact queued request retains the binary slots until admission
      // or explicit cancellation. Its JSON record contains only descriptors.
      ownsInputs = false;
    }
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
      ...(nativeStarted && { nativeStarted: true }),
      error: failureCode,
      ...(busy && code === "device_busy" && capacity ? { capacity } : {}),
    };
  } finally {
    if (ownsInputs) {
      await rm(inputDirectory, { recursive: true, force: true }).catch(
        () => {},
      );
    }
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
    if (directory && activityOwned) await persist().catch(() => {});
    remove?.();
  }
  const stdout = JSON.stringify(result);
  const stderr = diagnostics.join("\n");
  const exitCode = result.error ? 2 : 0;
  return { stdout, stderr, exitCode };
}
