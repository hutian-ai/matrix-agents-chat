import { createHash } from "node:crypto";
import { readFile, readdir } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import writeFileAtomic from "write-file-atomic";
import { sessionPointerPath } from "./chat-continuity.mjs";

type Owner = Parameters<typeof sessionPointerPath>[2];
type Selection = {
  instructionsVersion?: string;
  model?: string;
  effort?: string;
};

function digest(parts: unknown[]) {
  return createHash("sha256").update(JSON.stringify(parts)).digest("hex");
}

async function optionalJson(path: string) {
  try {
    return JSON.parse(await readFile(path, "utf8"));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw error;
  }
}

// Called under the worker's agent/room/thread lock. Model, effort and persona
// can change without starting a new session. All other settings stay isolated by default.
export async function chatSessionKey(
  jobs: string,
  owner: Owner,
  chat: {
    agentId: string;
    roomId: string;
    threadRootId: string | undefined;
    sessionScopeVersion: string;
    config: Record<string, string> | undefined;
    jobScope: (eventId: string) => string;
  },
) {
  const { agentId, roomId, threadRootId, sessionScopeVersion, config } = chat;
  const identity = [
    agentId,
    roomId,
    ...(threadRootId ? [threadRootId] : []),
    owner.nodeId,
    owner.provider,
  ];
  const policy = { ...config };
  delete policy.effort;
  const scope = { sessionScopeVersion };
  const stable = digest([...identity, "chat-v2", scope, policy]);
  const path = sessionPointerPath(jobs, stable, owner);

  // Keep the original Dock key and working directory for pre-upgrade chats.
  // Recompute keys from the CURRENT identity, grants and policy, never take
  // a key from another conversation, even when looking up an old selection.
  function legacyKey({ instructionsVersion, model, effort }: Selection) {
    const settings = Object.fromEntries(
      Object.entries({ ...policy, ...(effort ? { effort } : {}) }).sort(
        ([a], [b]) => a.localeCompare(b),
      ),
    );
    return digest([
      ...identity,
      instructionsVersion ?? "",
      scope,
      model ?? "",
      settings,
    ]);
  }

  if (await optionalJson(path)) return stable;
  const binding = path + ".legacy";
  const saved = await optionalJson(binding);
  if (saved) return legacyKey(saved);

  // Only the first dispatch without a binding needs to inspect old pointers.
  const folder = dirname(path);
  const files = await readdir(folder).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return [];
    throw error;
  });
  let latest: { at: number; selection: Selection } | undefined;
  for (const file of files) {
    if (!/^[a-f0-9]{64}\.json$/.test(file)) continue;
    const candidate = resolve(folder, file);
    // A damaged index for a different room must not block new chats.
    const pointer = await optionalJson(candidate).catch((error) => {
      if (error instanceof SyntaxError) return null;
      throw error;
    });
    if (
      typeof pointer?.eventId !== "string" ||
      !pointer.nativeId ||
      pointer.job !== chat.jobScope(pointer.eventId)
    )
      continue;
    const job = await optionalJson(resolve(jobs, pointer.job, "job.json"));
    if (
      !job?.replyEventId ||
      !Number.isFinite(job.deliveredAt) ||
      job.deliveredAt <= (latest?.at ?? 0) ||
      job.scope !== pointer.job ||
      job.runId !== pointer.runId ||
      job.nodeId !== owner.nodeId ||
      job.provider !== owner.provider ||
      (job.threadRootId ?? null) !== (threadRootId ?? null)
    )
      continue;
    const selection = {
      instructionsVersion: job.instructionsVersion,
      model: job.model,
      effort: job.config?.effort,
    };
    const key = legacyKey(selection);
    if (
      pointer.key?.startsWith(key + ":") &&
      sessionPointerPath(jobs, key, owner) === candidate
    )
      latest = { at: job.deliveredAt, selection };
  }
  if (!latest) return stable;
  await writeFileAtomic(binding, JSON.stringify(latest.selection), {
    mode: 0o600,
  });
  return legacyKey(latest.selection);
}
