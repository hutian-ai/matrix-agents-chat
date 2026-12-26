import { createHash } from "node:crypto";
import type { sessionPointerPath } from "./chat-continuity.mjs";

type Owner = Parameters<typeof sessionPointerPath>[2];
function digest(parts: unknown[]) {
  return createHash("sha256").update(JSON.stringify(parts)).digest("hex");
}

// Called under the worker's agent/room/thread/voice lock. Model, effort and persona
// can change without starting a new session. All other settings stay isolated by default.
export function chatSessionKey(
  owner: Owner,
  chat: {
    agentId: string;
    roomId: string;
    threadRootId: string | undefined;
    voiceCall?: true;
    sessionScopeVersion: string;
    config: Record<string, string> | undefined;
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
  const scope = {
    sessionScopeVersion,
    ...(chat.voiceCall && { voiceCall: true }),
  };
  return digest([...identity, "chat-v2", scope, policy]);
}
