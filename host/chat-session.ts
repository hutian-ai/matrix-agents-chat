import { createHash } from "node:crypto";
import type { sessionPointerPath } from "./chat-continuity.mjs";

type Owner = Parameters<typeof sessionPointerPath>[2];
function digest(parts: unknown[]) {
  return createHash("sha256").update(JSON.stringify(parts)).digest("hex");
}

// Native model, effort and persona changes preserve the session. Each workspace
// DSH model is a separate destination for private conversation history.
export function chatSessionKey(
  owner: Owner,
  chat: {
    agentId: string;
    roomId: string;
    threadRootId: string | undefined;
    voiceCall?: true;
    sessionScopeVersion: string;
    workspaceDshModel?: string | undefined;
    checkpointOnly?: true;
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
    ...(chat.checkpointOnly && { checkpointOnly: true }),
    ...(chat.workspaceDshModel && {
      workspaceDshModel: chat.workspaceDshModel,
    }),
  };
  return digest([...identity, "chat-v2", scope, policy]);
}
