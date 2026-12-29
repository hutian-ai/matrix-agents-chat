export function sessionPointerPath(
  jobs: string,
  logicalKey: string,
  owner: {
    endpoint: string;
    clientId: string;
    nodeId?: string | undefined;
    provider?: string | undefined;
  },
): string;
export function confirmedChatPosition(
  jobs: string,
  pointer: unknown,
): Promise<{
  eventId: string;
  replyEventId: string;
  gap: boolean;
  deliveredAt?: number;
  window?: {
    sessionMessages?: number;
    refreshHistory?: boolean;
    compactionFailed?: boolean;
    messages: number;
    bytes: number;
    tokens?: number;
    startedAt: number;
  };
} | null>;
