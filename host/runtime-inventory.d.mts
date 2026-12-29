export function isReadOnlyMode(provider: unknown, mode: unknown): boolean;

export function isWorkspaceDshModel(
  provider: unknown,
  model: unknown,
): model is string;

export function runtimeInventory(
  client: { listNodes(): unknown[] },
  nodeId?: string,
  provider?: string,
): Promise<{ nodes: Array<Record<string, unknown>> }>;
