export function runtimeInventory(
  client: { listNodes(): unknown[] },
  nodeId?: string,
): Promise<{ nodes: Array<Record<string, unknown>> }>;
