import { readOnlyMode } from "@hutian-device/protocol";
// The device still validates support for the requested mode at admission.
export function isReadOnlyMode(provider, mode) {
  const expected = readOnlyMode(provider);
  return !!expected && mode === expected;
}

export { workspaceModelFor as isWorkspaceDshModel } from "@hutian-device/protocol/workspace-model";

// Only public inventory; never opens a second connection for an active owner.
export async function runtimeInventory(client, nodeId, provider) {
  const nodes = client
    .listNodes()
    .filter((n) => !nodeId || n.nodeId === nodeId);
  return {
    nodes: await Promise.all(
      nodes.map(async (node) => {
        if (!node.connected) return { ...node, inventory: null };
        try {
          const peer = client.node(node.nodeId);
          const inventory = peer.readInventory
            ? await peer.readInventory(!!nodeId, provider)
            : await peer.request(
                "inventory",
                provider ? { provider } : { progressive: true },
                8000,
              );
          // A response from a replaced session is never a current inventory.
          if (
            !peer.connected ||
            peer !== client.node(node.nodeId) ||
            peer.daemonId !== node.daemonId ||
            inventory.daemonId !== peer.daemonId ||
            inventory.nodeId !== node.nodeId
          )
            throw Error("device_disconnected");
          // The inventory request can establish a direct path.
          const route = peer.route;
          const rttMs = peer.rttMs;
          const pathKind = route === "direct" ? peer.pathKind : undefined;
          return {
            ...node,
            inventory,
            ...(route === "direct" || route === "relay"
              ? { route, rttMs }
              : {}),
            ...(pathKind === "lan" || pathKind === "nat" ? { pathKind } : {}),
          };
        } catch {
          const peer = client.node(node.nodeId);
          return {
            ...node,
            connected: !!peer?.connected && peer.daemonId === node.daemonId,
            inventory: null,
            error: "inventory_unconfirmed",
          };
        }
      }),
    ),
  };
}
