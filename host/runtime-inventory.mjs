// Only public inventory; never opens a second connection for an active owner.
export async function runtimeInventory(client, nodeId) {
  const nodes = client
    .listNodes()
    .filter((n) => !nodeId || n.nodeId === nodeId);
  return {
    nodes: await Promise.all(
      nodes.map(async (node) => {
        if (!node.connected) return { ...node, inventory: null };
        try {
          const peer = client.node(node.nodeId);
          const inventory = await peer.request("inventory", {}, 8000);
          // The inventory request can establish a direct path.
          const route = peer.route;
          return {
            ...node,
            inventory,
            ...(peer.connected &&
            peer.daemonId === node.daemonId &&
            (route === "lan" || route === "relay")
              ? { route }
              : {}),
          };
        } catch {
          return { ...node, inventory: null, error: "inventory_unconfirmed" };
        }
      }),
    ),
  };
}
