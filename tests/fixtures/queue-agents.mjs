import { access, writeFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
export const agent = {
  id: "agent",
  client: { getSafeUserId: () => "user", getDeviceId: () => "device" },
};
export async function loadAgentProfiles() {
  if (process.argv.includes("--operation")) {
    const gate = new URL("../pause-child", import.meta.url);
    if (
      await access(gate).then(
        () => true,
        () => false,
      )
    ) {
      await writeFile(new URL("../child-ready", import.meta.url), "");
      while (
        await access(gate).then(
          () => true,
          () => false,
        )
      )
        await delay(10);
    }
  }
  return [agent];
}
