import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm } from "node:fs/promises";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import writeFileAtomic from "write-file-atomic";
import { loadClientOptions } from "@harness-dock/client";
import { readSharedDock } from "./shared-execution.mjs";
import { activeHostRequests } from "./host-worker.js";
import { jobLocation, HostRequestError } from "./dock-host.js";
import type { AgentProfile } from "./agents.js";

const root = resolve(import.meta.dirname, "..");
export async function readHostRuntime(
  clientId: string,
  nodeId: string | undefined,
  agents: AgentProfile[],
) {
  const mappings = JSON.parse(
    await readFile(resolve(root, ".local/host-connections.json"), "utf8"),
  );
  if (typeof mappings.workspace !== "string")
    throw new HostRequestError("执行入口尚未配置工作台连接。");
  try {
    return await readSharedDock({
      kind: "inventory",
      config: resolve(root, mappings.workspace),
      clientId,
      nodeId,
    });
  } catch (error) {
    if ((error as Error).message === "connection_identity_changed")
      throw new HostRequestError(
        "页面与执行入口的连接身份不一致，请核对本机连接映射。",
      );
    if (
      !["ELOCKED", "OLD_OWNER"].includes(
        (error as NodeJS.ErrnoException).code ?? "",
      )
    )
      throw error;
  }
  const workspaceOptions = await loadClientOptions(
    resolve(root, mappings.workspace),
  );
  if (workspaceOptions.clientId !== clientId)
    throw new HostRequestError(
      "页面与执行入口的连接身份不一致，请核对本机连接映射。",
    );
  // A worker started before shared reads were supported can still answer via its original mailbox.
  for (let attempt = 0; attempt < 3; attempt++) {
    const operations = await activeHostRequests();
    for (const active of operations) {
      const agent = agents.find((a) => a.id === active.agentId);
      if (!agent) continue;
      const directory = jobLocation(
        agent.client,
        active.roomId,
        active.eventId,
      ).directory;
      const options = await loadClientOptions(
        resolve(directory, "dock-client.json"),
      ).catch((error) => {
        if (error.code === "ENOENT") return null;
        throw error;
      });
      if (options?.clientId !== clientId) continue;
      const stillActive = async () =>
        (await activeHostRequests()).some((op) => op.id === active.id);
      const folder = resolve(directory, "runtime-queries");
      await mkdir(folder, { recursive: true, mode: 0o700 });
      const id = randomUUID();
      await writeFileAtomic(
        resolve(folder, `${id}.request.json`),
        JSON.stringify({ clientId, nodeId }),
        { mode: 0o600 },
      );
      for (let poll = 0; poll < 55; poll++) {
        try {
          const result = JSON.parse(
            await readFile(resolve(folder, `${id}.response.json`), "utf8"),
          );
          if (result.error)
            throw new HostRequestError(
              "执行连接上的设备读取尚未确认，请稍后刷新。",
            );
          await Promise.all(
            ["request", "response"].map((kind) =>
              rm(resolve(folder, `${id}.${kind}.json`), { force: true }),
            ),
          );
          return result;
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        }
        if (!(await stillActive())) break;
        await delay(200);
      }
      if (await stillActive())
        throw new HostRequestError(
          "原工作正在运行，设备列表暂未确认；不需要重新配置连接。",
        );
      continue;
    }
    await delay(200);
  }
  throw new HostRequestError("执行连接状态已改变，请刷新原入口。");
}
