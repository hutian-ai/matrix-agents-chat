import { mkdir, readFile, stat } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";
import { loadDotenv } from "c12";
import { type MatrixClient } from "matrix-js-sdk";
import { loadLocalClient, loadSessionFile } from "../src/local.js";
import { localRoot as root } from "../src/local-root.mjs";
import { createMatrixClient } from "../src/matrix-client.js";
import { provisionIdentity } from "../src/identity.js";
import lockfile from "proper-lockfile";
import writeFileAtomic from "write-file-atomic";

export interface AgentProfile {
  id: string;
  name: string;
  description: string;
  client: MatrixClient;
  hostConfigFile?: string;
}

function privateFile(value: unknown) {
  if (typeof value !== "string" || !value)
    throw new Error("AGENT_CONFIG_INVALID");
  const file = resolve(root, value);
  const within = relative(resolve(root, ".local"), file);
  if (!within || isAbsolute(within) || within.startsWith(".."))
    throw new Error("AGENT_CONFIG_INVALID");
  return file;
}

/** 本机宿主的身份与执行配置映射；房间成员关系始终读取 Matrix。 */
export async function loadAgentProfiles(
  onlyId?: string,
): Promise<AgentProfile[]> {
  let raw: unknown;
  try {
    raw = JSON.parse(
      await readFile(resolve(root, ".local/agents.json"), "utf8"),
    );
  } catch (error) {
    if (!(
      error &&
      typeof error === "object" &&
      "code" in error &&
      error.code === "ENOENT"
    ))
      throw error;
    raw = [
      {
        id: "assistant",
        name: "协作助手",
        description: "通用讨论与文字协作",
        sessionFile: ".local/matrix-peer-session.json",
        hostConfigFile: ".local/agent-host.env",
      },
    ];
  }
  if (!Array.isArray(raw)) throw new Error("AGENT_CONFIG_INVALID");
  const profiles: AgentProfile[] = [];
  const ids = new Set<string>();
  for (const item of raw) {
    if (
      !item ||
      typeof item.id !== "string" ||
      !/^[a-z][a-z0-9-]{0,49}$/u.test(item.id) ||
      typeof item.name !== "string" ||
      !item.name.trim() ||
      item.name.length > 80 ||
      (item.description !== undefined &&
        (typeof item.description !== "string" || item.description.length > 240))
    ) {
      throw new Error("AGENT_CONFIG_INVALID");
    }
    if (ids.has(item.id)) throw new Error("AGENT_IDENTITIES_MUST_BE_DISTINCT");
    ids.add(item.id);
    // The host checks all identities at startup. A detached worker only
    // needs its own credentials and must match the queued user and device.
    if (onlyId !== undefined && item.id !== onlyId) continue;
    const client = await loadSessionFile(privateFile(item.sessionFile));
    if (
      profiles.some(
        (profile) => profile.client.getSafeUserId() === client.getSafeUserId(),
      )
    ) {
      throw new Error("AGENT_IDENTITIES_MUST_BE_DISTINCT");
    }
    profiles.push({
      id: item.id,
      name: item.name.trim(),
      description: item.description ?? "",
      client,
      ...(item.hostConfigFile === undefined
        ? {}
        : { hostConfigFile: privateFile(item.hostConfigFile) }),
    });
  }
  return profiles;
}

/** Explicit local host operation: create/reuse an AS identity, preserving its device and session. */
export async function ensureManagedAgent(input: {
  id: string;
  name: string;
  description: string;
}) {
  if (
    !/^[a-z][a-z0-9-]{0,49}$/u.test(input.id) ||
    !input.name.trim() ||
    input.name.length > 80 ||
    input.description.length > 240
  )
    throw new Error("AGENT_CONFIG_INVALID");
  const local = resolve(root, ".local");
  await mkdir(local, { recursive: true, mode: 0o700 });
  const release = await lockfile.lock(local, {
    // Share the registry lock with local-stack even on a read-only host root.
    lockfilePath: resolve(local, "agents.json.lock"),
    retries: { retries: 15, minTimeout: 50, maxTimeout: 500 },
  });
  try {
    const profiles = await loadAgentProfiles();
    const existing = profiles.find((profile) => profile.id === input.id);
    let records: Array<{
      id: string;
      name: string;
      description: string;
      sessionFile: string;
      hostConfigFile?: string;
    }>;
    try {
      records = JSON.parse(
        await readFile(resolve(local, "agents.json"), "utf8"),
      );
    } catch (error) {
      if (!(
        error &&
        typeof error === "object" &&
        "code" in error &&
        error.code === "ENOENT"
      ))
        throw error;
      records = [
        {
          id: "assistant",
          name: "协作助手",
          description: "通用讨论与文字协作",
          sessionFile: ".local/matrix-peer-session.json",
          hostConfigFile: ".local/agent-host.env",
        },
      ];
    }
    // Store the same portable paths as local-stack. Validate the original
    // paths while still in this workspace. Never rebase a foreign session.
    const portable = (path: string) =>
      relative(root, privateFile(path)).split(sep).join("/");
    const save = () =>
      writeFileAtomic(
        resolve(local, "agents.json"),
        JSON.stringify(
          records.map((row) => ({
            ...row,
            sessionFile: portable(row.sessionFile),
            ...(row.hostConfigFile
              ? { hostConfigFile: portable(row.hostConfigFile) }
              : {}),
          })),
          null,
          2,
        ),
        { mode: 0o600 },
      );
    if (existing) {
      if (
        existing.name !== input.name ||
        existing.description !== input.description
      ) {
        await existing.client.setDisplayName(input.name);
        const record = records.find((row) => row.id === input.id);
        if (!record) throw new Error("AGENT_CONFIG_INVALID");
        record.name = input.name;
        record.description = input.description;
        await save();
      }
      return { ...existing, name: input.name, description: input.description };
    }
    if (profiles.length >= 50) throw new Error("AGENT_LIMIT_REACHED");
    let hostConfigFile = profiles.find(
      (profile) => profile.hostConfigFile,
    )?.hostConfigFile;
    // An explicit empty list has no peer to supply the host and homeserver.
    const reference = profiles[0]?.client ?? (await loadLocalClient());
    if (profiles.length === 0) {
      hostConfigFile = privateFile(".local/agent-host.env");
      const settings = await loadDotenv({
        cwd: root,
        fileName: hostConfigFile,
        env: {},
        interpolate: false,
      });
      if (settings.HOST_ALLOWED_SENDER !== reference.getSafeUserId())
        throw new Error("AGENT_HOST_NOT_CONFIGURED");
    }
    if (!hostConfigFile) throw new Error("AGENT_HOST_NOT_CONFIGURED");
    const sessionFile = resolve(local, `matrix-${input.id}-session.json`);
    let client: MatrixClient;
    try {
      client = await loadSessionFile(sessionFile);
    } catch (error) {
      // An existing invalid session is never overwritten or silently replaced.
      try {
        await stat(sessionFile);
        throw error;
      } catch (missing) {
        if (!(
          missing &&
          typeof missing === "object" &&
          "code" in missing &&
          missing.code === "ENOENT"
        ))
          throw missing;
      }
      const credentialFile = resolve(local, "application-service.json");
      const info = await stat(credentialFile);
      if (info.mode & 0o077)
        throw new Error("AGENT_SERVICE_CREDENTIAL_NOT_PRIVATE");
      const credential = JSON.parse(await readFile(credentialFile, "utf8"));
      if (
        typeof credential.baseUrl !== "string" ||
        typeof credential.accessToken !== "string"
      )
        throw new Error("AGENT_SERVICE_NOT_CONFIGURED");
      const service = createMatrixClient(credential);
      if (service.getHomeserverUrl() !== reference.getHomeserverUrl())
        throw new Error("AGENT_SERVICE_MISMATCH");
      const session = await provisionIdentity(service, {
        localpart: `_mtc_${input.id.replaceAll("-", "_")}`,
        deviceId: `MTC_${input.id.toUpperCase()}`,
      });
      await writeFileAtomic(sessionFile, JSON.stringify(session), {
        mode: 0o600,
      });
      client = await loadSessionFile(sessionFile);
    }
    if (
      client.getHomeserverUrl() !== reference.getHomeserverUrl() ||
      !client
        .getSafeUserId()
        .startsWith(`@_mtc_${input.id.replaceAll("-", "_")}:`)
    )
      throw new Error("AGENT_IDENTITY_MISMATCH");
    await client.setDisplayName(input.name);
    records.push({ ...input, sessionFile, hostConfigFile });
    await save();
    return { ...input, client, hostConfigFile };
  } finally {
    await release();
  }
}

export function publicAgent(agent: AgentProfile) {
  return {
    id: agent.id,
    userId: agent.client.getSafeUserId(),
    name: agent.name,
    description: agent.description,
    executable: Boolean(agent.hostConfigFile),
  };
}
