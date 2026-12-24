import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdir, open, rename, rm, stat } from "node:fs/promises";
import { resolve } from "node:path";

const chunkBytes = 2 * 1024 * 1024;
const maxOutputBytes = 512 * 1024 * 1024;
const isDigest = (value) =>
  typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
const metadata = ({ reference, name, sha256, size }) => ({
  reference,
  name,
  sha256,
  size,
});

export function outputIssue(error) {
  const reason = error?.message;
  if (reason === "file_limits_exceeded") return "limits";
  if (reason === "device_offline" || reason === "device_disconnected")
    return "offline";
  if (reason === "preparation_not_found") return "expired";
  if (reason === "output_changed" || reason === "output_not_found")
    return "changed";
  return "unconfirmed";
}

async function hashFile(path) {
  const hash = createHash("sha256");
  for await (const bytes of createReadStream(path)) hash.update(bytes);
  return hash.digest("hex");
}

// A partial download is private to this run and digest. Never open a device path locally.
async function receiveFile(folder, entry, fetch, report) {
  const { reference, sha256, size } = entry;
  const path = resolve(folder, sha256);
  const pending = path + ".part";
  if (
    (await stat(path).catch(() => null))?.size === size &&
    (await hashFile(path)) === sha256
  )
    return;
  const file = await open(pending, "a+", 0o600);
  try {
    let { size: offset } = await file.stat();
    if (offset > size) {
      await file.truncate(0);
      offset = 0;
    }
    await report(offset);
    while (offset < size) {
      const part = await fetch({ mode: "chunk", reference, offset });
      if (
        part.reference !== reference ||
        part.offset !== offset ||
        part.size !== size ||
        typeof part.contentBase64 !== "string" ||
        part.contentBase64.length > 4 * Math.ceil(chunkBytes / 3)
      )
        throw new Error("output_changed");
      const bytes = Buffer.from(part.contentBase64, "base64");
      if (
        !bytes.length ||
        bytes.length > size - offset ||
        bytes.length > chunkBytes ||
        bytes.toString("base64") !== part.contentBase64
      )
        throw new Error("output_changed");
      await file.writeFile(bytes);
      offset += bytes.length;
      await report(offset);
    }
    await file.sync();
  } finally {
    await file.close();
  }
  if ((await hashFile(pending)) !== sha256) {
    await rm(pending, { force: true });
    throw new Error("output_changed");
  }
  await rename(pending, path);
}

export async function collectOutputs(
  peer,
  runId,
  directory,
  include = () => true,
  onProgress,
) {
  // A legacy "manifest" can be a single Base64 response for the entire
  // directory. Allow for a slow connection without repeating the request.
  const fetch = (request) =>
    peer.request(
      "collect",
      { runId, ...request },
      request.mode === "manifest" ? 210000 : 90000,
    );
  const result = await fetch({ mode: "manifest" });
  // Existing peers ignore mode and return their original, size-bounded payload.
  if (Array.isArray(result)) {
    const outputs = result.filter(include);
    for (const file of outputs) {
      if (
        typeof file.contentBase64 !== "string" ||
        createHash("sha256")
          .update(file.contentBase64, "base64")
          .digest("hex") !== file.sha256
      )
        throw new Error("output_changed");
    }
    return { outputs };
  }
  if (!Array.isArray(result?.files) || result.files.length > 64)
    throw new Error("invalid_output_manifest");
  const folder = resolve(directory, "output-data");
  await mkdir(folder, { mode: 0o700, recursive: true });
  const outputs = [];
  const selected = [];
  let issue;
  let total = 0;
  const seen = new Set();
  for (const entry of result.files) {
    if (
      !entry ||
      !isDigest(entry.sha256) ||
      !Number.isSafeInteger(entry.size) ||
      entry.size < 0 ||
      typeof entry.name !== "string" ||
      !entry.name ||
      typeof entry.reference !== "string" ||
      !entry.reference ||
      seen.has(entry.reference)
    )
      throw new Error("invalid_output_manifest");
    seen.add(entry.reference);
    if (!include(entry)) continue;
    total += entry.size;
    if (total > maxOutputBytes) {
      total -= entry.size;
      issue = "limits";
      break;
    }
    selected.push(entry);
  }
  let verified = 0;
  for (const entry of selected) {
    let lastUpdate = 0;
    try {
      await receiveFile(folder, entry, fetch, async (offset) => {
        if (!onProgress || Date.now() - lastUpdate < 250) return;
        lastUpdate = Date.now();
        await onProgress({
          stage: offset === entry.size ? "verifying" : "receiving",
          name: entry.name,
          completed: outputs.length,
          count: selected.length,
          received: verified + offset,
          total,
        });
      });
      outputs.push(metadata(entry));
      verified += entry.size;
    } catch (error) {
      const reason = outputIssue(error);
      if (reason !== "changed") {
        issue = reason;
        break;
      }
      issue ??= reason;
    }
  }
  return { outputs, issue };
}

// Legacy consumers request a complete small file; the browser can read larger files in parts.
export async function readStoredOutput(directory, entry, offset) {
  if (typeof entry.contentBase64 === "string") {
    if (entry.contentBase64.length > 24 * 1024 * 1024)
      throw new Error("file_limits_exceeded");
    return entry;
  }
  if (
    !isDigest(entry.sha256) ||
    !Number.isSafeInteger(entry.size) ||
    entry.size < 0
  )
    throw new Error("invalid_output_manifest");
  if (offset === undefined && entry.size > 16 * 1024 * 1024)
    throw new Error("file_limits_exceeded");
  const start = offset ?? 0;
  if (!Number.isSafeInteger(start) || start < 0 || start > entry.size)
    throw new Error("invalid_output_offset");
  const file = await open(resolve(directory, "output-data", entry.sha256), "r");
  try {
    if ((await file.stat()).size !== entry.size)
      throw new Error("output_changed");
    const n = Math.min(
      entry.size - start,
      offset === undefined ? entry.size : chunkBytes,
    );
    const bytes = Buffer.alloc(n);
    let read = 0;
    while (read < n) {
      const { bytesRead } = await file.read(
        bytes,
        read,
        n - read,
        start + read,
      );
      if (!bytesRead) throw new Error("output_changed");
      read += bytesRead;
    }
    return {
      ...metadata(entry),
      offset: start,
      contentBase64: bytes.toString("base64"),
    };
  } finally {
    await file.close();
  }
}
