import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { mkdir, open, lstat } from "node:fs/promises";
import { resolve } from "node:path";
import writeFileAtomic from "write-file-atomic";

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
  if (
    ["output_changed", "output_not_found", "FILE_PEER_INTEGRITY"].includes(
      reason,
    )
  )
    return "changed";
  return "unconfirmed";
}

async function openOutput(path, sync = false) {
  const before = await lstat(path);
  if (!before.isFile() || before.nlink !== 1) throw Error("output_changed");
  const file = await open(
    path,
    (sync && process.platform === "win32"
      ? constants.O_RDWR
      : constants.O_RDONLY) |
      constants.O_NOFOLLOW |
      constants.O_NONBLOCK,
  );
  try {
    const info = await file.stat();
    if (
      !info.isFile() ||
      info.nlink !== 1 ||
      info.dev !== before.dev ||
      info.ino !== before.ino
    )
      throw Error("output_changed");
    return file;
  } catch (error) {
    await file.close();
    throw error;
  }
}
async function hashFile(path) {
  const file = await openOutput(path);
  const hash = createHash("sha256");
  try {
    for await (const bytes of file.createReadStream({ autoClose: false }))
      hash.update(bytes);
    return hash.digest("hex");
  } finally {
    await file.close();
  }
}

// A partial download is private to this run and digest. Never open a device path locally.
async function receiveFile(folder, entry, peer, runId, report) {
  const path = resolve(folder, entry.sha256);
  if (
    (await lstat(path).catch(() => null))?.size === entry.size &&
    (await hashFile(path)) === entry.sha256
  )
    return;
  await peer.receiveOutput(runId, entry, path, report);
}
// Flush file data and both directory updates before telling the device
// its own copy can be discarded. Windows flushes files via a writable handle.
async function flushCollection(folder, directory, outputs) {
  for (const entry of outputs) {
    const file = await openOutput(resolve(folder, entry.sha256), true);
    try {
      if ((await file.stat()).size !== entry.size)
        throw Error("output_changed");
      await file.sync();
    } finally {
      await file.close();
    }
  }
  if (process.platform !== "win32") {
    for (const path of [folder, directory]) {
      const dir = await open(
        path,
        constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW,
      );
      try {
        await dir.sync();
      } finally {
        await dir.close();
      }
    }
  }
}
function outputRoot(directory) {
  if (typeof directory !== "string" || !directory)
    throw Error("receipt_identity_conflict");
  return directory.replaceAll("\\", "/").replace(/\/$/, "") + "/";
}

// Only resolve a link under this attempt's output folder. The peer needs the
// native address but Matrix messages and download URLs do not.
function deliveryLinks(root, text, select) {
  return text.replace(
    /\]\((<[^>\r\n]+>|(?:[^()\r\n]|\([^()\r\n]*\))+)\)/g,
    (link, target) => {
      let path;
      try {
        path = decodeURIComponent(target.replace(/^<(.+)>$/, "$1"))
          .replaceAll("\\", "/")
          .replace(/^file:\/\/(?=\/)/i, "")
          .replace(/^\/(?=[a-z]:\/)/i, "");
      } catch {
        return link;
      }
      const name = path.startsWith(root)
        ? path.slice(root.length)
        : path.match(/^(?:\.\/)?output\/(.+)$/)?.[1];
      if (
        !name ||
        /[\0\r\n]/.test(name) ||
        name.split("/").some((part) => !part || part === "." || part === "..")
      )
        return link;
      const relative = "output/" + name;
      if (select) {
        select.set(root + name, relative);
        return link;
      }
      // Angle brackets preserve spaces and parentheses in Markdown.
      return "](<" + relative.replace(/[%<>?#]/g, encodeURIComponent) + ">)";
    },
  );
}

export function publicOutputLinks(directory, text) {
  const root = outputRoot(directory);
  // Also shorten a literal path in labels and inline code, without editing
  // a non-local URL or a different directory that contains this path.
  const shorten = (match, offset, raw) =>
    offset && /[A-Za-z0-9_@.\\/%-]/.test(raw[offset - 1]) ? match : "output/";
  return deliveryLinks(root, text)
    .replaceAll(root, shorten)
    .replaceAll(root.replaceAll("/", "\\"), shorten);
}

export function outputReferences(outputDirectory, messages, deliveryFile) {
  // Only the final answer and a file explicitly declared on the original
  // delivery receipt can select output files.
  const finalText = (Array.isArray(messages) ? messages : [])
    .filter(
      (message) =>
        message?.phase === "final_answer" && typeof message.text === "string",
    )
    .map((message) => message.text)
    .join("\n");
  const root = outputRoot(outputDirectory);
  const references = new Map();
  if (deliveryFile !== undefined) {
    if (
      typeof deliveryFile !== "string" ||
      !/^[a-zA-Z0-9_-]{1,140}\.md$/.test(deliveryFile)
    )
      throw Error("receipt_identity_conflict");
    references.set(root + deliveryFile, "output/" + deliveryFile);
  }
  deliveryLinks(root, finalText, references);
  // Models can cite a delivered file as `…/output/name`. Only match an
  // explicit top-level filename against the device manifest for this run.
  const namedOutputs = new Set(
    Array.from(
      finalText.matchAll(/`(?:…\/|\.\.\.\/)?output\/([^`/\\\r\n]+)`/g),
      (match) => match[1],
    ),
  );

  for (const name of namedOutputs)
    if (name !== "." && name !== "..")
      references.set(root + name, "output/" + name);
  return references;
}
export async function collectOutputs(
  peer,
  runId,
  directory,
  references,
  onProgress,
) {
  if (!references.size) return { outputs: [] };
  if (references.size > 64) throw Error("file_limits_exceeded");
  const result = await peer.request(
    "outputs.list",
    { runId, references: Array.from(references.keys()) },
    210000,
  );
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
      !entry.reference
    )
      throw new Error("invalid_output_manifest");
    const ref = entry.reference.replaceAll("\\", "/");
    if (!references.has(ref)) continue;
    if (seen.has(ref)) throw new Error("invalid_output_manifest");
    seen.add(ref);
    if (entry.size === 0) {
      issue ??= "empty";
      continue;
    }
    total += entry.size;
    if (total > maxOutputBytes) {
      total -= entry.size;
      issue = "limits";
      break;
    }
    selected.push({ entry, reference: references.get(ref) });
  }
  // A missing or changed delivery is more important than a skipped empty file.
  if (seen.size !== references.size && issue !== "limits") issue = "changed";
  let verified = 0;
  for (const { entry, reference } of selected) {
    let lastUpdate = 0;
    try {
      await receiveFile(folder, entry, peer, runId, async (offset) => {
        if (
          !onProgress ||
          (offset !== entry.size && Date.now() - lastUpdate < 250)
        )
          return;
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
      outputs.push({ ...metadata(entry), reference });
      verified += entry.size;
    } catch (error) {
      const reason = outputIssue(error);
      if (reason !== "changed") {
        issue = reason;
        break;
      }
      if (issue !== "limits") issue = reason;
    }
  }
  if (outputs.length !== references.size) issue ??= "changed";
  if (!issue && outputs.length) {
    // Persist the complete, verified manifest before acknowledging its device
    // copy. On an interrupted retrieval the caller merges earlier results.
    await writeFileAtomic(
      resolve(directory, "outputs.json"),
      JSON.stringify(outputs),
      { mode: 0o600 },
    );
    if (
      typeof result.ack === "string" &&
      outputs.length === result.files.length
    ) {
      // A failed sync or lost acknowledgement only retains an extra device copy.
      await flushCollection(folder, directory, outputs)
        .then(() =>
          peer.request("outputs.confirm", { runId, ack: result.ack }, 3000),
        )
        .catch(() => {});
    }
  }
  return { outputs, issue };
}

// Browser ranges are local reads of already verified files.
export async function readStoredOutput(directory, entry, offset) {
  if (
    !isDigest(entry.sha256) ||
    !Number.isSafeInteger(entry.size) ||
    entry.size < 0
  )
    throw new Error("invalid_output_manifest");
  const start = offset;
  if (!Number.isSafeInteger(start) || start < 0 || start > entry.size)
    throw new Error("invalid_output_offset");
  const file = await openOutput(
    resolve(directory, "output-data", entry.sha256),
  );
  try {
    if ((await file.stat()).size !== entry.size)
      throw new Error("output_changed");
    const n = Math.min(entry.size - start, chunkBytes);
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
