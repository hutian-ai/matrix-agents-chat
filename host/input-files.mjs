import { constants } from "node:fs";
import { open, lstat, readdir, readFile, rm } from "node:fs/promises";
import lockfile from "proper-lockfile";
import { resolve } from "node:path";
import { createHash } from "node:crypto";

// Agent-Net consumes binary file slices from local handles. ACP image blocks
// alone require a bounded inline base64 string. The rest stay original files.
const MiB = 1024 ** 2;
const invalid = () => Error("invalid_attachment");
async function readExactly(handle, offset, length, size) {
  if (
    !Number.isSafeInteger(offset) ||
    !Number.isSafeInteger(length) ||
    offset < 0 ||
    length < 1 ||
    offset + length > size
  )
    throw invalid();
  const bytes = Buffer.alloc(length);
  let read = 0;
  while (read < length) {
    const { bytesRead } = await handle.read(
      bytes,
      read,
      length - read,
      offset + read,
    );
    if (!bytesRead) throw invalid();
    read += bytesRead;
  }
  return bytes;
}

// Run only after acquiring the exclusive controller lock and before
// accepting requests. A live worker may still hold its own job lock.
export async function recoverInputFiles(jobs) {
  const entries = await readdir(jobs, { withFileTypes: true });
  for (const entry of entries) {
    if (!entry.isDirectory() || !/^[a-f0-9]{64}$/.test(entry.name)) continue;
    const folder = resolve(jobs, entry.name);
    const incoming = resolve(folder, "incoming-files");
    const inputs = resolve(folder, "input-files");
    const exists = async (file) =>
      lstat(file).catch((error) => {
        if (error.code !== "ENOENT") throw error;
      });
    let unlock;
    try {
      if (!(await exists(inputs)) && !(await exists(incoming))) continue;
      unlock = await lockfile.lock(folder);
      const job = JSON.parse(
        await readFile(resolve(folder, "job.json"), "utf8"),
      );
      if (job.scope !== entry.name || !job.runId) continue;
      await rm(incoming, { recursive: true, force: true });
      const ticket = resolve(folder, "waiting-admission.json");
      if (await exists(ticket)) {
        const waiting = JSON.parse(await readFile(ticket, "utf8"));
        if (waiting.runId !== job.runId) continue;
        // Keep genuine queued and paused runs through any number of restarts.
        // Only a durable cancellation or a closed queue entry can retire them.
        const queue = resolve(jobs, "../host-worker/queue");
        let closed = false;
        for (const name of await readdir(queue)) {
          if (!/^[a-f0-9-]{36}\.json$/.test(name)) continue;
          const item = JSON.parse(await readFile(resolve(queue, name), "utf8"));
          if (
            item.admission?.scope !== job.scope ||
            item.admission.runId !== job.runId
          )
            continue;
          closed = ["cancelled", "dispatched"].includes(item.state);
          break;
        }
        if (!closed) continue;
        await rm(ticket);
      }
      await rm(inputs, { recursive: true, force: true });
    } catch {
      // A locked or unreadable job must not block other conversations.
    } finally {
      await unlock?.().catch(() => {});
    }
  }
}

export async function prepareInputs(
  directory,
  materials,
  canSeeImages,
  prepare,
) {
  if (!Array.isArray(materials) || materials.length > 20) throw invalid();
  const base = resolve(directory, "input-files");
  const files = [],
    images = [],
    attachments = [],
    handles = [];
  let inlineBytes = 0;
  try {
    if (materials.length && !(await lstat(base)).isDirectory()) throw invalid();
    for (const [slot, file] of materials.entries()) {
      const { path, mediaType, size, sha256 } = file ?? {};
      if (
        typeof path !== "string" ||
        !path ||
        typeof mediaType !== "string" ||
        typeof sha256 !== "string" ||
        !/^[0-9a-f]{64}$/.test(sha256) ||
        !Number.isSafeInteger(size) ||
        size < 1 ||
        size > 100 * MiB
      )
        throw invalid();
      // The directory is private. Ignore filenames and any local path
      // supplied in message metadata. Slot numbers are assigned by the host.
      const handle = await open(
        resolve(base, String(slot)),
        constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
      );
      handles.push(handle);
      const stat = await handle.stat();
      if (!stat.isFile() || stat.nlink !== 1 || stat.size !== size)
        throw invalid();
      if (
        /^image\/[a-zA-Z0-9.+-]+$/.test(mediaType) &&
        size <= 8 * MiB &&
        inlineBytes + size <= 16 * MiB
      ) {
        if (!canSeeImages) throw Error("image_input_unsupported");
        const bytes = await readExactly(handle, 0, size, size);
        if (createHash("sha256").update(bytes).digest("hex") !== sha256)
          throw invalid();
        inlineBytes += size;
        attachments.push({ mediaType, data: bytes.toString("base64") });
        images.push({ name: path, mediaType, size, sha256 });
      } else {
        files.push({
          path,
          size,
          sha256,
          read(offset, length) {
            if (length > MiB) throw invalid();
            return readExactly(handle, offset, length, size);
          },
        });
      }
    }
    const prepared = await prepare(files);
    return {
      prepared,
      attachments,
      images,
      paths: files.map(({ path }) => path),
    };
  } finally {
    await Promise.allSettled(handles.map((handle) => handle.close()));
  }
}
