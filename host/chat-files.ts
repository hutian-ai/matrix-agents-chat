import { randomUUID, createHash } from "node:crypto";
import { constants } from "node:fs";
import {
  mkdir,
  open,
  readFile,
  writeFile,
  readdir,
  lstat,
  rm,
} from "node:fs/promises";
import { resolve } from "node:path";
import type { MatrixClient } from "matrix-js-sdk";
import { localRoot } from "../src/local-root.mjs";
import {
  chatFileBytes,
  publishMedia,
  stageChatFile,
  type ChatFile,
} from "./chat-media.js";
export { stageChatFile, type ChatFile };

const directory = resolve(localRoot, ".local/chat-uploads");
const scratch = resolve(directory, "parts");
const chunkBytes = 2 * 1024 * 1024;
const ttl = 15 * 60_000;
const maxActive = 20;
const noFollow = constants.O_NOFOLLOW ?? 0;
const idPattern = /^[\da-f-]{36}$/i;
let prepared: Promise<void> | undefined;
async function prepare() {
  for (const path of [directory, scratch]) {
    await mkdir(path, { recursive: true, mode: 0o700 });
    if (!(await lstat(path)).isDirectory()) throw Error("invalid_upload_store");
  }
  // A restarted process has no live handles to stale, private staging files.
  for (const name of await readdir(scratch)) {
    if (!idPattern.test(name)) continue;
    const path = resolve(scratch, name);
    const info = await lstat(path).catch(() => null);
    if (!info?.isFile() || info.nlink !== 1) continue;
    const remaining = info.mtimeMs + ttl - Date.now();
    if (remaining <= 0) await rm(path, { force: true });
    else
      setTimeout(
        () => {
          void rm(path, { force: true }).catch(() => {});
        },
        Math.min(remaining, ttl),
      ).unref();
  }
}
export function prepareChatFiles() {
  return (prepared ??= prepare().catch((error) => {
    prepared = undefined;
    throw error;
  }));
}

interface Upload {
  roomId: string;
  threadRootId?: string;
  name: string;
  mime: string;
  size: number;
  offset: number;
  id?: string;
  contentBase64: string;
}
interface Pending {
  scope: string;
  offset: number;
  hash: ReturnType<typeof createHash>;
  timer?: NodeJS.Timeout;
  busy: boolean;
}
const uploads = new Map<string, Pending>();
function discard(id: string) {
  const pending = uploads.get(id);
  if (!pending) return;
  clearTimeout(pending.timer);
  uploads.delete(id);
  return rm(resolve(scratch, id), { force: true });
}
export async function uploadChatFile(
  client: MatrixClient,
  value: Upload,
  signal?: AbortSignal,
) {
  const { id, roomId, threadRootId, name, mime, offset, size, contentBase64 } =
    value;
  if (
    !name ||
    name.length > 180 ||
    /[/\\\r\n\0]/.test(name) ||
    !mime ||
    mime.length > 120 ||
    /[\r\n\0]/.test(mime) ||
    !Number.isSafeInteger(size) ||
    size <= 0 ||
    size > chatFileBytes ||
    !Number.isSafeInteger(offset) ||
    offset < 0 ||
    (id === undefined ? offset !== 0 : !idPattern.test(id) || !offset) ||
    contentBase64.length > 4 * Math.ceil(chunkBytes / 3)
  )
    throw Error("invalid_upload");
  const bytes = Buffer.from(contentBase64, "base64");
  if (
    !bytes.length ||
    bytes.length > chunkBytes ||
    offset + bytes.length > size ||
    bytes.toString("base64") !== contentBase64
  )
    throw Error("invalid_upload");
  await prepareChatFiles();
  const user = client.getSafeUserId();
  const homeserver = client.getHomeserverUrl();
  const scope = JSON.stringify([
    homeserver,
    user,
    roomId,
    threadRootId,
    name,
    mime,
    size,
  ]);
  const key = id ?? randomUUID();
  const entry =
    uploads.get(key) ??
    (id === undefined && uploads.size < maxActive * 2
      ? { scope, offset: 0, hash: createHash("sha256"), busy: false }
      : undefined);
  if (!entry || entry.scope !== scope || entry.busy || entry.offset !== offset)
    throw Error("upload_scope_mismatch");
  clearTimeout(entry.timer);
  entry.busy = true;
  uploads.set(key, entry);
  const path = resolve(scratch, key);
  try {
    signal?.throwIfAborted();
    const f = await open(path, id ? constants.O_RDWR | noFollow : "wx", 0o600);
    try {
      const info = await f.stat();
      if (!info.isFile() || info.nlink !== 1 || info.size !== offset)
        throw Error("invalid_upload");
      const { bytesWritten } = await f.write(bytes, 0, bytes.length, offset);
      if (bytesWritten !== bytes.length) throw Error("incomplete_write");
    } finally {
      await f.close();
    }
    entry.hash.update(bytes);
    entry.offset += bytes.length;
    const result = {
      id: key,
      nextOffset: entry.offset,
      complete: entry.offset === size,
    };
    if (!result.complete) {
      entry.busy = false;
      entry.timer = setTimeout(() => {
        void discard(key)?.catch(() => {});
      }, ttl).unref();
      return result;
    }
    const location = await publishMedia(client, path, name, mime, size, signal);
    const file: ChatFile = {
      id: key,
      name,
      mime,
      size,
      sha256: entry.hash.digest("hex"),
      ...location,
    };
    await writeFile(
      resolve(directory, key + ".json"),
      JSON.stringify({
        ...file,
        uploadedBy: user,
        homeserver,
        room: roomId,
        thread: threadRootId,
      }),
      { mode: 0o600, flag: "wx" },
    );
    return result;
  } finally {
    if (entry.busy) await discard(key);
  }
}
// Resolving a draft must never give a member in a different room or thread
// access to the media. A published Matrix event carries only the ChatFile.
export async function uploadedChatFiles(
  client: MatrixClient,
  ids: string[],
  roomId: string,
  threadRootId?: string,
): Promise<ChatFile[]> {
  if (ids.length > 20 || new Set(ids).size !== ids.length)
    throw new Error("invalid_upload");
  return Promise.all(
    ids.map(async (id) => {
      if (!idPattern.test(id)) throw new Error("invalid_upload");
      const file = JSON.parse(
        await readFile(resolve(directory, `${id}.json`), "utf8"),
      );
      const { uploadedBy, homeserver, room, thread, ...result } = file;
      if (
        homeserver !== client.getHomeserverUrl() ||
        uploadedBy !== client.getSafeUserId() ||
        room !== roomId ||
        thread !== threadRootId ||
        result.id !== id ||
        !Number.isSafeInteger(result.size) ||
        result.size <= 0 ||
        result.size > chatFileBytes
      )
        throw new Error("upload_scope_mismatch");
      return result as ChatFile;
    }),
  );
}

// Authorization is rechecked by the endpoint before every slice. A cache
// hit is private to this identity and exact event, never shared with agents.
interface Cached {
  path: string;
  ready: Promise<void>;
  users: number;
  invalid?: boolean;
  timer?: NodeJS.Timeout;
}
const cache = new Map<string, Cached>();
function evict(key: string, entry: Cached) {
  clearTimeout(entry.timer);
  cache.delete(key);
  void rm(entry.path, { force: true }).catch(() => {});
}
export async function readChatFile(
  client: MatrixClient,
  file: ChatFile,
  roomId: string,
  eventId: string,
  offset: number,
) {
  if (!Number.isSafeInteger(offset) || offset < 0 || offset >= file.size)
    throw Error("invalid_offset");
  await prepareChatFiles();
  const key = JSON.stringify([
    client.getHomeserverUrl(),
    client.getSafeUserId(),
    roomId,
    eventId,
    file.id,
    file.size,
    file.sha256,
    file.uri,
    file.manifestSha256,
  ]);
  let entry = cache.get(key);
  if (!entry) {
    if (cache.size >= maxActive) {
      const stale = [...cache].find(([, item]) => !item.users);
      if (!stale) throw Error("media_busy");
      evict(...stale);
    }
    const path = resolve(scratch, randomUUID());
    entry = { path, ready: stageChatFile(client, file, path), users: 0 };
    cache.set(key, entry);
  }
  entry.users++;
  clearTimeout(entry.timer);
  try {
    await entry.ready;
    const input = await open(entry.path, constants.O_RDONLY | noFollow);
    try {
      const bytes = Buffer.alloc(Math.min(chunkBytes, file.size - offset));
      let read = 0;
      while (read < bytes.length) {
        const result = await input.read(
          bytes,
          read,
          bytes.length - read,
          offset + read,
        );
        if (!result.bytesRead) throw Error("media_changed");
        read += result.bytesRead;
      }
      return {
        id: file.id,
        name: file.name,
        mime: file.mime,
        size: file.size,
        sha256: file.sha256,
        offset,
        contentBase64: bytes.toString("base64"),
      };
    } finally {
      await input.close();
    }
  } catch (error) {
    entry.invalid = true;
    throw error;
  } finally {
    if (--entry.users === 0) {
      if (entry.invalid) evict(key, entry);
      else {
        const current = entry;
        entry.timer = setTimeout(() => evict(key, current), ttl).unref();
      }
    }
  }
}
