import { createHash } from "node:crypto";
import { openAsBlob } from "node:fs";
import { open, rm } from "node:fs/promises";
import type { MatrixClient } from "matrix-js-sdk";

export const chatFileBytes = 100 * 1024 * 1024;
const manifestBytes = 256 * 1024;
const maxParts = 1024;
export interface ChatFile {
  id: string;
  name: string;
  mime: string;
  size: number;
  sha256: string;
  uri: string;
  // Only split files point to a Matrix media manifest instead of raw bytes.
  manifestSha256?: string;
}
type Part = { uri: string; size: number };

function mediaPath(uri: string) {
  const match =
    typeof uri === "string" &&
    uri.length <= 1024 &&
    /^mxc:\/\/([^/?#\s]+)\/([a-zA-Z0-9_-]+)$/.exec(uri);
  if (!match || match[1] === "." || match[1] === "..")
    throw Error("invalid_media_reference");
  return encodeURIComponent(match[1]!) + "/" + encodeURIComponent(match[2]!);
}
const sha256 = (data: Buffer) =>
  createHash("sha256").update(data).digest("hex");

// Keep ordinary uploads as one MXC. For a smaller homeserver, put the
// variable-length list of parts in media too, never in the room event.
export async function publishMedia(
  client: MatrixClient,
  path: string,
  name: string,
  mime: string,
  size: number,
  signal?: AbortSignal,
): Promise<Pick<ChatFile, "uri" | "manifestSha256">> {
  let advertised: number | undefined;
  try {
    advertised = (await client.getMediaConfig(true))["m.upload.size"];
  } catch {
    // Older servers may not have authenticated media configuration.
  }
  let limit =
    advertised && Number.isSafeInteger(advertised) && advertised > 0
      ? advertised
      : size;
  const data = await openAsBlob(path);
  if (data.size !== size) throw Error("invalid_upload");
  const parts: Part[] = [];
  const put = async (blob: Blob, original: boolean) => {
    const abortController = new AbortController();
    const abort = () => abortController.abort();
    signal?.throwIfAborted();
    signal?.addEventListener("abort", abort, { once: true });
    try {
      const { content_uri } = await client.uploadContent(blob, {
        abortController,
        includeFilename: original,
        name,
        type: original ? mime : "application/octet-stream",
      });
      mediaPath(content_uri);
      return content_uri;
    } finally {
      signal?.removeEventListener("abort", abort);
    }
  };
  let offset = 0;
  while (offset < size) {
    if (parts.length + Math.ceil((size - offset) / limit) > maxParts)
      throw Error("attachment_limit");
    const length = Math.min(size - offset, limit);
    try {
      const uri = await put(
        data.slice(offset, offset + length),
        length === size,
      );
      if (length === size) return { uri };
      parts.push({ uri, size: length });
      offset += length;
    } catch (error) {
      // Proxies may impose a smaller limit than the advertised value.
      const e = error as { httpStatus?: number; errcode?: string };
      if (length < 2 || (e?.httpStatus !== 413 && e?.errcode !== "M_TOO_LARGE"))
        throw error;
      limit = Math.floor(length / 2);
    }
  }
  const manifest = Buffer.from(JSON.stringify({ version: 1, parts }));
  if (manifest.length > manifestBytes || manifest.length > limit)
    throw Error("attachment_limit");
  return {
    uri: await put(new Blob([manifest]), false),
    manifestSha256: sha256(manifest),
  };
}

async function* mediaBytes(
  client: MatrixClient,
  uri: string,
  limit: number,
  signal: AbortSignal,
) {
  signal.throwIfAborted();
  const response = await fetch(
    client.getHomeserverUrl() +
      "/_matrix/client/v1/media/download/" +
      mediaPath(uri),
    {
      headers: { Authorization: `Bearer ${client.getAccessToken()}` },
      redirect: "error",
      signal,
    },
  );
  const reader = response.body?.getReader();
  if (!reader) throw Error("media_unavailable");
  try {
    if (!response.ok || Number(response.headers.get("content-length")) > limit)
      throw Error("media_unavailable");
    let total = 0;
    for (;;) {
      const { value, done } = await reader.read();
      signal.throwIfAborted();
      if (done) break;
      total += value.length;
      if (total > limit) throw Error("media_changed");
      yield value;
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
}

async function mediaParts(
  client: MatrixClient,
  file: ChatFile,
  signal: AbortSignal,
): Promise<Part[]> {
  if (file.manifestSha256 === undefined)
    return [{ uri: file.uri, size: file.size }];
  if (!/^[0-9a-f]{64}$/.test(file.manifestSha256))
    throw Error("invalid_media_reference");
  const chunks: Uint8Array[] = [];
  for await (const part of mediaBytes(client, file.uri, manifestBytes, signal))
    chunks.push(part);
  const buffer = Buffer.concat(chunks);
  if (sha256(buffer) !== file.manifestSha256) throw Error("media_changed");
  const parsed = JSON.parse(buffer.toString("utf8"));
  if (
    parsed?.version !== 1 ||
    !Array.isArray(parsed.parts) ||
    !parsed.parts.length ||
    parsed.parts.length > maxParts
  )
    throw Error("invalid_media_reference");
  let total = 0;
  for (const part of parsed.parts) {
    if (
      !Number.isSafeInteger(part?.size) ||
      part.size <= 0 ||
      (total += part.size) > file.size
    )
      throw Error("invalid_media_reference");
    mediaPath(part.uri);
  }
  if (total !== file.size) throw Error("media_changed");
  return parsed.parts;
}

// Caller selects the authorized original event. Always fetch under the
// requesting Matrix identity, including when an agent stages its own copy.
export async function stageChatFile(
  client: MatrixClient,
  file: ChatFile,
  target: string,
  signal?: AbortSignal,
): Promise<void> {
  if (
    !Number.isSafeInteger(file.size) ||
    file.size <= 0 ||
    file.size > chatFileBytes ||
    !/^[0-9a-f]{64}$/.test(file.sha256)
  )
    throw Error("invalid_media_reference");
  const until = AbortSignal.any([
    AbortSignal.timeout(240000),
    ...(signal ? [signal] : []),
  ]);
  until.throwIfAborted();
  const output = await open(target, "wx", 0o600);
  try {
    const hash = createHash("sha256");
    const parts = await mediaParts(client, file, until);
    for (const part of parts) {
      let received = 0;
      for await (const chunk of mediaBytes(
        client,
        part.uri,
        part.size,
        until,
      )) {
        hash.update(chunk);
        await output.writeFile(chunk);
        received += chunk.length;
      }
      if (received !== part.size) throw Error("media_changed");
    }
    until.throwIfAborted();
    if (hash.digest("hex") !== file.sha256) throw Error("media_changed");
    await output.close();
  } catch (error) {
    await output.close().catch(() => {});
    await rm(target, { force: true });
    throw error;
  }
}
