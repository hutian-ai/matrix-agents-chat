import { execFile } from "node:child_process";
import type { IEvent } from "matrix-js-sdk";

type Message = Pick<IEvent, "event_id" | "sender" | "content">;

// The local Matrix host already has the authorized image. Use the system
// recognizer when available. Only fixed code goes on the command line; the
// image goes over stdin and recognized strings never enter the chat plan.
const recognize = `
ObjC.import("Vision");
const data = $.NSFileHandle.fileHandleWithStandardInput.readDataToEndOfFile;
const handler = $.VNImageRequestHandler.alloc.initWithDataOptions(data, $({}));
const request = $.VNRecognizeTextRequest.alloc.init;
request.recognitionLanguages = ["zh-Hans", "en-US"];
request.usesLanguageCorrection = false;
const lines = [];
if (handler.performRequestsError($.NSArray.arrayWithObject(request), Ref())) {
  const results = request.results;
  for (let i = 0; i < Math.min(results.count, 64); i++) {
    const candidate = results.objectAtIndex(i).topCandidates(1).firstObject;
    if (candidate.confidence >= 0.7) lines.push(ObjC.unwrap(candidate.string));
  }
}
JSON.stringify(lines);
`;

function labelsFromImage(image: Buffer): Promise<string[]> {
  if (process.platform !== "darwin") return Promise.resolve([]);
  return new Promise<string[]>((resolve) => {
    const child = execFile(
      "/usr/bin/osascript",
      ["-l", "JavaScript", "-e", recognize],
      { timeout: 2000, maxBuffer: 32768, env: { PATH: "/usr/bin:/bin" } },
      (error, output) => {
        if (error) return resolve([]);
        try {
          const lines: unknown = JSON.parse(output);
          resolve(
            Array.isArray(lines)
              ? lines.filter((s) => typeof s === "string")
              : [],
          );
        } catch {
          resolve([]);
        }
      },
    );
    child.stdin?.on("error", () => resolve([]));
    child.stdin?.end(image);
  }).catch(() => []);
}

function normalize(text: string) {
  return text
    .normalize("NFKC")
    .toLowerCase()
    .replace(/[\s._‐‑–—-]+/gu, "");
}

function replyTo(message: Message) {
  return message.content["m.relates_to"]?.["m.in_reply_to"]?.event_id;
}

// Only a complete Matrix question/reply pair can identify a past result.
// An abbreviated instruction may inherit the subject of the immediately
// preceding exchange when both replies name it. No ambient timeline tail.
export async function attachmentHistory(
  image: Buffer,
  events: readonly Message[],
  user: string,
  member: string,
  deferred: ReadonlySet<string>,
): Promise<string[]> {
  if (events.length < 2) return [];
  // A single ordinary interface label is not a reliable topic. Require a
  // repeated name or a mixed letter/number identifier before reading back.
  const lines = (await labelsFromImage(image)).map(normalize);
  const labels = new Set(
    lines.filter(
      (s, i) =>
        /^[\p{L}\p{N}]{4,64}$/u.test(s) &&
        (s.length >= 6 || /\p{Script=Han}/u.test(s)) &&
        /\p{L}/u.test(s) &&
        (lines.indexOf(s) !== i || /\p{N}/u.test(s)),
    ),
  );
  if (!labels.size) return [];
  const bodies = events.map((event) =>
    deferred.has(event.event_id)
      ? ""
      : normalize(event.content.body.slice(0, 4000)),
  );
  function pair(i: number) {
    const ask = events[i - 1],
      answer = events[i];
    return (
      ask?.sender === user &&
      answer?.sender === member &&
      replyTo(answer) === ask.event_id &&
      bodies[i - 1] &&
      bodies[i]
    );
  }
  const candidates = new Map<number, number>();
  for (const label of labels) {
    const i = bodies.findLastIndex((text) => text.includes(label));
    if (i < 1 || !pair(i)) continue;
    const ask = events[i - 1]!;
    if (bodies[i - 1]!.includes(label)) {
      candidates.set(i, candidates.get(i) ?? i - 1);
    } else if (
      i >= 3 &&
      pair(i - 2) &&
      bodies[i - 2]!.includes(label) &&
      bodies[i - 3]!.includes(label) &&
      (replyTo(ask) === events[i - 2]!.event_id ||
        (!replyTo(ask) && ask.content.body.trim().length <= 80))
    ) {
      candidates.set(i, i - 3);
    }
  }
  if (candidates.size !== 1) return [];
  const [end, start] = [...candidates][0]!;
  const chosen = events.slice(start, end + 1);
  if (
    chosen.reduce(
      (n, e) => n + e.sender.length + 2 + e.content.body.length,
      0,
    ) > 4000
  )
    return [];
  return chosen.map((e) => e.event_id);
}
