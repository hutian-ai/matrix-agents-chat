// Usage: node scripts/review-chat-transfers.mjs [--since ISO-date] [--runs id,id]
// Reports aggregates only. Missing provider usage remains unknown.
import { readFile, readdir } from "node:fs/promises";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
const { values } = parseArgs({
  options: { since: { type: "string" }, runs: { type: "string" } },
});
const since = values.since ? Date.parse(values.since) : 0;
if (!Number.isFinite(since)) throw new Error("Invalid --since date");
const wanted = values.runs ? new Set(values.runs.split(",")) : null;
const root = resolve(import.meta.dirname, "../.local/agent-host");
async function optional(dir, name) {
  try {
    return JSON.parse(await readFile(resolve(dir, name), "utf8"));
  } catch (err) {
    if (err.code === "ENOENT") return null;
    throw err;
  }
}
function stats(values) {
  const a = values.filter(Number.isFinite).sort((a, b) => a - b);
  if (!a.length) return { count: 0 };
  return {
    count: a.length,
    p50: a[Math.ceil(a.length * 0.5) - 1],
    p95: a[Math.ceil(a.length * 0.95) - 1],
    max: a.at(-1),
  };
}
const groups = new Map(),
  tools = new Map();
let incomplete = 0;
for (const item of await readdir(root, { withFileTypes: true })) {
  if (!item.isDirectory() || !/^[0-9a-f]{64}$/.test(item.name)) continue;
  const dir = resolve(root, item.name);
  try {
    const job = await optional(dir, "job.json");
    if (!job || (wanted && !wanted.has(job.runId))) continue;
    const activity = await optional(dir, "activity.json");
    if (since && !(Date.parse(activity?.startedAt) >= since)) continue;
    const plan = await optional(dir, "chat-transfer.json");
    const input = await optional(dir, "execution-input.json");
    if (!input || input.runId !== job.runId) {
      incomplete++;
      continue;
    }
    const key = [input.provider, plan?.kind ?? "legacy"].join("/");
    if (!groups.has(key))
      groups.set(key, {
        runs: 0,
        delivered: 0,
        gaps: 0,
        wire: [],
        history: [],
        duration: [],
        historyRead: [],
        materials: [],
        beforeRuntime: [],
        delivery: [],
      });
    const g = groups.get(key);
    g.runs++;
    g.delivered += Number(Boolean(job.replyEventId));
    g.gaps += Number(Boolean(plan?.gap));
    g.wire.push(Buffer.byteLength(input.prompt));
    if (plan) {
      g.history.push(plan.historyBytes);
      g.historyRead.push(plan.historyReadMs);
      g.materials.push(plan.materialBytes);
    }
    if (job.sourceTimestamp && activity?.startedAt)
      g.beforeRuntime.push(
        Date.parse(activity.startedAt) - job.sourceTimestamp,
      );
    if (job.deliveredAt && activity?.finishedAt)
      g.delivery.push(job.deliveredAt - Date.parse(activity.finishedAt));
    if (activity?.finishedAt)
      g.duration.push(
        Date.parse(activity.finishedAt) - Date.parse(activity.startedAt),
      );
    let log = "";
    try {
      log = await readFile(resolve(dir, "context-tool-metrics.jsonl"), "utf8");
    } catch (e) {
      if (e.code !== "ENOENT") throw e;
    }
    for (const line of log.trim().split("\n").filter(Boolean)) {
      const t = JSON.parse(line);
      if (!tools.has(t.tool))
        tools.set(t.tool, { ms: [], bytes: [], failed: 0 });
      const m = tools.get(t.tool);
      m.ms.push(t.ms);
      m.bytes.push(t.bytes);
      m.failed += Number(!t.succeeded);
    }
  } catch {
    incomplete++;
  }
}
console.log(
  JSON.stringify(
    {
      incomplete,
      groups: [...groups].map(([kind, g]) => ({
        kind,
        runs: g.runs,
        delivered: g.delivered,
        gaps: g.gaps,
        hostInputBytes: stats(g.wire),
        incrementalHistoryBytes: stats(g.history),
        nativeActivityMs: stats(g.duration),
        sourceToActivityMs: stats(g.beforeRuntime),
        activityEndToDeliveryMs: stats(g.delivery),
        hostHistoryReadMs: stats(g.historyRead),
        authorizedMaterialBytes: stats(g.materials),
      })),
      toolCalls: [...tools].map(([tool, t]) => ({
        tool,
        wallMs: stats(t.ms),
        responseBytes: stats(t.bytes),
        failed: t.failed,
      })),
    },
    null,
    2,
  ),
);
