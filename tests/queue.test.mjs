import test from "node:test";
import assert from "node:assert/strict";
import {
  access,
  copyFile,
  cp,
  mkdtemp,
  mkdir,
  readdir,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL, fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { tsImport } from "tsx/esm/api";

async function until(check) {
  for (let i = 0; i < 400; i++) {
    if (await check()) return;
    await delay(15);
  }
  assert.fail("Timed out waiting for isolated worker");
}
async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), "matrix-queue-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const host = join(root, "host");
  await mkdir(host);
  const source = new URL("../host/", import.meta.url);
  // The capacity watcher imports the shared execution runtime. Keep its
  // modules local too, alongside the isolated agent and executor below.
  const modules = (await readdir(source)).filter((name) =>
    name.endsWith(".mjs"),
  );
  await Promise.all([
    symlink(
      fileURLToPath(new URL("../node_modules", import.meta.url)),
      join(root, "node_modules"),
      "dir",
    ),
    writeFile(join(root, "package.json"), '{"type":"module"}'),
    // Keep relative imports inside the isolated checkout. A symlink would
    // resolve import.meta.dirname against the running host's data directory.
    cp(new URL("../src", import.meta.url), join(root, "src"), {
      recursive: true,
    }),
    ...["host-worker.ts", "matrix-traffic.ts", ...modules].map((name) =>
      copyFile(new URL(name, source), join(host, name)),
    ),
    copyFile(
      new URL("./fixtures/queue-agents.mjs", import.meta.url),
      join(host, "agents.js"),
    ),
    copyFile(
      new URL("./fixtures/queue-executor.mjs", import.meta.url),
      join(host, "execution-host.js"),
    ),
  ]);
  const worker = await tsImport(
    pathToFileURL(join(host, "host-worker.ts")).href,
    import.meta.url,
  );
  const { agent } = await import(pathToFileURL(join(host, "agents.js")));
  const enqueue = (event, room = "room") =>
    worker.launchHostRequest(agent, room, event, false, { interactive: true });
  const runs = async () =>
    (await readFile(join(root, "runs"), "utf8").catch(() => ""))
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((s) => JSON.parse(s));
  const pump = async () => {
    await worker.pumpHostQueue();
    await until(async () => !(await worker.activeHostRequest()));
  };
  return { root, worker, enqueue, runs, pump };
}
test("acknowledged removal wins after selection but before child claim", async (t) => {
  const f = await fixture(t);
  await f.enqueue("B");
  await writeFile(join(f.root, "pause-child"), "");
  const [item] = await f.worker.queuedHostRequests();
  const pumping = f.worker.pumpHostQueue();
  await until(() =>
    access(join(f.root, "child-ready")).then(
      () => true,
      () => false,
    ),
  );
  await f.worker.changeQueuedRequest(item.id, "room", "cancel");
  await f.worker.changeQueuedRequest(item.id, "room", "cancel");
  await rm(join(f.root, "pause-child"));
  await pumping;
  await f.enqueue("B");
  await f.pump();
  assert.deepEqual(await f.runs(), []);
  assert.equal(
    await f.worker.hostQueueState("agent", "room", "B"),
    "cancelled",
  );
});
test("claimed dispatch rejects removal; repeated submission executes once", async (t) => {
  const f = await fixture(t);
  await Promise.all([f.enqueue("A"), f.enqueue("A")]);
  const items = await f.worker.queuedHostRequests();
  assert.equal(items.length, 1);
  await writeFile(join(f.root, "hold-execution"), "");
  await f.worker.pumpHostQueue();
  await until(async () => (await f.runs()).length === 1);
  await assert.rejects(
    f.worker.changeQueuedRequest(items[0].id, "room", "cancel"),
  );
  await rm(join(f.root, "hold-execution"));
  await until(async () => !(await f.worker.activeHostRequest()));
  await f.enqueue("A");
  await f.pump();
  assert.deepEqual(await f.runs(), [{ event: "A" }]);
});
test("two removed predecessors preserve the last delivered reply", async (t) => {
  const f = await fixture(t);
  for (const id of ["A", "B", "C", "D"]) await f.enqueue(id);
  const [, b, c] = await f.worker.queuedHostRequests();
  await assert.rejects(
    f.worker.changeQueuedRequest(b.id, "other-room", "cancel"),
  );
  await f.worker.changeQueuedRequest(b.id, "room", "cancel");
  await f.worker.changeQueuedRequest(c.id, "room", "cancel");
  await f.pump();
  await f.pump();
  assert.deepEqual(await f.runs(), [
    { event: "A" },
    { event: "D", prior: "reply-A" },
  ]);
});
test("unknown predecessor pauses its own chain; another room proceeds", async (t) => {
  const f = await fixture(t);
  await writeFile(join(f.root, "outcome-A"), "unknown");
  await f.enqueue("A");
  await f.enqueue("B");
  await f.enqueue("C", "other-room");
  await f.pump();
  await f.pump();
  assert.deepEqual(await f.runs(), [{ event: "A" }, { event: "C" }]);
  const [paused] = await f.worker.queuedHostRequests();
  assert.equal(paused.state, "paused");
  await f.worker.changeQueuedRequest(paused.id, "room", "start");
  await f.pump();
  assert.equal((await f.runs()).at(-1).event, "B");
});

test("device waiting preserves order in the same room while another room proceeds", async (t) => {
  const f = await fixture(t);
  await writeFile(join(f.root, "outcome-A"), "queued");
  await f.enqueue("A");
  await f.enqueue("B");
  await f.enqueue("C", "other-room");
  await f.pump();
  await f.pump();
  const pending = await f.worker.queuedHostRequests();
  assert.equal(
    pending.find((q) => q.eventId === "A").waitReason,
    "device_busy",
  );
  assert.equal(pending.find((q) => q.eventId === "B").state, "queued");
  assert.deepEqual(await f.runs(), [{ event: "A" }, { event: "C" }]);
  const waiting = pending.find((q) => q.eventId === "A");
  await f.worker.changeQueuedRequest(waiting.id, "room", "cancel");
  await f.pump();
  assert.equal((await f.runs()).at(-1).event, "B");
});
