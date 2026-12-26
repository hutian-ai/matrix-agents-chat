import test from "node:test";
import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createHash, randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";

const script = fileURLToPath(
  new URL("./fixtures/admission-hook.mjs", import.meta.url),
);
async function fixture(t) {
  const parent = await mkdtemp(join(tmpdir(), "matrix-admission-"));
  const root = join(parent, "run");
  await mkdir(root);
  t.after(() => rm(parent, { recursive: true, force: true }));
  const prompt = join(root, "prompt"),
    slots = join(root, "incoming-files"),
    manifest = join(slots, "manifest.json"),
    receipt = join(root, "receipt"),
    trace = join(root, "calls");
  await mkdir(slots);
  const input = [
    { path: "test.txt", mediaType: "text/plain" },
    { path: "pixel.png", mediaType: "image/png" },
  ].map((file, index) => ({
    ...file,
    size: 1,
    sha256: createHash("sha256")
      .update(index ? "b" : "a")
      .digest("hex"),
  }));
  await writeFile(join(slots, "0"), "a");
  await writeFile(join(slots, "1"), "b");
  await writeFile(prompt, "original question");
  await writeFile(manifest, JSON.stringify(input));
  await writeFile(
    join(root, "execution-owner.json"),
    JSON.stringify({
      clientId: "test-client",
      endpoint: "ws://127.0.0.1:3358",
    }),
  );
  const args = [
    script,
    "run",
    "--interaction-dir",
    root,
    "--session-key",
    "isolated",
    "--prompt-file",
    prompt,
    "--run-id",
    randomUUID(),
    "--receipt",
    receipt,
    "--node-id",
    "test-node",
    "--provider",
    "test",
    "--model",
    "test-model",
    "--files-manifest",
    join(root, "input-files", "manifest.json"),
  ];
  return {
    root,
    prompt,
    receipt,
    trace,
    async run(mode, retry = false, caller = false) {
      const res = spawnSync(
        process.execPath,
        [
          ...args,
          ...(retry ? ["--retry-admission", "yes"] : []),
          ...(caller
            ? ["--caller-tools", join(root, "caller-tools.json")]
            : []),
        ],
        {
          encoding: "utf8",
          env: {
            ...process.env,
            ADMISSION_TEST_CASE: mode,
            ADMISSION_TEST_TRACE: trace,
          },
        },
      );
      assert.equal(res.signal, null);
      return JSON.parse(res.stdout);
    },
  };
}

for (const [mode, state, error, submission] of [
  ["model_unavailable", "failed", "model_unavailable", "not_submitted"],
  ["unsupported_config", "failed", "unsupported_config", "not_submitted"],
  [
    "configuration_unavailable",
    "failed",
    "configuration_unavailable",
    "not_submitted",
  ],
  ["missing-provider", "failed", "provider_unavailable", "not_submitted"],
  ["unresolved_execution", "failed", "unresolved_execution", "not_submitted"],
  [
    "prepare-storage-full",
    "failed",
    "resource_exhausted:managed_state_bytes",
    "not_submitted",
  ],
  [
    "resource_exhausted:managed_state_bytes",
    "failed",
    "resource_exhausted:managed_state_bytes",
    "not_submitted",
  ],
  ["server_disconnected", "unknown", "execution_unconfirmed", "unconfirmed"],
  ["device_request_failed", "unknown", "execution_unconfirmed", "unconfirmed"],
  ["busy-after-ready", "unknown", "execution_unconfirmed", "unconfirmed"],
])
  test(mode, async (t) => {
    const f = await fixture(t);
    const result = await f.run(mode);
    assert.deepEqual(
      [result.state, result.error, result.submission],
      [state, error, submission],
    );
    await assert.rejects(readFile(join(f.root, "waiting-admission.json")), {
      code: "ENOENT",
    });
  });

for (const [mode, file] of [
  ["windows", "C:\\HutianDevice\\input\\test.txt"],
  ["windows-no-platform", "C:\\HutianDevice\\input\\test.txt"],
  ["success", "/test/input/test.txt"],
])
  test(
    mode + " sends the attachment path on the execution device",
    async (t) => {
      const f = await fixture(t);
      assert.equal((await f.run(mode)).state, "completed");
      const calls = (await readFile(f.trace, "utf8"))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      const input = calls.find((call) => call.method === "execute").input;
      assert.equal(input.prompt.split("\n").at(-1), file);
      assert.equal(input.attachments[0].data, "Yg==");
    },
  );

for (const mode of [
  "device_busy",
  "session_busy",
  "prepare-busy",
  "inventory-busy",
])
  test(mode + " reuses original input and receipt", async (t) => {
    const f = await fixture(t);
    const first = await f.run(mode);
    const receipt = await readFile(f.receipt, "utf8");
    assert.equal(first.state, "queued");
    assert.equal(first.submission, "not_submitted");
    assert.equal(
      first.error,
      mode === "prepare-busy"
        ? "session_busy"
        : mode === "inventory-busy"
          ? "device_busy"
          : mode,
    );
    if (mode === "device_busy")
      assert.deepEqual(first.capacity, { used: 1, maximum: 1 });
    await writeFile(f.prompt, "edited while waiting");
    const second = await f.run(mode, true);
    assert.equal(second.state, "queued");
    const final = await f.run("success", true);
    assert.equal(final.state, "completed");
    assert.equal(final.runId, first.runId);
    assert.equal(await readFile(f.receipt, "utf8"), receipt);
    await assert.rejects(readFile(join(f.root, "waiting-admission.json")), {
      code: "ENOENT",
    });
    const calls = (await readFile(f.trace, "utf8"))
      .trim()
      .split("\n")
      .map((x) => JSON.parse(x));
    const payloads = calls
      .filter((c) => c.method === "execute")
      .map((c) => c.input);
    for (const payload of payloads) assert.deepEqual(payload, payloads[0]);
    assert(payloads[0].prompt.includes("original question"));
    assert.equal(payloads[0].attachments[0].data, "Yg==");
    const preparations = calls.filter((c) => c.method === "prepare");
    for (const c of preparations)
      assert.deepEqual(c.input, preparations[0].input);
    assert.equal(
      preparations[0].input.files[0].sha256,
      createHash("sha256").update("a").digest("hex"),
    );
    assert.equal(preparations[0].input.purpose, "attachment");
    assert.equal(preparations[0].input.files[0].contentBase64, undefined);
  });

test("an uncertain retry cannot grant another attempt", async (t) => {
  const f = await fixture(t);
  await f.run("device_busy");
  assert.equal((await f.run("server_disconnected", true)).state, "unknown");
  const trace = await readFile(f.trace, "utf8");
  await f.run("success", true);
  assert.equal(await readFile(f.trace, "utf8"), trace);
});

test("a different client in the receipt cannot authorize another submission", async (t) => {
  const f = await fixture(t);
  await f.run("device_busy");
  const trace = await readFile(f.trace, "utf8");
  const receipt = JSON.parse(await readFile(f.receipt, "utf8"));
  receipt.clientId = "another-client";
  await writeFile(f.receipt, JSON.stringify(receipt));
  assert.equal((await f.run("success", true)).state, "unknown");
  assert.equal(await readFile(f.trace, "utf8"), trace);
});

test("P01 rechecks the scoped catalog after waiting and before submitting", async (t) => {
  const f = await fixture(t);
  await writeFile(
    join(f.root, "caller-tools.json"),
    JSON.stringify({
      url: "http://127.0.0.1:3341/api/context-tools",
      token: "0".repeat(64),
    }),
  );
  await writeFile(
    join(f.root, "chat-sources.json"),
    JSON.stringify({
      mode: "direct",
      eventId: "event",
      events: [],
      older: false,
    }),
  );
  const waiting = await f.run("device_busy", false, true);
  assert.equal(waiting.state, "queued");
  const before = await readFile(f.trace, "utf8");
  const refused = await f.run("revoked-grant", true, true);
  assert.equal(refused.state, "failed");
  assert.equal(refused.submission, "not_submitted");
  assert.equal(refused.runId, waiting.runId);
  assert.equal(refused.error, "caller_grant_unavailable");
  for (const path of ["waiting-admission.json", "input-files/0"])
    await assert.rejects(readFile(join(f.root, path)), { code: "ENOENT" });
  assert.equal(await readFile(f.trace, "utf8"), before);
});
