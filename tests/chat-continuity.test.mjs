import test from "node:test";
import { finalAnswer } from "../host/execution-host.ts";
import { rejectedPermissionTools } from "../host/host-activity.ts";
import { MatrixError } from "matrix-js-sdk";
import assert from "node:assert/strict";
import { selectChatContext } from "../host/chat-continuity.mjs";
import { readDispatchHistory, sendMessage } from "../src/message.ts";
import { readContextPage } from "../src/context-history.ts";

test("native permission decisions expose only the rejected tool identities", () => {
  const native = {
    nativeMcpToolCall: { server: "hutian_context", tool: "forget" },
  };
  const acp = {
    _meta: { claudeCode: { toolName: "mcp__hutian_context__remember" } },
  };
  const option = (kind, details) => ({
    decision: { optionId: "provider-defined" },
    options: [{ optionId: "provider-defined", kind }],
    details,
  });
  assert.deepEqual(
    rejectedPermissionTools([
      option("allow_once", native),
      { title: "unanswered", details: acp },
    ]),
    [],
  );
  assert.deepEqual(
    rejectedPermissionTools([{ decision: { optionId: "unknown-option" } }]),
    [null],
  );
  assert.deepEqual(
    rejectedPermissionTools([
      { decision: "deny", details: native },
      option("reject_once", acp),
      option("reject_always", acp),
      { decision: { action: "decline" }, title: "contains private arguments" },
    ]),
    ["mcp__hutian_context__forget", "mcp__hutian_context__remember", null],
  );
});

const msg = (id, text = id) => ({ id, text });
const base = {
  eventId: "now",
  mode: "direct",
  events: [msg("a"), msg("reply")],
  older: false,
};
const prior = { replyEventId: "reply", eventId: "a" };
const rows = [
  ["D01", {}, null, false, true, []],
  ["D02", {}, prior, true, false, []],
  ["D03", { reference: "reply" }, prior, true, false, []],
  ["D04", { events: [] }, null, false, false, []],
  [
    "D05",
    { events: [msg("a"), msg("reply"), msg("change", "周五")] },
    prior,
    true,
    false,
    ["change"],
  ],
  [
    "D06",
    { events: [msg("a"), msg("reply"), msg("long", "甲".repeat(4001))] },
    prior,
    true,
    true,
    [],
  ],
  [
    "D07",
    { events: [msg("a"), msg("reply"), msg("fit", "甲".repeat(4000))] },
    prior,
    true,
    false,
    ["fit"],
  ],
  [
    "D08",
    {
      events: [
        msg("a"),
        msg("reply"),
        msg("long", "x".repeat(4001)),
        msg("last"),
      ],
    },
    prior,
    true,
    true,
    ["last"],
  ],
  [
    "Q08",
    { events: [], predecessor: msg("reply"), older: true },
    prior,
    false,
    true,
    ["reply"],
  ],
  ["D14", {}, { ...prior, gap: true }, true, true, []],
  ["D09", { events: [msg("unknown")], older: true }, prior, false, true, []],
  [
    "Q01",
    { events: [msg("a")], predecessor: msg("reply") },
    prior,
    true,
    false,
    [],
  ],
  [
    "Q02",
    { events: [msg("a")], predecessor: msg("other") },
    null,
    false,
    true,
    ["other"],
  ],
  [
    "Q03",
    { events: [msg("a")], predecessor: msg("other"), reference: "other" },
    null,
    false,
    true,
    [],
  ],
  ["Q04", { events: [msg("old")], older: true }, prior, false, true, []],
  ["G01", { mode: "shared" }, null, false, false, ["a", "reply"]],
  ["G02", { mode: "shared", reference: "reply" }, null, false, false, ["a"]],
  [
    "G03",
    { mode: "shared", events: [msg("a"), msg("reply"), msg("x"), msg("y")] },
    prior,
    true,
    false,
    ["x", "y"],
  ],
];
for (const [id, input, p, resume, gap, ids] of rows)
  test(id, () => {
    const r = selectChatContext({ ...base, ...input }, p);
    assert.equal(r.resume, resume);
    assert.equal(r.gap, gap);
    assert.deepEqual(r.ids, ids);
    assert.equal(r.bytes === 0, ids.length === 0);
  });
function event(id, body = id, root) {
  return {
    type: "m.room.message",
    event_id: id,
    origin_server_ts: 1000,
    sender: "@demo:test",
    content: {
      body,
      msgtype: "m.text",
      ...(root
        ? { "m.relates_to": { rel_type: "m.thread", event_id: root } }
        : {}),
    },
  };
}
const events = [
  event("$q"),
  event("$other", "private", "$other-root"),
  event("$patch", "改到周五"),
  event("$long", "甲".repeat(7200)),
  event("$first"),
];
function client(rows = events, continuation = [event("$early")]) {
  return {
    getSafeUserId: () => "@demo:test",
    fetchRoomEvent: async (_, id) => rows.find((e) => e.event_id === id),
    getStateEvent: async (_, type) =>
      type === "m.room.encryption"
        ? Promise.reject(new MatrixError({ errcode: "M_NOT_FOUND" }, 404))
        : {},
    http: {
      authedRequest: async () => ({
        event: rows[0],
        events_before: rows.slice(1),
        start: "allowed",
      }),
    },
    createMessagesRequest: async () => ({
      chunk: continuation,
      end: undefined,
    }),
  };
}
test("H01 history ends at anchor, filters other threads and preserves order", async () => {
  const r = await readContextPage(client(), "!room", "$q", {});
  assert.deepEqual(
    r.messages.map((e) => e.id),
    ["$first", "$long", "$patch", "$q"],
  );
  assert.ok(r.nextCursor);
});
test("H02 terms return visible neighbours; H03 no results still permits paging", async () => {
  const r = await readContextPage(client(), "!room", "$q", { query: "周五" });
  assert.equal(
    r.messages.some((m) => m.id === "$patch"),
    true,
  );
  assert.equal(
    r.messages.some((m) => m.id === "$other"),
    false,
  );
  const empty = await readContextPage(client(), "!room", "$q", {
    query: "No match",
  });
  assert.equal(empty.messages.length, 0);
  assert.equal(empty.nextCursor, null);
  assert.equal(empty.pagesRead, 2);
});
test("H04 exact ID and offsets can read after a snippet", async () => {
  const r = await readContextPage(client(), "!room", "$q", {
    messageId: "$long",
    offset: 5000,
  });
  const v = r.messages.find((m) => m.id === "$long");
  assert.equal(v.text.length, 2200);
  assert.equal(v.offset + v.text.length, v.length);
});
test("H05 cursor cannot be reused for a different room or forged", async () => {
  const { nextCursor } = await readContextPage(client(), "!room", "$q", {});
  for (const [room, cursor] of [
    ["!another", nextCursor],
    ["!room", "x" + nextCursor],
  ])
    await assert.rejects(readContextPage(client(), room, "$q", { cursor }));
});
test("H06 date range; H07 thread root stops older timeline", async () => {
  const r = await readContextPage(client(), "!room", "$q", { since: 1001 });
  assert.equal(r.messages.length, 0);
  const rows = [
    event("$answer", "a", "$root"),
    event("$unrelated"),
    event("$root"),
  ];
  const t = await readContextPage(client(rows), "!room", "$answer", {});
  assert.deepEqual(
    t.messages.map((m) => m.id),
    ["$root", "$answer"],
  );
  assert.equal(t.nextCursor, null);
});

test("H11 continuing with only a cursor keeps the query", async () => {
  const c = client(events, [event("$unrelated-old")]);
  const first = await readContextPage(c, "!room", "$q", { query: "周五" });
  assert.ok(first.nextCursor);
  const older = await readContextPage(c, "!room", "$q", {
    cursor: first.nextCursor,
  });
  assert.deepEqual(older.messages, []);
});
test("D13 the final amendment across 100 plus 50 records is readable even after rotating the native session", async () => {
  const timeline = Array.from({ length: 151 }, (_, i) =>
    event(
      "$e" + i,
      i === 10
        ? "初稿条件：周四"
        : i === 111
          ? "最终时间：周五 14:00"
          : "记录 " + i,
    ),
  ).reverse();
  const pages = [
    timeline.slice(25, 49),
    timeline.slice(49, 73),
    timeline.slice(73, 97),
    timeline.slice(97, 121),
    timeline.slice(121, 145),
    timeline.slice(145),
  ];
  const c = client(timeline.slice(0, 25));
  c.createMessagesRequest = async (_room, from) => {
    const i = from === "allowed" ? 0 : Number(from);
    return {
      chunk: pages[i],
      end: i + 1 < pages.length ? String(i + 1) : undefined,
    };
  };
  let cursor, found;
  do {
    const page = await readContextPage(c, "!room", "$e150", {
      ...(cursor ? { cursor } : { query: "初稿条件" }),
    });
    found = page.messages.find((m) => m.id === "$e10");
    cursor = page.nextCursor;
  } while (!found && cursor);
  assert.equal(found.text, "初稿条件：周四");
  const last = await readContextPage(c, "!room", "$e150", {
    query: "最终时间",
  });
  assert.equal(
    last.messages.find((m) => m.id === "$e111").text,
    "最终时间：周五 14:00",
  );
});

test("H12 named private source includes its last original and binds its cursor to the requesting turn", async () => {
  const source = { requestRoom: "!current", requestEvent: "$ask" };
  const c = client([event("$last", "only-needle")]);
  const result = await readContextPage(
    c,
    "!old",
    "$last",
    { query: "only-needle" },
    source,
  );
  assert.equal(result.messages[0].id, "$last");
  assert.ok(result.nextCursor);
  await assert.rejects(
    readContextPage(
      c,
      "!old",
      "$last",
      { cursor: result.nextCursor },
      { ...source, requestEvent: "$next" },
    ),
  );
  const within = await readContextPage(c, "!old", "$last", {
    query: "only-needle",
  });
  assert.equal(within.messages.length, 0);
});

test("Q07 tool output and progress alone cannot become a delivered final reply", () => {
  assert.ok(
    finalAnswer({
      messages: [
        { phase: "commentary", text: "partial" },
        { phase: "tool", text: "tool output" },
      ],
    }).error,
  );
  assert.ok(finalAnswer({ messages: [], stopReason: "max_tokens" }).error);
  assert.equal(
    finalAnswer({
      messages: [
        { phase: "commentary", text: "partial" },
        { phase: "final_answer", text: "finished" },
      ],
    }).text,
    "finished",
  );
  assert.ok(
    finalAnswer({
      messages: [{ phase: "final_answer", text: "甲".repeat(16001) }],
    }).error,
  );
});
test("H10 a withdrawn message with missing text is never returned as original evidence", async () => {
  const redacted = event("$redacted");
  redacted.content = {};
  const page = await readContextPage(
    client([event("$q"), redacted]),
    "!room",
    "$q",
    { messageId: "$redacted" },
  );
  assert.deepEqual(page.messages, []);
});

test("Q07 retry after a lost Matrix delivery receipt uses the original reply transaction", async () => {
  const c = client([event("$ask")]);
  const submitted = new Map();
  let calls = 0;
  c.sendMessage = async (room, message, txn) => {
    submitted.set(room + txn, message);
    calls++;
    if (calls === 1) throw Error("receipt lost");
    return { event_id: "$reply" };
  };
  const input = {
    roomId: "!room",
    text: "final",
    replyTo: "$ask",
    transactionId: "stable-txn",
  };
  await assert.rejects(sendMessage(c, input));
  assert.equal((await sendMessage(c, input)).event_id, "$reply");
  assert.equal(submitted.size, 1);
  assert.equal(
    [...submitted.values()][0]["m.relates_to"]["m.in_reply_to"].event_id,
    "$ask",
  );
});

for (const mode of ["direct", "shared"]) {
  test(mode + " keeps a correction posted before the assistant reply", () => {
    const change = msg("change", "暂缓，等阿禾确认");
    const events = [
      msg("unseen-old"),
      msg("a"),
      change,
      msg("reply"),
      msg("after"),
    ];
    const result = selectChatContext({ ...base, mode, events }, prior);
    assert.deepEqual(result.ids, ["change", "after"]);
    assert.equal(result.gap, false);
    assert.equal(result.resume, true);
  });
}
test("a verified reply beyond the retained tail resumes with a declared gap", () => {
  const events = Array.from({ length: 29 }, (_, i) => msg("recent-" + i));
  const plan = {
    ...base,
    older: true,
    events,
    verifiedInput: "a",
    verifiedReply: "reply",
  };
  assert.deepEqual(
    selectChatContext(plan, prior).ids,
    events.map((e) => e.id),
  );
  assert.ok(selectChatContext(plan, prior).resume);
  assert.ok(selectChatContext(plan, prior).gap);
  assert.equal(
    selectChatContext({ ...plan, verifiedReply: "unrelated" }, prior).resume,
    false,
  );
  assert.ok(
    selectChatContext(
      { ...plan, verifiedReply: undefined, predecessor: msg("reply") },
      prior,
    ).resume,
  );
});
test("missing input checkpoint declares incomplete coverage, including legacy rows", () => {
  for (const old of [prior, { replyEventId: "reply" }]) {
    const selection = selectChatContext(
      { ...base, events: [msg("change"), msg("reply")] },
      old,
    );
    assert.equal(selection.gap, true);
    assert.deepEqual(selection.ids, ["change"]);
  }
});

function pagedTimeline(rows) {
  const c = client(rows);
  const limits = [];
  c.http.authedRequest = async (_method, _path, args) => {
    limits.push(Number(args.limit));
    const count = Math.floor(Number(args.limit) / 2);
    return {
      event: rows[0],
      events_before: rows.slice(1, 1 + count),
      start: rows.length > count + 1 ? String(count + 1) : undefined,
    };
  };
  c.createMessagesRequest = async (_room, from, limit) => {
    limits.push(limit);
    const start = Number(from);
    return {
      chunk: rows.slice(start, start + limit),
      end: start + limit < rows.length ? String(start + limit) : undefined,
    };
  };
  return { c, limits };
}
test("a normal DM verifies its checkpoint in one small Matrix read", async () => {
  const { c, limits } = pagedTimeline([
    event("now"),
    event("reply"),
    event("change"),
    event("a"),
    event("irrelevant"),
  ]);
  const r = await readDispatchHistory(c, "!room", "now", null, prior, false);
  assert.deepEqual(limits, [8]);
  assert.deepEqual(
    r.retained.map((e) => e.event_id),
    ["a", "change", "reply"],
  );
  assert.equal(r.verifiedInput, "a");
  assert.equal(r.verifiedReply, "reply");
  const fresh = await readDispatchHistory(c, "!room", "now", null, null, false);
  assert.equal(limits[1], 2);
  assert.equal(fresh.retained.length, 1);
});
test("Matrix confirms an older native checkpoint without freezing all rows", async () => {
  const tail = Array.from({ length: 120 }, (_, i) => event("f" + i));
  const { c, limits } = pagedTimeline([
    event("now"),
    ...tail,
    event("reply"),
    event("a"),
  ]);
  const r = await readDispatchHistory(c, "!room", "now", null, prior, false);
  assert.deepEqual(limits, [8, 100, 100]);
  assert.equal(r.retained.length, 29);
  assert.equal(r.older, true);
  assert.equal(r.verifiedInput, "a");
  assert.equal(r.verifiedReply, "reply");
});
test("fresh group has no gap if precisely 29 originals are visible, and excludes sibling threads", async () => {
  const rows = [
    event("now"),
    event("private", "secret", "sibling"),
    ...Array.from({ length: 29 }, (_, i) => event("g" + i)),
  ];
  const r = await readDispatchHistory(
    pagedTimeline(rows).c,
    "!room",
    "now",
    null,
    null,
    true,
  );
  assert.equal(r.older, false);
  assert.equal(r.retained.length, 29);
  assert.ok(!r.retained.some((e) => e.event_id === "private"));
});
test("reviewing a decision returns the unrelated revocation on a later page and excludes the current question", async () => {
  const rows = [
    event("$now", "蓝湾现在呢？"),
    ...Array.from({ length: 42 }, (_, i) =>
      event("r" + i, i === 22 ? "先暂缓，等阿卓盖章。" : "记录"),
    ),
    event("$original", "蓝湾周五出发"),
  ];
  const { c, limits } = pagedTimeline(rows);
  const r = await readContextPage(c, "!room", "$now", { query: "蓝湾" });
  assert.equal(r.review.afterMessageId, "$original");
  assert.equal(r.pagesRead, limits.length);
  assert.equal(r.review.reachedSource, false);
  let review = r.review,
    messages = [...review.messages];
  await assert.rejects(
    readContextPage(c, "!other", "$now", { cursor: review.nextCursor }),
  );
  while (review.nextCursor) {
    const p = await readContextPage(c, "!room", "$now", {
      cursor: review.nextCursor,
    });
    messages.push(...p.messages);
    review = p.review;
  }
  assert.ok(review.reachedSource);
  assert.equal(messages.length, 42);
  assert.equal(new Set(messages.map((m) => m.id)).size, 42);
  assert.ok(messages.some((m) => m.text.includes("阿卓")));
  assert.equal(
    (
      await readContextPage(c, "!room", "$now", {
        query: "蓝湾",
        purpose: "source",
      })
    ).review,
    undefined,
  );
});

test("a restarted host can continue the same Matrix login; rotating it invalidates the old cursor", async () => {
  const c = client();
  c.getAccessToken = () => "fixture-session-1";
  const first = await readContextPage(c, "!room", "$q", {});
  const { readContextPage: afterRestart } =
    await import("../src/context-history.ts?fresh=1");
  assert.ok(
    (
      await afterRestart(c, "!room", "$q", { cursor: first.nextCursor })
    ).messages.some((e) => e.id === "$early"),
  );
  c.getAccessToken = () => "fixture-session-2";
  await assert.rejects(
    afterRestart(c, "!room", "$q", { cursor: first.nextCursor }),
  );
});

test("a review page can expand the exact long amendment without losing its offset", async () => {
  const rows = [
    event("$now"),
    ...Array.from({ length: 48 }, (_, i) =>
      event("$r" + i, i === 32 ? "甲".repeat(5500) + "最终签收" : "临时记录"),
    ),
    event("$plan", "蓝湾周四出发"),
  ];
  const { c } = pagedTimeline(rows);
  const search = await readContextPage(c, "!room", "$now", { query: "蓝湾" });
  const cursor = search.review.nextCursor;
  assert.ok(cursor);
  const page = await readContextPage(c, "!room", "$now", { cursor });
  assert.ok(page.messages.find((m) => m.id === "$r32").truncated);
  assert.ok(page.messages.reduce((n, m) => n + m.text.length, 0) <= 3200);
  const exact = await readContextPage(c, "!room", "$now", {
    cursor,
    messageId: "$r32",
    offset: 5300,
  });
  const text = exact.messages.find((m) => m.id === "$r32");
  assert.equal(text.offset, 5300);
  assert.ok(text.text.endsWith("最终签收"));
});

test("a named private review enforces the original request time on later amendments", async () => {
  const rows = [
    event("$anchor", "older record"),
    event("$future", "newer-by-clock"),
    event("$ok", "allowed change"),
    event("$plan", "蓝湾"),
  ];
  rows[1].origin_server_ts = 1100;
  const result = await readContextPage(
    client(rows),
    "!source",
    "$anchor",
    { query: "蓝湾" },
    { requestRoom: "!request", requestEvent: "$q", before: 1050 },
  );
  assert.deepEqual(
    result.review.messages.map((m) => m.id),
    ["$ok", "$anchor"],
  );
});
