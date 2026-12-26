export function appendActivityEvent(events, type, payload, sequence, at) {
  // Private model reasoning is not part of the public activity transcript.
  // Retain lifecycle facts and the device's explicitly projected public summary only.
  // Generic thought streams and arbitrary native reasoning fields stay private.
  if (["thought_delta", "reasoning_delta"].includes(payload?.type)) return;
  if (payload?.type === "text_delta" && payload.stream === "thought") return;
  if (payload?.type === "codex_event" && payload.item?.type === "reasoning") {
    if (
      payload.kind !== "item" ||
      !["started", "updated", "completed"].includes(payload.stage) ||
      typeof payload.item.id !== "string"
    )
      return;
    payload = {
      type: "codex_event",
      kind: "item",
      stage: payload.stage,
      item: {
        id: payload.item.id,
        type: "reasoning",
        ...(typeof payload.item.summary === "string" &&
        payload.item.summary.trim()
          ? { summary: payload.item.summary.slice(0, 16000) }
          : {}),
      },
    };
  }
  const tail = events.at(-1);
  if (
    type === "event" &&
    payload?.type === "codex_event" &&
    payload.kind === "item" &&
    payload.stage === "updated" &&
    payload.item?.type === "reasoning" &&
    tail?.type === type &&
    tail.payload?.type === "codex_event" &&
    tail.payload.stage === "updated" &&
    tail.payload.item?.id === payload.item.id
  ) {
    // Latest public snapshot replaces only another update, never lifecycle timestamps.
    tail.payload = payload;
    tail.at = at;
  } else if (
    type === "event" &&
    payload?.type === "text_delta" &&
    tail?.type === type &&
    tail.payload?.type === "text_delta" &&
    ["messageId", "phase", "stream"].every(
      (key) => tail.payload[key] === payload[key],
    )
  ) {
    // Keep the public text intact when a long answer spans more than 300 deltas.
    tail.payload = {
      ...payload,
      text: String(tail.payload.text ?? "") + String(payload.text ?? ""),
    };
    tail.at = at;
  } else
    events.push({
      sequence,
      at,
      type,
      payload,
    });
  return true;
}

// The snapshot is only the live tail. Save sealed pages before advancing
// its cursor. Merged text and reasoning updates only touch the last event.
export function sealActivityPage(state) {
  if (state.events.length <= 300) return;
  const events = state.events.splice(0, 100);
  const before = state.events[0].sequence;
  const page = {
    runId: state.runId,
    before,
    nextBefore: state.historyBefore ?? null,
    events: events.filter((entry) => entry.type === "event"),
  };
  state.historyBefore = before;
  return page;
}
