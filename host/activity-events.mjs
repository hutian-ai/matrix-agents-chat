import {
  publicExecutionPayload,
  sameSummaryUpdate,
} from "@hutian-device/protocol";
export function appendActivityEvent(events, type, payload, sequence, at) {
  payload = publicExecutionPayload(payload);
  if (payload === undefined) return;
  const tail = events.at(-1);
  if (
    type === "event" &&
    tail?.type === type &&
    sameSummaryUpdate(tail.payload, payload)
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
