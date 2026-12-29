// Cindy, Copyright 2026 XD Inc., Apache-2.0. See LICENSE and NOTICE.
// Extracted from contextTextCore.ts and agentHandoff.ts. Only exports changed.
function sliceWholeCodePoints(
  text: string,
  start: number,
  end = text.length,
): string {
  const splitsPair = (at: number) => (text.codePointAt(at - 1) ?? 0) > 0xffff;
  return text.slice(
    splitsPair(start) ? start + 1 : start,
    splitsPair(end) ? end - 1 : end,
  );
}

export function excerpt(
  text: string,
  cap: number,
  marker = "\n…(middle omitted)…\n",
): string {
  if (text.length <= cap) return text;
  if (cap <= marker.length) return sliceWholeCodePoints(text, 0, cap);
  const head = Math.ceil((cap - marker.length) / 2);
  const tail = cap - marker.length - head;
  return (
    sliceWholeCodePoints(text, 0, head) +
    marker +
    sliceWholeCodePoints(text, text.length - tail)
  );
}
