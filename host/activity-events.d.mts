export type PublicEvent = {
  type: "event";
  payload: Record<string, unknown>;
  sequence: number;
  at: string;
};
export type ActivityPage = {
  runId: string;
  before: number;
  nextBefore: number | null;
  events: PublicEvent[];
};
export function appendActivityEvent(
  events: PublicEvent[],
  type: "event",
  payload: unknown,
  sequence: number,
  at: string,
): boolean | undefined;
