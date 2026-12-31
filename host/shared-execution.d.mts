import type { DeviceExecutionSnapshot } from "@hutian-device/protocol";

export function executionIdentity(): Promise<{
  clientId: string;
  endpoint: string;
}>;
export function superviseExecution(): () => void;
export function readExecution(query: {
  kind: "waitForExecutionSlot";
  nodeId: string;
}): Promise<{ available: boolean }>;
interface OriginalRun {
  receipt: string;
  runId: string;
  nodeId?: string | undefined;
  provider?: string | undefined;
}
export function readExecution(
  query: OriginalRun & { kind: "status" },
): Promise<DeviceExecutionSnapshot | null>;
export function readExecution(
  query: OriginalRun & {
    kind: "outputs";
    onProgress?: (
      progress: import("./output-transfer.mjs").OutputProgress,
    ) => Promise<void>;
  },
): Promise<import("./output-transfer.mjs").OutputCollection>;
export function readExecution(
  query: OriginalRun & { kind: "history" },
): Promise<{ events: unknown[]; truncated: boolean } | null>;
export function readExecution(
  query: OriginalRun & { kind: "historySync"; after: number },
): Promise<
  | { unavailable: "absent" | "expired" }
  | {
      state: string;
      after: number;
      drained: boolean;
      truncated: boolean;
      entries: { sequence: number; payload: unknown }[];
    }
>;
export function readExecution(query: {
  kind: "inventory";
  provider?: string | undefined;
  nodeId?: string | undefined;
}): Promise<{
  clientId: string;
  endpoint: string;
  nodes: Array<Record<string, unknown>>;
}>;

export function runSharedExecution(args: string[]): Promise<{
  stdout: string;
  stderr: string;
  exitCode: number;
}>;
