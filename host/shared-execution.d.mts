import type {
  DeviceExecutionSnapshot,
  DeviceOutput,
} from "@harness-dock/client";

interface OriginalRun {
  config: string;
  receipt: string;
  runId: string;
  nodeId?: string | undefined;
  provider?: string | undefined;
}
export function readSharedDock(
  query: OriginalRun & { kind: "status" },
): Promise<DeviceExecutionSnapshot | null>;
export function readSharedDock(
  query: OriginalRun & {
    kind: "outputs";
    transfer: true;
    independentWorker?: boolean;
    onProgress?: (
      progress: import("./output-transfer.mjs").OutputProgress,
    ) => Promise<void>;
  },
): Promise<import("./output-transfer.mjs").OutputCollection | DeviceOutput[]>;
export function readSharedDock(
  query: OriginalRun & { kind: "outputs" },
): Promise<DeviceOutput[]>;
export function readSharedDock(
  query: OriginalRun & { kind: "history" },
): Promise<{ events: unknown[]; truncated: boolean } | null>;
export function readSharedDock(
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
export function readSharedDock(query: {
  kind: "inventory";
  config: string;
  clientId: string;
  nodeId?: string | undefined;
}): Promise<{ clientId: string; nodes: Array<Record<string, unknown>> }>;

export function runSharedExecution(args: string[]): Promise<{
  stdout: string;
  stderr: string;
  exitCode: number;
}>;
