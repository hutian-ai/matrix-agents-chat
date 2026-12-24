import type { DeviceOutput } from "@harness-dock/client";
export type StoredOutput = Omit<DeviceOutput, "contentBase64"> & {
  size?: number;
  contentBase64?: string;
};
export type OutputIssue =
  "limits" | "changed" | "offline" | "expired" | "unconfirmed";
export type OutputCollection = { outputs: StoredOutput[]; issue?: OutputIssue };
export type OutputProgress =
  | { stage: "preparing" }
  | {
      stage: "receiving" | "verifying";
      name: string;
      completed: number;
      count: number;
      received: number;
      total: number;
    };
export function outputIssue(error: unknown): OutputIssue;
export function readStoredOutput(
  directory: string,
  entry: StoredOutput,
  offset?: number,
): Promise<StoredOutput & { contentBase64: string; offset?: number }>;
