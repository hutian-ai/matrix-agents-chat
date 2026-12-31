import type { OutputEntry } from "@hutian-device/protocol";
export type StoredOutput = OutputEntry;
export type OutputIssue =
  "limits" | "empty" | "changed" | "offline" | "expired" | "unconfirmed";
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
export function publicOutputLinks(directory: string, text: string): string;
export function outputReferences(
  outputDirectory: string,
  messages: readonly { phase?: string; text?: string }[],
  deliveryFile?: string,
): Map<string, string>;
export function outputIssue(error: unknown): OutputIssue;
export function readStoredOutput(
  directory: string,
  entry: StoredOutput,
  offset: number,
): Promise<StoredOutput & { contentBase64: string; offset: number }>;
