import { isAbsolute, resolve } from "node:path";

// Keep the portable ".local/..." paths in agents.json and all job IDs across releases.
const home = process.env.HUTIAN_CHAT_HOME;
if (home !== undefined && !isAbsolute(home))
  throw Error("HUTIAN_CHAT_HOME must be an absolute path");
export const localRoot = home
  ? resolve(home)
  : resolve(import.meta.dirname, "..");
