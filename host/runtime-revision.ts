import { createHash } from "node:crypto";
import { readdirSync, readFileSync, lstatSync } from "node:fs";
import { join } from "node:path";

// The independent source host and the packaged JS runtime have different
// entry points. Never infer a revision from the current checkout's Git HEAD.
export function hostRevision(root: string, mode: "source" | "release") {
  try {
    const hash = createHash("sha256");
    const ext = mode === "source" ? "ts" : "js";
    if (!lstatSync(join(root, "host/web/server." + ext)).isFile()) return null;
    function visit(dir: string) {
      for (const entry of readdirSync(join(root, dir), {
        withFileTypes: true,
      }).sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))) {
        const name = dir + entry.name;
        if (entry.name === ".local" || entry.name === "node_modules") continue;
        if (entry.isDirectory()) visit(name + "/");
        else if (entry.isSymbolicLink()) throw Error();
        else if (
          entry.isFile() &&
          /\.[cm]?[jt]s$/.test(name) &&
          !/\.d\.[cm]?ts$/.test(name)
        )
          hash.update(name + "\0").update(
            createHash("sha256")
              .update(readFileSync(join(root, name)))
              .digest(),
          );
      }
    }
    visit("host/");
    visit("src/");
    return "host-" + mode + "-" + hash.digest("hex").slice(0, 32);
  } catch {
    return null;
  }
}
