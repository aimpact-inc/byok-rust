import { execFileSync } from "node:child_process";
import { cpSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { platforms } from "./platforms.mjs";

const revision = "1b2e52afb4cc20fba4f67230e8e1b063d6267e15";

export function prepare(destination, source) {
  // Work outside the checkout so git apply cannot filter patches by the caller's subdirectory.
  const scratch = mkdtempSync(join(tmpdir(), "byok-adapters-"));
  const repo = source ? resolve(source) : join(scratch, "source");
  const run = (bin, ...args) =>
    execFileSync(bin, args, { cwd: scratch, stdio: "inherit" });
  try {
    if (!source) {
      run("git", "init", "-q", repo);
      run("git", "-C", repo, "fetch", "--depth=1", "https://github.com/earayu/Mingle.git", revision);
    }
    run("git", "-C", repo, "archive", "-o", join(scratch, "source.tar"), revision,
      "LICENSE", "src/channels/channel.ts", "src/channels/mention.ts",
      ...platforms.map(id => "src/channels/" + id));
    run("tar", "-xf", "source.tar");
    run("git", "apply", "--no-index", join(import.meta.dirname, "forwarded.patch"),
      join(import.meta.dirname, "qq-manual.patch"));
    for (const entry of ["LICENSE", "src"]) {
      cpSync(join(scratch, entry), join(destination, entry), { recursive: true, force: false, errorOnExist: true });
    }
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  const destination = join(import.meta.dirname, "adapters");
  rmSync(destination, { recursive: true, force: true });
  prepare(destination, process.argv[2]);
}
