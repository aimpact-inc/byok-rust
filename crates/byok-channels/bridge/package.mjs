import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { copyFileSync, existsSync, mkdirSync, readdirSync } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { platforms, supported } from "./platforms.mjs";
import { prepare } from "./prepare.mjs";

const [, , out, source] = process.argv;
assert(out && isAbsolute(out), "Usage: node package.mjs <absolute empty destination> [Mingle checkout]");
assert(Number(process.versions.node.split(".")[0]) >= 24, "Use an official Node 24+ distribution");
mkdirSync(out, { recursive: true });
assert.equal(readdirSync(out).length, 0, "Destination must be empty");
const windows = process.platform === "win32";
const node = join(out, windows ? "node.exe" : "node");
const bin = dirname(process.execPath);
const license = [join(bin, "LICENSE"), resolve(bin, "..", "LICENSE")].find(existsSync);
assert(license, "No LICENSE found for this Node distribution");
copyFileSync(license, join(out, "NODE-LICENSE"));
copyFileSync(resolve(import.meta.dirname, "../../../LICENSE"), join(out, "LICENSE"));
copyFileSync(process.execPath, node);
for (const name of ["main.mjs", "platforms.mjs", "session.mjs", "package.json", "package-lock.json"]) {
  copyFileSync(join(import.meta.dirname, name), join(out, name));
}
prepare(join(out, "adapters"), source);
const install = ["ci", "--ignore-scripts", "--omit=dev", "--no-bin-links", "--no-audit", "--no-fund"];
const npm = windows ? join(bin, "node_modules/npm/bin/npm-cli.js") : resolve(bin, "../lib/node_modules/npm/bin/npm-cli.js");
execFileSync(process.execPath, [npm, ...install], {cwd: out, stdio: "inherit"});

// Only offline operations: loading a guide must not sign in or contact a provider.
for (const id of platforms) {
  const proc = spawnSync(node, [join(out, "main.mjs"), id], {
    cwd: out, input: "", encoding: "utf8", timeout: 20000,
  });
  if (proc.error) throw proc.error;
  const expected = supported(id) ? "guide" : "failed";
  assert.equal(proc.status, supported(id) ? 0 : 1, id + " " + proc.stderr);
  const frame = JSON.parse(proc.stdout);
  assert.equal(frame.kind, expected, id);
  if (supported(id)) assert(frame.data.method, id);
  else assert.equal(frame.data, "unsupported");
  console.log(id, expected);
}
