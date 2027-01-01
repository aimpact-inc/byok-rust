// One trusted process per tenant connection. Platform SDK logs must never become protocol frames.
import { createInterface } from "node:readline";
import { session } from "./session.mjs";
import { once } from "node:events";
const emit = (kind, data) =>
  process.stdout.write(JSON.stringify({ kind, data }) + "\n");
for (const key of ["log", "info", "debug", "warn", "error"])
  console[key] = () => {};
const platform = process.argv[2];
const supported = [
  "wechat",
  "wecom",
  "feishu",
  "dingtalk",
  "qq",
  "slack",
  "discord",
  "telegram",
  "local",
];
if (process.platform === "darwin") supported.push("imessage");
if (!supported.includes(platform)) {
  emit("failed", "unsupported");
  process.exit(1);
}
const module = await import(
  `./adapters/src/channels/${platform}/${platform}.ts`
);
const adapter = module[platform + "Channel"]();
const { command, close } = session(adapter, emit);
const lines = createInterface({ input: process.stdin });
lines.on("line", (line) => {
  command(JSON.parse(line)).catch(() => emit("failed", "adapter_error"));
});
await once(lines, "close");
await close();
process.exit(0);
