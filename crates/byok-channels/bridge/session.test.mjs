import { test } from "node:test";
import assert from "node:assert/strict";
import { session } from "./session.mjs";

function fixture() {
  let stream;
  const events = [];
  const bot = { id: "bot" };
  const adapter = {
    platform: "test",
    async *onboard() {
      yield { kind: "succeeded", credentials: {}, bot };
    },
    async connect(_, events) {
      stream = events;
      return { bot, capabilities: () => ({ maxTextLength: 100 }) };
    },
  };
  const { command } = session(adapter, (kind, data) =>
    events.push({ kind, data }),
  );
  const send = (text, kind = "dm", addressedToBot = false, id = "owner") =>
    stream.onMessage({
      sender: { id, isBot: false },
      chat: { kind, platformId: "chat" },
      text,
      addressedToBot,
      platformId: "m",
    });
  return { command, send, events };
}
test("only a direct claim binds, then only the owner can address the group bot", async () => {
  const { command, send, events } = fixture();
  await command({ kind: "start", data: { agent: "demo" } });
  const { code } = events.at(-1).data;
  send(code, "group", true);
  send("/start " + code);
  send("not addressed", "group");
  send("other", "group", true, "stranger");
  send("addressed", "group", true);
  assert.deepEqual(
    events.filter((e) => e.kind === "message").map((e) => e.data.text),
    ["addressed"],
  );
  assert.equal(
    events.filter((e) => e.kind === "save").at(-1).data.ownerId,
    "owner",
  );
});
test("five wrong tries retire the claim", async () => {
  const { command, send, events } = fixture();
  await command({ kind: "start", data: { agent: "demo" } });
  const { code } = events.at(-1).data;
  for (let i = 0; i < 5; i++) send(code === "123456" ? "123457" : "123456");
  send(code);
  assert.deepEqual(events.at(-1), { kind: "failed", data: "claim_expired" });
});

import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

test(
  "the installed adapters expose QR, manual, system and local setup",
  { timeout: 20000 },
  async () => {
    const methods = {
      wechat: "qr",
      wecom: "qr",
      feishu: "qr",
      dingtalk: "qr",
      qq: "credentials",
      slack: "credentials",
      discord: "credentials",
      telegram: "credentials",
      local: "credentials",
      imessage: "credentials",
    };
    for (const [platform, kind] of Object.entries(methods)) {
      const child = spawn(process.execPath, ["main.mjs", platform], {
        cwd: import.meta.dirname,
      });
      try {
        const lines = createInterface({ input: child.stdout })[
          Symbol.asyncIterator
        ]();
        const first = JSON.parse((await lines.next()).value);
        if (platform === "imessage" && process.platform !== "darwin") {
          assert.equal(first.data, "unsupported");
          continue;
        }
        assert.equal(first.kind, "guide", platform);
        assert.equal(first.data.method.kind, kind, platform);
        if (kind === "qr" && platform !== "wechat")
          assert.ok(first.data.manual.length);
        if (platform === "imessage")
          assert.ok(first.data.actions.includes("open_messages"));
        if (platform === "qq") {
          assert.deepEqual(first.data.method.fields.map(field => [field.key, field.secret]),
            [["appId", false], ["appSecret", true]]);
        }
        if (platform === "telegram") {
          child.stdin.write(
            JSON.stringify({
              kind: "start",
              data: { agent: "demo", fields: { token: "invalid" } },
            }) + "\n",
          );
          assert.deepEqual(JSON.parse((await lines.next()).value), {
            kind: "failed",
            data: "invalid_credentials",
          });
        }
      } finally {
        child.kill();
      }
    }
  },
);

test("an approval gates readiness and saved credentials resume without a second scan", async () => {
  let stream;
  const bot = { id: "test" };
  const events = [];
  const adapter = {
    platform: "feishu",
    async *onboard() {
      yield {
        kind: "qr_ready",
        qrContent: "demo",
        expiresAt: Date.now() + 10000,
      };
      yield { kind: "scanned" };
      yield {
        kind: "succeeded",
        pendingApproval: true,
        credentials: { appId: "client" },
        ownerId: "user",
        bot,
      };
    },
    async connect(_, sink) {
      stream = sink;
      sink.onState({ kind: "awaiting_approval" });
      return { bot, capabilities: () => ({ maxTextLength: 100 }) };
    },
  };
  const open = () =>
    session(adapter, (kind, data) => events.push({ kind, data }));
  await open().command({ kind: "start", data: { agent: "demo" } });
  assert.ok(!events.some((e) => e.kind === "ready"));
  stream.onState({ kind: "connected" });
  assert.equal(events.at(-1).data, "user");
  const saved = events.find((e) => e.kind === "save").data;
  events.length = 0;
  await open().command({ kind: "start", data: { saved } });
  stream.onState({ kind: "connected" });
  assert.equal(events.filter((e) => e.kind === "ready").length, 1);
  assert.ok(!events.some((e) => e.data?.kind === "qr_ready"));
});

test(
  "Telegram claim, group topic and reply through the pinned transport",
  { timeout: 5000 },
  async () => {
    const { telegramChannel } =
      await import("./adapters/src/channels/telegram/telegram.ts");
    const batch = Promise.withResolvers();
    const inbound = Promise.withResolvers();
    const edits = [];
    let document;
    let sent,
      polled = false,
      claim;
    const adapter = telegramChannel({
      fetch: async (url, options) => {
        const ok = (result) => Response.json({ ok: true, result });
        if (url.endsWith("/getMe"))
          return ok({
            id: 42,
            is_bot: true,
            first_name: "Ada",
            username: "adabot",
          });
        if (url.endsWith("/sendMessage")) {
          sent = JSON.parse(options.body);
          return ok({ message_id: 11 });
        }
        if (url.endsWith("/sendDocument")) {
          document = options.body;
          return ok({ message_id: 12 });
        }
        if (url.endsWith("/editMessageText")) {
          edits.push(JSON.parse(options.body));
          return ok({ message_id: 11 });
        }
        if (!url.endsWith("/getUpdates")) throw Error();
        if (!polled) {
          polled = true;
          return ok(await batch.promise);
        }
        return new Promise((_, reject) =>
          options.signal.addEventListener("abort", () => reject(Error()), {
            once: true,
          }),
        );
      },
    });
    const connection = session(adapter, (kind, data) => {
      if (kind === "claim") claim = data.code;
      if (kind === "message") inbound.resolve(data);
    });
    try {
      await connection.command({
        kind: "start",
        data: { agent: "test", fields: { token: "42:abcdefghijklmnopqrst" } },
      });
      assert.ok(claim);
      const from = { id: 7, is_bot: false, first_name: "Eve" };
      const direct = {
        date: 1,
        from,
        chat: { type: "private", id: 7 },
        text: claim,
      };
      const topic = {
        date: 2,
        from,
        chat: { type: "supergroup", id: -42 },
        message_thread_id: 3,
        is_topic_message: true,
        text: "@adabot hello",
        entities: [{ type: "mention", offset: 0, length: 7 }],
      };
      const updates = [
        {
          ...direct,
          from: { ...from, id: 8 },
          forward_origin: { type: "user" },
        },
        direct,
        topic,
      ];
      batch.resolve(
        updates.map((message, i) => ({
          update_id: i + 1,
          message: { ...message, message_id: i + 1 },
        })),
      );
      const message = await inbound.promise;
      assert.equal(message.user, "7");
      await connection.command({
        kind: "send",
        data: { chat: message.chat, text: "hi", replyTo: message.id },
      });
      assert.equal(String(sent.chat_id), "-42");
      assert.equal(Number(sent.message_thread_id), 3);
      assert.equal(sent.reply_parameters.message_id, 3);
      const reply = { chat: message.chat, replyTo: message.id };
      await connection.command({
        kind: "send",
        data: {
          ...reply,
          text: "report",
          files: [{ name: "sample.txt", path: import.meta.filename }],
        },
      });
      assert.equal(document.get("chat_id"), "-42");
      assert.equal(document.get("message_thread_id"), "3");
      assert.equal(document.get("document").name, "sample.txt");
      await connection.command({
        kind: "send",
        data: { ...reply, initial: "working", text: "done" },
      });
      assert.equal(sent.text, "working");
      assert.equal(Number(sent.message_thread_id), 3);
      await connection.command({ kind: "edit", data: "almost" });
      await connection.command({ kind: "edit", data: null });
      assert.deepEqual(
        edits.map((e) => [String(e.chat_id), e.message_id, e.text]),
        [["-42", 11, "almost"], ["-42", 11, "done"]],
      );
    } finally {
      await connection.close();
    }
  },
);

test("local answers deliver attachment bytes without a temporary path", async () => {
  const { localChannel } = await import("./adapters/src/channels/local/local.ts");
  const { mkdtemp, writeFile, rm } = await import("node:fs/promises");
  const { join } = await import("node:path");
  const { tmpdir } = await import("node:os");
  const root = await mkdtemp(join(tmpdir(), "local-answer-"));
  const path = join(root, "sample.bin");
  let answer;
  const connection = session(localChannel(), (kind, data) => {
    if (kind === "answer") answer = data;
  });
  try {
    await writeFile(path, Buffer.from([0, 1, 2]));
    await connection.command({ kind: "start", data: { agent: "test" } });
    await connection.command({
      kind: "send",
      data: {
        chat: { kind: "dm", platformId: "owner" },
        text: "",
        files: [{ name: "sample.bin", path }],
      },
    });
    assert.deepEqual(answer.files, [{ name: "sample.bin", base64: "AAEC" }]);
  } finally {
    await connection.close();
    await rm(root, { recursive: true });
  }
});
