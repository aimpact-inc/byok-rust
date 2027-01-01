import { readFile } from "node:fs/promises";
import { randomInt } from "node:crypto";
export function session(adapter, emit) {
  const { platform } = adapter;
  const abort = new AbortController();
  let active,
    code,
    claim,
    owner,
    grant,
    started = false;
  let live;
  let pending = false;
  let ready = false;
  function announce() {
    if (!active || ready || pending) return;
    ready = true;
    emit("ready", {
      bot: active.bot,
      capabilities: active.capabilities(),
      invite: adapter.inviteUrl?.(active.bot),
    });
    if (owner) emit("owner", owner);
    else {
      const value = String(randomInt(1000000)).padStart(6, "0");
      claim = { code: value, expiresAt: Date.now() + 600000, misses: 0 };
      emit("claim", {
        code: value,
        expiresAt: claim.expiresAt,
        url: adapter.claimUrl?.(active.bot, value),
      });
    }
  }
  const events = {
    onState(state) {
      if (state.kind === "awaiting_approval") pending = true;
      if (state.kind === "connected") pending = false;
      emit("state", state);
      announce();
    },
    onMembership: (change) => emit("membership", change),
    onMessage(message) {
      if (
        !ready ||
        pending ||
        message.sender.isBot ||
        message.earlier ||
        message.edited ||
        !message.text.trim()
      )
        return;
      const direct = message.chat.kind === "dm";
      if (!owner) {
        if (!claim || !direct || message.forwarded) return;
        const match = /^(?:\/start\s+)?(\d{6})$/i.exec(message.text.trim());
        if (!match) return;
        if (Date.now() >= claim.expiresAt || match[1] !== claim.code) {
          if (Date.now() >= claim.expiresAt || ++claim.misses >= 5) {
            claim = undefined;
            emit("failed", "claim_expired");
          }
          return;
        }
        claim = undefined;
        owner = message.sender.id;
        emit("save", { ...grant, ownerId: owner });
        emit("owner", owner);
        return;
      }
      if (message.sender.id !== owner || (!direct && !message.addressedToBot))
        return;
      emit("message", {
        id: message.platformId,
        chat: message.chat,
        user: message.sender.id,
        name: message.sender.name,
        text: message.text,
        forwarded: Boolean(message.forwarded),
      });
    },
  };
  async function start(input) {
    if (started) throw Error();
    started = true;

    if (platform === "local") {
      grant = { credentials: { connection: input.agent }, ownerId: "owner" };
    } else if (input.saved) {
      if (input.saved.platform !== platform) throw Error();
      grant = input.saved;
    } else {
      for await (const step of adapter.onboard(input.fields, abort.signal, {
        agentName: input.agent,
        awaitCode: () =>
          new Promise((resolve) => {
            code = resolve;
          }),
      })) {
        if (step.kind === "failed") return emit("failed", step.code);
        if (step.kind === "succeeded") {
          grant = step;
          break;
        }
        emit("progress", step);
      }
    }
    if (!grant) throw Error();
    grant = { ...grant, platform };
    owner = grant.ownerId;
    if (platform !== "local" && !input.saved) emit("save", grant);
    pending = Boolean(grant.pendingApproval);
    if (pending) emit("progress", { kind: "awaiting_approval" });
    active = await adapter.connect(grant.credentials, events);
    if (grant.bot && active.bot.id !== grant.bot.id) {
      if (
        !grant.pendingApproval ||
        platform !== "feishu" ||
        grant.bot.id !== grant.credentials.appId
      )
        throw Error();
      grant = { ...grant, bot: active.bot };
      emit("save", grant);
    }
    announce();
  }
  async function command({ kind, data }) {
    switch (kind) {
      case "start":
        return start(data);
      case "code": {
        if (!code) throw Error();
        const resolve = code;
        code = undefined;
        resolve(data);
        return;
      }
      case "setup":
        if (!adapter.setup) throw Error();
        if (data) {
          if (!adapter.setup.actions.includes(data)) throw Error();
          await adapter.setup.act(data);
        }
        return emit("setup", await adapter.setup.check());
      case "post":
        if (!active || platform !== "local") throw Error();
        adapter.post(active.bot.id, { text: data, files: [] });
        return;
      case "send": {
        if (data.initial !== undefined) {
          const { initial, chat, replyTo, text } = data;
          if (!replyTo || !initial || initial.length > active.capabilities().maxTextLength)
            return emit("sent", { kind: "failed", code: "invalid_progress" });
          const card = await active.startLive?.(chat, { initial, replyTo });
          if (!card) return emit("sent", { kind: "failed", code: "unsupported" });
          live = { card, text };
          return emit("editing", null);
        }
        const result = await active.send(data);
        if (platform === "local") {
          if (data.files) {
            const [{ name, path }] = data.files;
            data.files = [{ name, base64: await readFile(path, "base64") }];
          }
          emit("answer", data);
        }
        return emit("sent", result);
      }
      case "edit": {
        const { card, text } = live;
        if (data !== null && data && data.length <= active.capabilities().maxTextLength) {
          await card.update(data);
          return emit("editing", null);
        }
        live = undefined;
        const result = await card.finish(text);
        return emit("sent", result.kind === "sent" ? result : { kind: "uncertain" });
      }
      default:
        throw Error();
    }
  }
  emit("guide", {
    method: adapter.onboarding,
    manual: adapter.manualFields,
    url: adapter.manualSetupUrl,
    actions: adapter.setup?.actions,
    builtin: adapter.builtin,
  });
  return {
    command,
    async close() {
      abort.abort();
      await active?.close();
    },
  };
}
