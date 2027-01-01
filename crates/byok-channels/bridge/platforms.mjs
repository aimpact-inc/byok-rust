export const platforms = [
  "wechat", "wecom", "feishu", "dingtalk", "qq",
  "slack", "discord", "telegram", "imessage", "local",
];
export const supported = (id) =>
  platforms.includes(id) && (id !== "imessage" || process.platform === "darwin");
