const fs = require("fs");
const fca = require("ws3-fca");

const login =
  typeof fca === "function"
    ? fca
    : fca?.default || fca?.login;

if (!login) {
  console.error("[ERROR] Hindi mahanap ang login function sa ws3-fca.");
  process.exit(1);
}

const config = {
  reaction: process.env.REACTION || "😆",
  delayMs: Number(process.env.DELAY_MS) || 500,
  maxSeenCache: 500,
  minIntervalMs: 300
};

let lastReactAt = 0;
const seenMessages = new Set();

let appState;
try {
  let raw = fs.readFileSync("./appstate.json", "utf8").trim();
  if (!raw.startsWith("[") && !raw.startsWith("{")) {
    raw = decodeURIComponent(raw);
  }
  appState = JSON.parse(raw);
} catch (err) {
  console.error("[ERROR] Hindi mabasa ang ./appstate.json:", err.message);
  process.exit(1);
}

function markSeen(mid) {
  if (!mid) return false;
  const key = String(mid);
  if (seenMessages.has(key)) return true;
  seenMessages.add(key);
  if (seenMessages.size > config.maxSeenCache) {
    const oldest = seenMessages.values().next().value;
    seenMessages.delete(oldest);
  }
  return false;
}

process.on("SIGINT", () => {
  console.log("\n[SHUTDOWN] Tinatapos ang script...");
  process.exit(0);
});

process.on("SIGTERM", () => {
  console.log("\n[SHUTDOWN] Natanggap ang SIGTERM, nagsasara...");
  process.exit(0);
});

login({ appState }, (err, api) => {
  if (err) {
    console.error("[LOGIN FAILED]:", err);
    process.exit(1);
  }

  const myUserId = String(api.getCurrentUserID());
  console.log(`[ONLINE] User ID: ${myUserId}`);
  console.log(`[ACTIVE] Self-react (${config.reaction}) ON sa GC at PM (may HTTP fallback).`);

  api.setOptions({
    listenEvents: true,
    selfListen: true,
    logLevel: "silent"
  });

  function reactHttpFallback(msgId) {
    if (typeof api.setMessageReaction !== "function") {
      console.error("[HTTP REACT ERR]: Walang setMessageReaction function.");
      return;
    }
    api.setMessageReaction(
      config.reaction,
      msgId,
      (e) => {
        if (e) {
          console.error("[HTTP REACT ERR]:", e);
        } else {
          console.log(`[HTTP REACTED] ${config.reaction} -> ${msgId}`);
        }
      },
      true
    );
  }

  function reactNow(event) {
    const now = Date.now();
    if (now - lastReactAt < config.minIntervalMs) return;
    lastReactAt = now;

    const msgId = event.messageID || event.messageId;
    const threadId = event.threadID || event.threadId;
    if (!msgId) return;

    if (typeof api.setMessageReactionMqtt === "function" && threadId) {
      api.setMessageReactionMqtt(config.reaction, msgId, threadId, (e) => {
        if (e) {
          console.error("[MQTT REACT ERR - trying HTTP fallback]:", e);
          reactHttpFallback(msgId);
        } else {
          console.log(`[MQTT REACTED] ${config.reaction} -> ${msgId}`);
        }
      });
      return;
    }

    reactHttpFallback(msgId);
  }

  api.listenMqtt((err, event) => {
    if (err) {
      console.error("[MQTT ERROR]:", err);
      return;
    }
    if (!event) return;

    const isMsg = event.type === "message" || event.type === "message_reply";
    const msgId = event.messageID || event.messageId;
    if (!isMsg || !msgId) return;

    const sender = String(event.senderID || event.author || "");
    const threadId = String(event.threadID || event.threadId || "");
    const chatType = event.isGroup ? "GC" : "PM";

    if (sender !== myUserId) return;

    if (markSeen(msgId)) return;

    console.log(
      `[SEEN ${chatType}] ${event.type} -> ${msgId} | thread: ${threadId} | isGroup: ${event.isGroup}`
    );
    setTimeout(() => reactNow(event), config.delayMs);
  });
});