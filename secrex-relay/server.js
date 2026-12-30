const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");
const { initializeApp, cert } = require("firebase-admin/app");
const { getMessaging } = require("firebase-admin/messaging");

const PORT = process.env.PORT || 8080;
const MAX_PAYLOAD_BYTES = 64 * 1024;
const WAKE_COOLDOWN_MS = 8000;

// 6-Hour RAM-only blind queue (zero DB, zero disk, stores only unreadable ciphertext)
const QUEUE_TTL_MS = 6 * 60 * 60 * 1000;
const MAX_QUEUE_PER_ROOM = 30;
const MAX_QUEUED_ROOMS = 500;

let fcmReady = false;
if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
  try {
    const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
    initializeApp({ credential: cert(serviceAccount) });
    fcmReady = true;
    console.log("FCM wake-up & call relay enabled");
  } catch (err) {
    console.error("Invalid FIREBASE_SERVICE_ACCOUNT_JSON:", err.message);
  }
}

const rooms = new Map();
const pendingQueue = new Map();
const wakeCooldown = new Map();
const webClientPath = path.join(__dirname, "index.html");

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("ok");
    return;
  }

  if (req.method === "GET" && (req.url === "/" || req.url.startsWith("/?"))) {
    fs.readFile(webClientPath, "utf8", (err, html) => {
      if (err) {
        res.writeHead(200, { "Content-Type": "text/plain" });
        res.end("ok");
        return;
      }
      res.writeHead(200, {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store, no-cache, must-revalidate",
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff"
      });
      res.end(html);
    });
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not found");
});

const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD_BYTES });

function broadcastCount(roomHash) {
  const peers = rooms.get(roomHash);
  if (!peers) return;
  const packet = JSON.stringify({ t: "COUNT", n: peers.size });
  for (const client of peers) {
    if (client.readyState === 1) client.send(packet);
  }
}

function flushQueueForClient(ws, roomHash) {
  const queued = pendingQueue.get(roomHash);
  if (!queued || queued.length === 0) return;

  const now = Date.now();
  const remaining = [];

  for (const item of queued) {
    if (now - item.ts > QUEUE_TTL_MS) continue;
    const isSameSender = ws.cid && item.cid && ws.cid === item.cid;
    if (isSameSender) {
      remaining.push(item);
    } else if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "RELAY", d: item.d }));
    }
  }

  if (remaining.length > 0) pendingQueue.set(roomHash, remaining);
  else pendingQueue.delete(roomHash);
}

function enqueueBlindPacket(roomHash, cipherData, cid) {
  if (!pendingQueue.has(roomHash)) {
    if (pendingQueue.size >= MAX_QUEUED_ROOMS) return;
    pendingQueue.set(roomHash, []);
  }
  const list = pendingQueue.get(roomHash);
  list.push({ d: cipherData, cid: cid || null, ts: Date.now() });
  if (list.length > MAX_QUEUE_PER_ROOM) list.shift();
}

function removeClientFromRoom(ws) {
  const roomHash = ws.roomHash;
  if (!roomHash) return;
  const peers = rooms.get(roomHash);
  if (peers) {
    peers.delete(ws);
    if (peers.size === 0) rooms.delete(roomHash);
    else broadcastCount(roomHash);
  }
  ws.roomHash = null;
}

async function handleWakeRequest(ws, token, channelHash, silent) {
  const sendResult = (ok, err) => {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok, silent: !!silent, err: err || "" }));
    }
  };

  if (!fcmReady) return sendResult(false, "Push not configured on server");

  const now = Date.now();
  const rateKey = token.slice(-24);
  const last = wakeCooldown.get(rateKey) || 0;
  if (now - last < WAKE_COOLDOWN_MS) {
    return sendResult(false, "Wait a few seconds before nudging again");
  }
  wakeCooldown.set(rateKey, now);

  try {
    await getMessaging().send({
      token,
      notification: {
        title: "Secrex",
        body: "New encrypted activity — tap to open"
      },
      data: { type: "PING", ch: channelHash },
      android: {
        priority: "high",
        ttl: 60000,
        notification: {
          channelId: "secrex_direct_ping",
          priority: "max",
          defaultSound: true,
          defaultVibrateTimings: true
        }
      }
    });
    sendResult(true);
  } catch {
    sendResult(false, "Peer unreachable or token expired");
  }
}

async function handleCallWakeRequest(ws, token, channelHash, callerName) {
  const sendResult = (ok, err) => {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "CALL_WAKE_RESULT", ok, err: err || "" }));
    }
  };

  if (!fcmReady) return sendResult(false, "Push not configured on server");

  const now = Date.now();
  const rateKey = "call:" + token.slice(-24);
  const last = wakeCooldown.get(rateKey) || 0;
  if (now - last < 5000) return sendResult(true);
  wakeCooldown.set(rateKey, now);

  // High-priority data-only FCM push wakes SecrexMessagingService for full-screen ringing
  try {
    await getMessaging().send({
      token,
      data: {
        type: "INCOMING_CALL",
        ch: channelHash,
        caller: String(callerName || "Secrex Contact").slice(0, 24)
      },
      android: {
        priority: "high",
        ttl: 45000
      }
    });
    sendResult(true);
  } catch {
    sendResult(false, "Peer unreachable or token expired");
  }
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.roomHash = null;
  ws.cid = null;

  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString("utf8")); } catch { return; }

    if (msg.t === "JOIN" && typeof msg.r === "string" && msg.r.length === 64) {
      removeClientFromRoom(ws);
      ws.roomHash = msg.r;
      ws.cid = typeof msg.cid === "string" ? msg.cid.slice(0, 64) : null;
      if (!rooms.has(msg.r)) rooms.set(msg.r, new Set());
      rooms.get(msg.r).add(ws);
      broadcastCount(msg.r);
      flushQueueForClient(ws, msg.r);
      return;
    }

    if (msg.t === "RELAY" && typeof msg.d === "string" && ws.roomHash) {
      const peers = rooms.get(ws.roomHash);
      if (!peers) return;
      const forward = JSON.stringify({ t: "RELAY", d: msg.d });
      let delivered = 0;
      for (const client of peers) {
        if (client !== ws && client.readyState === 1) {
          client.send(forward);
          delivered++;
        }
      }
      if (delivered === 0 && msg.noQueue !== true) {
        enqueueBlindPacket(ws.roomHash, msg.d, ws.cid);
      }
      return;
    }

    if (
      msg.t === "WAKE" &&
      typeof msg.token === "string" &&
      msg.token.length >= 20 &&
      typeof msg.ch === "string" &&
      msg.ch.length === 64
    ) {
      handleWakeRequest(ws, msg.token, msg.ch, msg.silent === true);
      return;
    }

    if (
      msg.t === "CALL_WAKE" &&
      typeof msg.token === "string" &&
      msg.token.length >= 20 &&
      typeof msg.ch === "string" &&
      msg.ch.length === 64
    ) {
      handleCallWakeRequest(ws, msg.token, msg.ch, msg.caller);
    }
  });

  ws.on("close", () => removeClientFromRoom(ws));
  ws.on("error", () => removeClientFromRoom(ws));
});

const heartbeat = setInterval(() => {
  const now = Date.now();
  for (const [key, ts] of wakeCooldown.entries()) {
    if (now - ts > 60000) wakeCooldown.delete(key);
  }
  for (const [roomHash, list] of pendingQueue.entries()) {
    const fresh = list.filter((item) => now - item.ts <= QUEUE_TTL_MS);
    if (fresh.length === 0) pendingQueue.delete(roomHash);
    else pendingQueue.set(roomHash, fresh);
  }
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      removeClientFromRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`Secrex blind relay + web app listening on port ${PORT}`);
});