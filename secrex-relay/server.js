const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");
const { initializeApp, cert } = require("firebase-admin/app");
const { getMessaging } = require("firebase-admin/messaging");

const PORT = process.env.PORT || 8080;
const MAX_PAYLOAD_BYTES = 64 * 1024;
const WAKE_COOLDOWN_MS = 5000;

// 5-Minute RAM-only blind queue (zero DB, zero disk, stores only unreadable ciphertext)
const QUEUE_TTL_MS = 5 * 60 * 1000;
const MAX_QUEUE_PER_ROOM = 20;
const MAX_QUEUED_ROOMS = 500;

let fcmReady = false;
if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
  try {
    const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
    initializeApp({ credential: cert(serviceAccount) });
    fcmReady = true;
    console.log("FCM wake-up relay enabled");
  } catch (err) {
    console.error("Invalid FIREBASE_SERVICE_ACCOUNT_JSON:", err.message);
  }
}

const rooms = new Map();        // Map<roomHash, Set<WebSocket>>
const pendingQueue = new Map(); // Map<roomHash, Array<{ d, cid, ts }>>
const wakeCooldown = new Map(); // Map<tokenSuffix, lastTimestamp>

const webClientPath = path.join(__dirname, "index.html");

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("ok");
    return;
  }

  // Serve Zero-Install Secrex Web App on the same HTTPS port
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

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD_BYTES
});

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
    // Do not echo a client's own queued message back to the same device
    const isSameSender = ws.cid && item.cid && ws.cid === item.cid;
    if (isSameSender) {
      remaining.push(item);
    } else if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "RELAY", d: item.d }));
    }
  }

  if (remaining.length > 0) {
    pendingQueue.set(roomHash, remaining);
  } else {
    pendingQueue.delete(roomHash);
  }
}

function enqueueBlindPacket(roomHash, cipherData, cid) {
  if (!pendingQueue.has(roomHash)) {
    if (pendingQueue.size >= MAX_QUEUED_ROOMS) return;
    pendingQueue.set(roomHash, []);
  }
  const list = pendingQueue.get(roomHash);
  list.push({ d: cipherData, cid: cid || null, ts: Date.now() });
  if (list.length > MAX_QUEUE_PER_ROOM) {
    list.shift();
  }
}

function removeClientFromRoom(ws) {
  const roomHash = ws.roomHash;
  if (!roomHash) return;
  const peers = rooms.get(roomHash);
  if (peers) {
    peers.delete(ws);
    if (peers.size === 0) {
      rooms.delete(roomHash);
    } else {
      broadcastCount(roomHash);
    }
  }
  ws.roomHash = null;
}

async function handleWakeRequest(ws, token, channelHash) {
  if (!fcmReady) {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok: false, err: "Push not configured on server" }));
    }
    return;
  }

  const now = Date.now();
  const rateKey = token.slice(-24);
  const last = wakeCooldown.get(rateKey) || 0;
  if (now - last < WAKE_COOLDOWN_MS) {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok: false, err: "Wait a few seconds before pinging again" }));
    }
    return;
  }
  wakeCooldown.set(rateKey, now);

  try {
    await getMessaging().send({
      token,
      data: { type: "PING", ch: channelHash },
      android: { priority: "high", ttl: 60000 }
    });
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok: true }));
    }
  } catch {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok: false, err: "Peer unreachable or token expired" }));
    }
  }
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.roomHash = null;
  ws.cid = null;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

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
      // Hold encrypted packet in RAM for up to 5 min if peer hasn't opened app yet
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
      handleWakeRequest(ws, msg.token, msg.ch);
    }
  });

  ws.on("close", () => removeClientFromRoom(ws));
  ws.on("error", () => removeClientFromRoom(ws));
});

// Keepalive pings + automatic RAM purge of expired queued packets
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