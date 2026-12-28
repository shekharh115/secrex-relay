const http = require("http");
const { WebSocketServer } = require("ws");
const { initializeApp, cert } = require("firebase-admin/app");
const { getMessaging } = require("firebase-admin/messaging");

const PORT = process.env.PORT || 8080;
const MAX_PAYLOAD_BYTES = 64 * 1024;
const WAKE_COOLDOWN_MS = 5000;

// Initialize Firebase Admin for silent data-only wake-up pings (zero DB, zero logs)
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
} else {
  console.log("FCM wake-up relay disabled (FIREBASE_SERVICE_ACCOUNT_JSON not set)");
}

// Strictly RAM-only maps: zero database, zero message/IP logging
const rooms = new Map();       // Map<roomHash, Set<WebSocket>>
const wakeCooldown = new Map(); // Map<tokenHashPrefix, lastTimestamp>

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("ok");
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
    if (client.readyState === 1) {
      client.send(packet);
    }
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
    // High-priority data-only push: carries ONLY the hashed channel ID (zero readable metadata)
    await getMessaging().send({
      token,
      data: {
        type: "PING",
        ch: channelHash
      },
      android: {
        priority: "high",
        ttl: 60000
      }
    });
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok: true }));
    }
  } catch (err) {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok: false, err: "Peer unreachable or token expired" }));
    }
  }
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.roomHash = null;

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
      if (!rooms.has(msg.r)) {
        rooms.set(msg.r, new Set());
      }
      rooms.get(msg.r).add(ws);
      broadcastCount(msg.r);
      return;
    }

    if (msg.t === "RELAY" && typeof msg.d === "string" && ws.roomHash) {
      const peers = rooms.get(ws.roomHash);
      if (!peers) return;
      const forward = JSON.stringify({ t: "RELAY", d: msg.d });
      for (const client of peers) {
        if (client !== ws && client.readyState === 1) {
          client.send(forward);
        }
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

const heartbeat = setInterval(() => {
  const cutoff = Date.now() - 60000;
  for (const [key, ts] of wakeCooldown.entries()) {
    if (ts < cutoff) wakeCooldown.delete(key);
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
  console.log(`Secrex blind relay listening on port ${PORT}`);
});