const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const MAX_PAYLOAD_BYTES = 64 * 1024; // 64 KB cap per packet

// Strictly RAM-only: Map<roomHash, Set<WebSocket>>
// Zero database, zero files, zero message or IP logging.
const rooms = new Map();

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
      rooms.delete(roomHash); // Instantly wiped from RAM
    } else {
      broadcastCount(roomHash);
    }
  }
  ws.roomHash = null;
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
    }
  });

  ws.on("close", () => removeClientFromRoom(ws));
  ws.on("error", () => removeClientFromRoom(ws));
});

// Keepalive ping every 25s so mobile networks don't silently drop sockets
const heartbeat = setInterval(() => {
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
  // Intentionally prints no user or traffic details
  console.log(`Secrex blind relay listening on port ${PORT}`);
});