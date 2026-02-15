import http from "http";
import fs from "fs";
import path from "path";
import { WebSocketServer } from "ws";
import { fileURLToPath } from "url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = process.env.PORT || 8080;

// --- Basic static file server for /public ---
const server = http.createServer((req, res) => {
  const urlPath = req.url === "/" ? "/index.html" : req.url;
  const filePath = path.join(__dirname, "public", urlPath);

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      res.end("Not found");
      return;
    }
    const ext = path.extname(filePath);
    const contentType =
      ext === ".html" ? "text/html" :
      ext === ".js" ? "text/javascript" :
      ext === ".css" ? "text/css" :
      "application/octet-stream";

    res.writeHead(200, { "Content-Type": contentType });
    res.end(data);
  });
});

// --- WebSocket signaling server ---
const wss = new WebSocketServer({ server });

// roomId -> Set<ws>
const rooms = new Map();

function safeSend(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function broadcastToRoom(roomId, obj, exceptWs = null) {
  const clients = rooms.get(roomId);
  if (!clients) return;
  for (const c of clients) {
    if (c !== exceptWs) safeSend(c, obj);
  }
}

function removeFromRoom(ws) {
  const roomId = ws.roomId;
  if (!roomId) return;

  const clients = rooms.get(roomId);
  if (!clients) return;

  clients.delete(ws);
  if (clients.size === 0) rooms.delete(roomId);

  // Notify remaining peer in the room that someone left
  broadcastToRoom(roomId, { type: "peer-left" }, null);
}

wss.on("connection", (ws) => {
  ws.roomId = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      safeSend(ws, { type: "error", message: "Invalid JSON" });
      return;
    }

    // --- Join room (enforced one-to-one) ---
    if (msg.type === "join") {
      const roomId = String(msg.roomId || "").trim();
      if (!roomId) {
        safeSend(ws, { type: "error", message: "Missing roomId" });
        return;
      }

      // If already in a room, remove first
      removeFromRoom(ws);

      const clients = rooms.get(roomId) ?? new Set();
      if (clients.size >= 2) {
        safeSend(ws, { type: "room-full", roomId });
        return;
      }

      clients.add(ws);
      rooms.set(roomId, clients);
      ws.roomId = roomId;

      safeSend(ws, { type: "joined", roomId, peers: clients.size - 1 });

      // If this join makes 2 peers, notify both so one can start offer
      if (clients.size === 2) {
        for (const c of clients) safeSend(c, { type: "ready" });
      }
      return;
    }

    // All other messages require being in a room
    if (!ws.roomId) {
      safeSend(ws, { type: "error", message: "Join a room first" });
      return;
    }

    // Relay signaling messages only within the same room
    if (
      msg.type === "offer" ||
      msg.type === "answer" ||
      msg.type === "ice-candidate"
    ) {
      broadcastToRoom(ws.roomId, msg, ws);
      return;
    }

    safeSend(ws, { type: "error", message: "Unknown message type" });
  });

  ws.on("close", () => removeFromRoom(ws));
  ws.on("error", () => removeFromRoom(ws));
});

server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
