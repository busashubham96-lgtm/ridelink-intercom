import { createServer } from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';

const rooms = new Map();
const server = createServer((req, res) => {
  if (req.url === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); return; }
  res.writeHead(404); res.end('not found');
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

function send(ws, data) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); }
wss.on('connection', (ws) => {
  let roomCode = null;
  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { send(ws, { type: 'error', message: 'Invalid message' }); return; }
    if (!roomCode) {
      if (msg.type !== 'join' || typeof msg.room !== 'string' || !/^[A-Z0-9]{6,12}$/.test(msg.room)) {
        send(ws, { type: 'error', message: 'Use a 6–12 character room code' }); ws.close(1008); return;
      }
      const peers = rooms.get(msg.room) || new Set();
      if (peers.size >= 2) { send(ws, { type: 'full' }); ws.close(1008); return; }
      roomCode = msg.room;
      if (peers.size === 1) for (const peer of peers) send(peer, { type: 'peer_joined' });
      peers.add(ws); rooms.set(roomCode, peers);
      send(ws, { type: 'joined' });
      return;
    }
    if (!['offer', 'answer', 'ice'].includes(msg.type)) return;
    const peers = rooms.get(roomCode);
    if (peers) for (const peer of peers) if (peer !== ws) send(peer, msg);
  });
  ws.on('close', () => {
    if (!roomCode) return;
    const peers = rooms.get(roomCode);
    if (!peers) return;
    peers.delete(ws);
    for (const peer of peers) send(peer, { type: 'peer_left' });
    if (peers.size === 0) rooms.delete(roomCode);
  });
});

const port = Number(process.env.PORT || 10000);
server.listen(port, '0.0.0.0', () => console.log(`RideLink signaling listening on ${port}`));
