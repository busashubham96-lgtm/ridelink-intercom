import { createServer } from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';

const rooms = new Map();
const tripRooms = new Map();
const server = createServer((req, res) => {
  if (req.url?.split('?')[0] === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); return; }
  if (req.url?.split('?')[0] === '/updates/latest.json') {
    const versionCode = Number.parseInt(process.env.WINGMAN_UPDATE_VERSION_CODE || '0', 10);
    const versionName = process.env.WINGMAN_UPDATE_VERSION_NAME || '';
    const apkUrl = process.env.WINGMAN_UPDATE_APK_URL || '';
    const notes = process.env.WINGMAN_UPDATE_NOTES || '';
    if (!Number.isFinite(versionCode) || versionCode < 1 || !versionName || !apkUrl.startsWith('https://')) {
      res.writeHead(503, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ error: 'Update release is not configured' }));
      return;
    }
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    res.end(JSON.stringify({ versionCode, versionName, apkUrl, notes }));
    return;
  }
  res.writeHead(404); res.end('not found');
});
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

function send(ws, data) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); }
function cleanName(value) {
  if (typeof value !== 'string') return 'Rider';
  const name = value.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 24);
  return name || 'Rider';
}
wss.on('connection', (ws) => {
  let roomCode = null;
  let tripCode = null;
  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { send(ws, { type: 'error', message: 'Invalid message' }); return; }
    if (!roomCode && !tripCode && msg.type === 'join_trip') {
      if (typeof msg.room !== 'string' || !/^[A-Z0-9]{6,12}$/.test(msg.room)) {
        send(ws, { type: 'error', message: 'Use a valid trip link' }); ws.close(1008); return;
      }
      tripCode = msg.room;
      ws.riderName = cleanName(msg.name);
      const members = tripRooms.get(tripCode) || new Set();
      if (members.size >= 2) { send(ws, { type: 'error', message: 'This trip is full (2 riders maximum)' }); ws.close(1008); return; }
      members.add(ws); tripRooms.set(tripCode, members);
      for (const peer of members) if (peer !== ws) send(peer, { type: 'trip_member_joined', name: ws.riderName, members: [...members].map(item => item.riderName) });
      send(ws, { type: 'trip_joined', members: [...members].map(peer => peer.riderName) });
      return;
    }
    if (tripCode) {
      if (msg.type === 'trip_event') {
        const members = tripRooms.get(tripCode);
        if (members) for (const peer of members) if (peer !== ws) send(peer, { type: 'trip_event', event: msg.event });
      }
      return;
    }
    if (!roomCode) {
      if (msg.type !== 'join' || typeof msg.room !== 'string' || !/^[A-Z0-9]{6,12}$/.test(msg.room)) {
        send(ws, { type: 'error', message: 'Use a 6–12 character room code' }); ws.close(1008); return;
      }
      const peers = rooms.get(msg.room) || new Set();
      if (peers.size >= 2) { send(ws, { type: 'full' }); ws.close(1008); return; }
      roomCode = msg.room;
      ws.riderName = cleanName(msg.name);
      const existingPeer = peers.size === 1 ? [...peers][0] : null;
      if (existingPeer) send(existingPeer, { type: 'peer_joined', partnerName: ws.riderName });
      peers.add(ws); rooms.set(roomCode, peers);
      send(ws, { type: 'joined', partnerName: existingPeer?.riderName || '' });
      return;
    }
    if (!['offer', 'answer', 'ice'].includes(msg.type)) return;
    const peers = rooms.get(roomCode);
    if (peers) for (const peer of peers) if (peer !== ws) send(peer, msg);
  });
  ws.on('close', () => {
    if (tripCode) {
      const members = tripRooms.get(tripCode);
      if (!members) return;
      members.delete(ws);
      const remaining = [...members].map(peer => peer.riderName);
      for (const peer of members) send(peer, { type: 'trip_member_left', name: ws.riderName, members: remaining });
      if (members.size === 0) tripRooms.delete(tripCode);
      return;
    }
    if (!roomCode) return;
    const peers = rooms.get(roomCode);
    if (!peers) return;
    peers.delete(ws);
    for (const peer of peers) send(peer, { type: 'peer_left' });
    if (peers.size === 0) rooms.delete(roomCode);
  });
});

const port = Number(process.env.PORT || 10000);
server.listen(port, '0.0.0.0', () => console.log('RideLink signaling listening on ' + port));
