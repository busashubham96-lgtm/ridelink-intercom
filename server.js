import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { WebSocketServer, WebSocket } from 'ws';

const rooms = new Map();
const tripRooms = new Map();
const placeCache = new Map();
const routeCache = new Map();
let geocodeQueue = Promise.resolve();
let lastGeocodeRequestAt = 0;
const server = createServer((req, res) => {
  const requestUrl = new URL(req.url || '/', 'http://localhost');
  if (requestUrl.pathname === '/places/search') {
    const query = (requestUrl.searchParams.get('q') || '').trim().replace(/\s+/g, ' ').slice(0, 120);
    if (query.length < 3) { res.writeHead(400, { 'content-type': 'application/json' }); res.end(JSON.stringify({ error: 'Search requires at least 3 characters' })); return; }
    const key = query.toLocaleLowerCase();
    const cached = placeCache.get(key);
    if (cached && cached.expiresAt > Date.now()) { res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'public, max-age=3600' }); res.end(JSON.stringify(cached.results)); return; }
    searchNominatim(query).then(results => {
      placeCache.set(key, { results, expiresAt: Date.now() + 6 * 60 * 60 * 1000 });
      if (placeCache.size > 500) placeCache.delete(placeCache.keys().next().value);
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'public, max-age=3600' }); res.end(JSON.stringify(results));
    }).catch(error => {
      console.error('Place search failed:', error?.message || error);
      if (!res.headersSent) { res.writeHead(502, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }); res.end(JSON.stringify({ error: 'Place search is temporarily unavailable' })); }
    });
    return;
  }
  if (requestUrl.pathname === '/places/route') {
    const fromLat = Number(requestUrl.searchParams.get('fromLat'));
    const fromLon = Number(requestUrl.searchParams.get('fromLon'));
    const toLat = Number(requestUrl.searchParams.get('toLat'));
    const toLon = Number(requestUrl.searchParams.get('toLon'));
    const validCoordinate = (lat, lon) => Number.isFinite(lat) && Number.isFinite(lon) && Math.abs(lat) <= 90 && Math.abs(lon) <= 180;
    if (!validCoordinate(fromLat, fromLon) || !validCoordinate(toLat, toLon)) {
      res.writeHead(400, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ error: 'Valid start and destination coordinates are required' }));
      return;
    }
    const cacheKey = [fromLat, fromLon, toLat, toLon].map(value => value.toFixed(5)).join(',');
    const cached = routeCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'public, max-age=1800' });
      res.end(JSON.stringify(cached.route));
      return;
    }
    fetchDrivingRoute(fromLat, fromLon, toLat, toLon).then(route => {
      routeCache.set(cacheKey, { route, expiresAt: Date.now() + 30 * 60 * 1000 });
      if (routeCache.size > 200) routeCache.delete(routeCache.keys().next().value);
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'public, max-age=1800' });
      res.end(JSON.stringify(route));
    }).catch(error => {
      console.error('Driving route lookup failed:', error?.message || error);
      if (!res.headersSent) {
        res.writeHead(502, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
        res.end(JSON.stringify({ error: error?.message || 'Driving route service is temporarily unavailable' }));
      }
    });
    return;
  }
  if (req.url === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); return; }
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

function searchNominatim(query) {
  const task = geocodeQueue.then(async () => {
    const wait = Math.max(0, 1100 - (Date.now() - lastGeocodeRequestAt));
    if (wait > 0) await new Promise(resolve => setTimeout(resolve, wait));
    lastGeocodeRequestAt = Date.now();
    const target = new URL('https://nominatim.openstreetmap.org/search');
    target.searchParams.set('q', query);
    target.searchParams.set('format', 'jsonv2');
    target.searchParams.set('limit', '6');
    target.searchParams.set('addressdetails', '1');
    const response = await fetch(target, { headers: { 'Accept': 'application/json', 'User-Agent': 'WINGMAN/0.6.1 (Android trip planner; https://github.com/busashubham96-lgtm/ridelink-intercom)' }, signal: AbortSignal.timeout(15000) });
    if (!response.ok) throw new Error(`Nominatim HTTP ${response.status}`);
    const payload = await response.json();
    return Array.isArray(payload) ? payload.map(item => ({ display_name: item.display_name, lat: item.lat, lon: item.lon })).filter(item => item.display_name && item.lat && item.lon) : [];
  });
  geocodeQueue = task.catch(() => {});
  return task;
}

async function fetchDrivingRoute(fromLat, fromLon, toLat, toLon) {
  const target = new URL(`https://router.project-osrm.org/route/v1/driving/${fromLon},${fromLat};${toLon},${toLat}`);
  target.searchParams.set('overview', 'false');
  target.searchParams.set('alternatives', 'false');
  target.searchParams.set('steps', 'false');
  const response = await fetch(target, {
    headers: { 'Accept': 'application/json', 'User-Agent': 'WINGMAN/0.6.2 (Android trip planner; https://github.com/busashubham96-lgtm/ridelink-intercom)' },
    signal: AbortSignal.timeout(20000)
  });
  if (!response.ok) throw new Error(`Road router returned HTTP ${response.status}`);
  const payload = await response.json();
  const route = payload?.code === 'Ok' ? payload.routes?.[0] : null;
  if (!route || !Number.isFinite(route.distance) || !Number.isFinite(route.duration)) {
    throw new Error(payload?.code === 'NoRoute' ? 'No driving route found between the selected places' : 'No driving route was returned');
  }
  return { distanceKm: route.distance / 1000, durationSeconds: Math.round(route.duration) };
}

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
      if (members.size >= 4) { send(ws, { type: 'error', message: 'This trip is full (4 riders maximum)' }); ws.close(1008); return; }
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
      roomCode = msg.room;
      ws.riderName = cleanName(msg.name);
      if (peers.size >= 4) { roomCode = null; send(ws, { type: 'full', maximum: 4 }); ws.close(1008); return; }
      ws.peerId = randomUUID();
      const existingPeers = [...peers];
      peers.add(ws); rooms.set(roomCode, peers);
      for (const peer of existingPeers) send(peer, { type: 'peer_joined', peerId: ws.peerId, partnerName: ws.riderName });
      send(ws, { type: 'joined', peerId: ws.peerId, partnerName: existingPeers[0]?.riderName || '', peers: existingPeers.map(peer => ({ peerId: peer.peerId, name: peer.riderName })) });
      return;
    }
    if (!['offer', 'answer', 'ice'].includes(msg.type)) return;
    const peers = rooms.get(roomCode);
    if (peers) {
      const recipient = [...peers].find(peer => peer !== ws && peer.peerId === msg.to);
      if (recipient) send(recipient, { ...msg, from: ws.peerId, fromName: ws.riderName });
    }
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
    for (const peer of peers) send(peer, { type: 'peer_left', peerId: ws.peerId, partnerName: ws.riderName });
    if (peers.size === 0) rooms.delete(roomCode);
  });
});

const port = Number(process.env.PORT || 10000);
server.listen(port, '0.0.0.0', () => console.log(`RideLink signaling listening on ${port}`));
