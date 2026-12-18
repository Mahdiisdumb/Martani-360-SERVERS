const http = require('http');
const fs = require('fs');
const path = require('path');
const { URL } = require('url');
const WebSocket = require('ws');

// A single bad socket must never take the whole relay (and every room) down.
process.on('uncaughtException', err => console.error('uncaughtException:', err && err.message));
process.on('unhandledRejection', err => console.error('unhandledRejection:', err && err.message));

const PORT = Number(process.env.PORT || 3000);
const MAX_PACKET_BYTES = 131072;
const rooms = new Map();
const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return fs.createReadStream(path.join(__dirname, 'public', 'index.html')).pipe(res);
  }
  if (req.method === 'GET' && url.pathname === '/health') return send(res, 200, { ok: true });
  if (req.method === 'GET' && url.pathname === '/api/status') return send(res, 200, statusSnapshot());
  if (req.method === 'GET' && url.pathname === '/rooms') {
    cleanupRooms();
    const queue = url.searchParams.get('queue') || 'Default';
    const version = url.searchParams.get('version') || '';
    const code = url.searchParams.get('code') || '';
    const found = [...rooms.values()].filter(r => r.queue === queue && r.version === version && r.players < r.maxPlayers && (code ? r.code === code : !r.isPrivate));
    return send(res, 200, { rooms: found.map(publicRoom) });
  }
  send(res, 404, { error: 'Not found' });
});
const wss = new WebSocket.Server({ noServer: true, maxPayload: MAX_PACKET_BYTES });
server.on('upgrade', (req, socket, head) => {
  socket.on('error', () => {});
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname !== '/game') { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req, url));
});

wss.on('connection', (ws, req, url) => {
  const role = url.searchParams.get('role');
  const roomId = url.searchParams.get('roomId');
  if (!roomId || !/^[a-zA-Z0-9_-]{8,80}$/.test(roomId)) return closeWith(ws, 1008, 'Invalid room ID');

  if (role === 'host') {
    if (rooms.has(roomId)) return closeWith(ws, 1008, 'Room ID already exists');
    const maxPlayers = clamp(Number(url.searchParams.get('maxPlayers') || 16), 2, 64);
    const room = {
      id: roomId,
      code: clean(url.searchParams.get('code') || '', 24),
      queue: clean(url.searchParams.get('queue') || 'Default', 40),
      version: clean(url.searchParams.get('version') || '', 24),
      maxPlayers,
      isPrivate: url.searchParams.get('private') === '1',
      players: 1,
      host: ws,
      clients: new Map(),
      profiles: new Map(),
      poses: new Map(),
      createdAt: Date.now(),
      lastSeen: Date.now()
    };
    rooms.set(roomId, room);
    ws.room = room; ws.role = 'host'; ws.playerId = 'host';
    ws.send(JSON.stringify({ type: 'welcome', id: 'host', roomId }));
    attachMessageHandler(ws, room, 'host');
    changed();
    return;
  }

  if (role !== 'client') return closeWith(ws, 1008, 'Invalid role');
  const room = rooms.get(roomId);
  if (!room || room.host.readyState !== WebSocket.OPEN) return closeWith(ws, 1008, 'Room is gone');
  if (room.players >= room.maxPlayers) return closeWith(ws, 1008, 'Room is full');
  const playerId = randomId();
  ws.room = room; ws.role = 'client'; ws.playerId = playerId;
  room.clients.set(playerId, ws); room.players = room.clients.size + 1; room.lastSeen = Date.now();
  ws.send(JSON.stringify({ type: 'welcome', id: playerId, roomId }));
  safeSend(room.host, { type: 'peer_joined', id: playerId });
  for (const [id, profile] of room.profiles) safeSend(ws, profile);
  for (const [id, pose] of room.poses) safeSend(ws, pose);
  safeSend(room.host, { type: 'room_count', players: room.players });
  broadcastCount(room);
  changed();

  attachMessageHandler(ws, room, playerId);
});

// Both the host and clients need a message handler. Previously only clients got one, so
// everything the host sent (its pose/profile, rebroadcasts of other players, ownership) was dropped.
function attachMessageHandler(ws, room, playerId) {
  ws.on('message', raw => {
    ws.missed = 0;
    if (!ws.room || ws.room !== room) return;
    let packet;
    try { packet = JSON.parse(raw.toString()); } catch { return; }
    if (!packet || typeof packet !== 'object' || typeof packet.type !== 'string') return;
    room.lastSeen = Date.now();
    if (ws.role === 'client') {
      packet.id = playerId;
      if (packet.type === 'profile') room.profiles.set(playerId, packet);
      if (packet.type === 'pose') room.poses.set(playerId, packet);
      safeSend(room.host, packet); // clients send to host only; host decides what to rebroadcast
    } else {
      // The host rebroadcasts other players' packets, so cache by the packet's own id.
      const id = typeof packet.id === 'string' && packet.id ? packet.id : 'host';
      if (packet.type === 'profile') room.profiles.set(id, packet);
      if (packet.type === 'pose') room.poses.set(id, packet);
      for (const client of room.clients.values()) safeSend(client, packet);
    }
  });
}

wss.on('close', () => {});

// Detect suspended or vanished clients/hosts so abandoned rooms disappear.
// Drop a socket only after 3 missed pings (~75s) and treat any traffic as proof of life,
// so a client whose main thread hitches (scene load, unfocused editor) isn't kicked.
const pingTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if ((ws.missed || 0) >= 3) { ws.terminate(); continue; }
    ws.missed = (ws.missed || 0) + 1;
    try { ws.ping(); } catch { ws.terminate(); }
  }
}, 25000);
pingTimer.unref();
wss.on('connection', ws => {
  ws.missed = 0;
  ws.on('pong', () => { ws.missed = 0; });
  // Without an 'error' listener ws throws, which used to crash the whole process (e.g. oversized packet).
  ws.on('error', err => console.warn('socket error:', err && err.message));
});
function closeWith(ws, code, reason) { try { ws.close(code, reason); } catch { ws.terminate(); } }
function safeSend(ws, value) { if (ws && ws.readyState === WebSocket.OPEN) ws.send(typeof value === 'string' ? value : JSON.stringify(value)); }
function broadcastCount(room) {
  const packet = { type: 'room_count', players: room.players };
  safeSend(room.host, packet);
  for (const client of room.clients.values()) safeSend(client, packet);
}
wss.on('connection', ws => {
  ws.on('close', () => {
    const room = ws.room;
    if (!room) return;
    if (ws.role === 'host') {
      safeSendAll(room, { type: 'host_left' });
      for (const client of room.clients.values()) { try { client.close(4001, 'Room host disconnected'); } catch {} }
      rooms.delete(room.id);
      changed();
      return;
    }
    room.clients.delete(ws.playerId);
    room.profiles.delete(ws.playerId);
    room.poses.delete(ws.playerId);
    room.players = room.clients.size + 1;
    room.lastSeen = Date.now();
    safeSend(room.host, { type: 'peer_left', id: ws.playerId });
    broadcastCount(room);
    changed();
  });
});
function safeSendAll(room, packet) { for (const client of room.clients.values()) safeSend(client, packet); }
function cleanupRooms() {
  for (const [id, room] of rooms) {
    if (!room.host || room.host.readyState !== WebSocket.OPEN) {
      safeSendAll(room, { type: 'host_left' });
      for (const client of room.clients.values()) try { client.close(4001, 'Room host disconnected'); } catch {}
      rooms.delete(id);
    }
  }
}
function publicRoom(r) { return { id: r.id, code: r.code, queue: r.queue, version: r.version, players: r.players, maxPlayers: r.maxPlayers }; }
function statusSnapshot() {
  cleanupRooms();
  const list = [...rooms.values()].map(publicRoom);
  return { onlinePlayers: list.reduce((sum, r) => sum + r.players, 0), activeRooms: list.length, rooms: list, updatedAt: new Date().toISOString() };
}
function send(res, status, body) { res.writeHead(status, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' }); res.end(JSON.stringify(body)); }
function clamp(n, min, max) { return Number.isFinite(n) ? Math.max(min, Math.min(max, Math.floor(n))) : min; }
function clean(value, max) { return String(value).replace(/[\r\n<>]/g, '').slice(0, max); }
function randomId() { return require('crypto').randomBytes(12).toString('hex'); }

// Optional Discord webhook: one status message is created, then edited on updates.
let discordMessageId = process.env.DISCORD_STATUS_MESSAGE_ID || null;
let discordTimer = null;
let discordBusy = false;
function changed() { if (!process.env.DISCORD_WEBHOOK_URL) return; clearTimeout(discordTimer); discordTimer = setTimeout(updateDiscord, 1200); }
async function updateDiscord() {
  if (discordBusy || !process.env.DISCORD_WEBHOOK_URL) return;
  discordBusy = true;
  try {
    const snapshot = statusSnapshot();
    const lines = snapshot.rooms.slice(0, 15).map(r => `• **${r.code || r.id.slice(0, 8)}** · ${r.queue} · ${r.players}/${r.maxPlayers}`);
    const dashboard = process.env.PUBLIC_URL || '';
    const content = `**Martani 360 live status**\nPlayers online: **${snapshot.onlinePlayers}**\nActive rooms: **${snapshot.activeRooms}**\n${lines.length ? lines.join('\n') : 'No active rooms right now.'}${dashboard ? `\n\n[Live dashboard](${dashboard})` : ''}`;
    const webhook = process.env.DISCORD_WEBHOOK_URL.replace(/\/$/, '');
    const url = discordMessageId ? `${webhook}/messages/${discordMessageId}` : `${webhook}?wait=true`;
    const response = await fetch(url, { method: discordMessageId ? 'PATCH' : 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ content: content.slice(0, 1900), allowed_mentions: { parse: [] } }) });
    if (!response.ok) throw new Error(`Discord returned ${response.status}: ${await response.text()}`);
    if (!discordMessageId) { const message = await response.json(); discordMessageId = message.id; console.log('Created Discord status message:', discordMessageId); }
  } catch (error) { console.error('Discord status update failed:', error.message); }
  finally { discordBusy = false; }
}
setInterval(() => { cleanupRooms(); updateDiscord(); }, 60000).unref();
server.listen(PORT, '0.0.0.0', () => { console.log(`Martani 360 Railway relay listening on ${PORT}`); changed(); });
