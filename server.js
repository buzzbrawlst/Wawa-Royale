const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling']
});
const rooms = new Map();
const PORT = process.env.PORT || 10000;
const ROOM_TTL = 6 * 60 * 60 * 1000;

app.get('/', (_req, res) => res.json({ name: 'Wawa Royale Multiplayer', status: 'online', rooms: rooms.size }));
app.get('/health', (_req, res) => res.json({ ok: true, rooms: rooms.size }));

function makeCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code;
  do { code = Array.from({ length: 5 }, () => chars[crypto.randomInt(chars.length)]).join(''); }
  while (rooms.has(code));
  return code;
}
function cleanRoom(code) {
  const room = rooms.get(code);
  if (room && (!room.players.size || Date.now() - room.updatedAt > ROOM_TTL)) rooms.delete(code);
}
function publicRoom(room) {
  return { code: room.code, mode: room.mode, players: room.players.size, seed: room.seed, map: room.map };
}
io.on('connection', socket => {
  socket.on('createRoom', ({ mode } = {}, reply = () => {}) => {
    if (socket.data.room) return reply({ ok: false, error: 'Leave your current room first.' });
    mode = mode === 'freebuild' ? 'freebuild' : '1v1';
    const code = makeCode();
    const room = { code, mode, seed: crypto.randomInt(1, 2147483647), map: null, players: new Map(), updatedAt: Date.now() };
    rooms.set(code, room);
    join(socket, room, reply);
  });
  socket.on('joinRoom', ({ code } = {}, reply = () => {}) => {
    if (socket.data.room) return reply({ ok: false, error: 'Leave your current room first.' });
    code = String(code || '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) return reply({ ok: false, error: 'Room not found.' });
    if (room.players.size >= 2) return reply({ ok: false, error: 'That room is full.' });
    join(socket, room, reply);
  });
  function join(sock, room, reply) {
    room.players.set(sock.id, { id: sock.id, name: 'Player' });
    room.updatedAt = Date.now();
    sock.join(room.code);
    sock.data.room = room.code;
    reply({ ok: true, ...publicRoom(room), playerId: sock.id, host: room.players.size === 1 });
    sock.to(room.code).emit('peerJoined', { id: sock.id, players: room.players.size });
    sock.emit('roomState', { ...publicRoom(room), peers: [...room.players.values()].filter(p => p.id !== sock.id) });
  }
  socket.on('setRoomMap', ({ map } = {}) => {
    const room = rooms.get(socket.data.room);
    if (!room || room.players.keys().next().value !== socket.id) return;
    room.map = typeof map === 'string' ? map.slice(0, 40) : null;
    room.updatedAt = Date.now();
    socket.to(room.code).emit('roomMap', { map: room.map });
  });
  const relay = ['playerState', 'buildPlaced', 'buildDamaged', 'buildDestroyed', 'buildEdited', 'playerDamage', 'combatAction', 'weaponState', 'matchSignal'];
  const eventLimits = { playerState: 1200, buildPlaced: 1000, buildDamaged: 500, buildDestroyed: 500, playerDamage: 300 };
  for (const event of relay) socket.on(event, payload => {
    const room = rooms.get(socket.data.room);
    if (!room || !room.players.has(socket.id) || !payload || typeof payload !== 'object') return;
    let bytes = 0;
    try { bytes = JSON.stringify(payload).length; } catch (_) { return; }
    if (bytes > (eventLimits[event] || 2000)) return;
    if (event === 'buildDamaged' && (!Number.isFinite(payload.amount) || payload.amount <= 0 || payload.amount > 1000)) return;
    if (event === 'playerDamage') {
      if (!Number.isFinite(payload.amount) || payload.amount <= 0 || payload.amount > 150 || typeof payload.weapon !== 'string' || payload.weapon.length > 40 || typeof payload.head !== 'boolean' || !['bullet','explosion','melee'].includes(payload.type)) return;
      const now = Date.now();
      if (!socket.data.damageWindow || now - socket.data.damageWindow.startedAt >= 1000) socket.data.damageWindow = { startedAt: now, count: 0 };
      if (++socket.data.damageWindow.count > 15) return;
    }
    if ((event === 'buildPlaced' || event === 'buildDamaged' || event === 'buildDestroyed') &&
        (!payload.build || !['wall','floor','ramp','cone'].includes(payload.build.type) ||
         !['ix','iy','iz','dir'].every(k => Number.isFinite(payload.build[k])))) return;
    room.updatedAt = Date.now();
    socket.to(room.code).emit(event, { from: socket.id, payload });
  });
  socket.on('leaveRoom', () => leave(socket));
  socket.on('disconnect', () => leave(socket));
  function leave(sock) {
    const code = sock.data.room;
    if (!code) return;
    const room = rooms.get(code);
    sock.data.room = null;
    if (!room) return;
    room.players.delete(sock.id);
    sock.to(code).emit('peerLeft', { id: sock.id, players: room.players.size });
    sock.leave(code);
    if (!room.players.size) rooms.delete(code);
    else room.updatedAt = Date.now();
  }
});
setInterval(() => { for (const code of rooms.keys()) cleanRoom(code); }, 60_000).unref();
server.listen(PORT, '0.0.0.0', () => console.log('Multiplayer server listening on', PORT));
