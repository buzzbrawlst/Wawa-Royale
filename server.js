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

// These IDs mirror the public cosmetic catalog. The server validates every equipped
// item before it is stored or broadcast; clients never choose another player's loadout.
const COSMETICS = {
  skin: new Set(['default','ninja','raven','llama','skull','banana','knight','camo','raptor','cuddle']),
  hat: new Set(['none','beanie','cap','crown','bucket','party']),
  backbling: new Set(['none','cape','shield','pack','wings','llama']),
  pickaxe: new Set(['default','raider','reaper','candy','squeak']),
  glider: new Set(['default','umbrella','mako','dragon','sunset']),
  contrail: new Set(['none','smoke','sparkle','fire','rainbow','lightning']),
  emote: new Set(['dance','floss','robot','wave','takethel','hype','salute'])
};
const FALLBACK = { skin:'default', hat:'none', backbling:'none', pickaxe:'default', glider:'default', contrail:'none', emotes:['dance','wave',null,null] };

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
function cleanName(value) {
  return String(value || 'Player').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 18) || 'Player';
}
function cleanLoadout(input) {
  const source = input && typeof input === 'object' ? input : {};
  const out = {};
  for (const slot of ['skin','hat','backbling','pickaxe','glider','contrail']) {
    const id = source[slot];
    out[slot] = typeof id === 'string' && COSMETICS[slot].has(id) ? id : FALLBACK[slot];
  }
  const emotes = Array.isArray(source.emotes) ? source.emotes.slice(0, 4) : FALLBACK.emotes;
  out.emotes = emotes.map(id => typeof id === 'string' && COSMETICS.emote.has(id) ? id : null);
  while (out.emotes.length < 4) out.emotes.push(null);
  return out;
}
function publicPlayer(player) {
  return { id: player.id, name: player.name, loadout: player.loadout, team: player.team };
}
function publicRoom(room) {
  return {
    code: room.code, mode: room.mode, players: room.players.size,
    seed: room.seed, map: room.map, started: room.started,
    hostId: room.hostId, members: [...room.players.values()].map(publicPlayer)
  };
}
function sendRoomState(sock, room) {
  sock.emit('roomState', {
    ...publicRoom(room),
    peers: [...room.players.values()].filter(p => p.id !== sock.id).map(publicPlayer)
  });
}
io.on('connection', socket => {
  socket.on('createRoom', ({ mode, name, loadout } = {}, reply = () => {}) => {
    if (socket.data.room) return reply({ ok: false, error: 'Leave your current room first.' });
    mode = ['freebuild','duos'].includes(mode) ? mode : '1v1';
    const code = makeCode();
    const room = {
      code, mode, seed: crypto.randomInt(1, 2147483647), map: null,
      players: new Map(), hostId: socket.id, started: false, updatedAt: Date.now()
    };
    rooms.set(code, room);
    join(socket, room, reply, { name, loadout });
  });
  socket.on('joinRoom', ({ code, name, loadout } = {}, reply = () => {}) => {
    if (socket.data.room) return reply({ ok: false, error: 'Leave your current room first.' });
    code = String(code || '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) return reply({ ok: false, error: 'Room not found.' });
    if (room.started) return reply({ ok: false, error: 'That match has already started.' });
    if (room.players.size >= 2) return reply({ ok: false, error: 'That room is full.' });
    join(socket, room, reply, { name, loadout });
  });
  function join(sock, room, reply, profile = {}) {
    const player = {
      id: sock.id, name: cleanName(profile.name),
      loadout: cleanLoadout(profile.loadout),
      team: room.mode === 'duos' ? 'A' : null
    };
    room.players.set(sock.id, player);
    room.updatedAt = Date.now();
    sock.join(room.code);
    sock.data.room = room.code;
    reply({ ok: true, ...publicRoom(room), playerId: sock.id, host: room.hostId === sock.id });
    sock.to(room.code).emit('peerJoined', { id: sock.id, player: publicPlayer(player), players: room.players.size });
    sendRoomState(sock, room);
  }
  socket.on('setCosmetics', loadout => {
    const room = rooms.get(socket.data.room);
    const player = room && room.players.get(socket.id);
    if (!room || !player) return;
    player.loadout = cleanLoadout(loadout);
    room.updatedAt = Date.now();
    socket.to(room.code).emit('playerCosmetics', { id: socket.id, loadout: player.loadout });
  });
  socket.on('setPlayerName', name => {
    const room = rooms.get(socket.data.room);
    const player = room && room.players.get(socket.id);
    if (!room || !player) return;
    player.name = cleanName(name);
    socket.to(room.code).emit('playerProfile', { id: socket.id, name: player.name });
  });
  socket.on('startMatch', (_data = {}, reply = () => {}) => {
    const room = rooms.get(socket.data.room);
    if (!room || room.mode !== 'duos') return reply({ ok: false, error: 'This room is not a Duos party.' });
    if (room.hostId !== socket.id) return reply({ ok: false, error: 'Only the party leader can start the match.' });
    if (room.players.size !== 2) return reply({ ok: false, error: 'Waiting for your teammate to join.' });
    room.started = true;
    room.updatedAt = Date.now();
    io.to(room.code).emit('matchStarted', { mode: 'duos', seed: room.seed });
    reply({ ok: true });
  });
  socket.on('setRoomMap', ({ map } = {}) => {
    const room = rooms.get(socket.data.room);
    if (!room || room.hostId !== socket.id) return;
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
    else {
      if (room.hostId === sock.id) room.hostId = room.players.keys().next().value;
      room.updatedAt = Date.now();
      io.to(code).emit('roomState', publicRoom(room));
    }
  }
});
setInterval(() => { for (const code of rooms.keys()) cleanRoom(code); }, 60_000).unref();
server.listen(PORT, '0.0.0.0', () => console.log('Multiplayer server listening on', PORT));
