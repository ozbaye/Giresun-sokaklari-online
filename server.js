const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: process.env.CORS_ORIGIN || '*', methods: ['GET','POST'] },
  transports: ['websocket','polling'],
  pingInterval: 25000,
  pingTimeout: 20000,
  maxHttpBufferSize: 1e5
});

app.use(express.static(__dirname, { extensions: ['html'] }));
app.get('/health', (_req, res) => res.json({ ok: true, game: 'Giresun Sokakları Online', players: players.size }));
app.get('/rooms', (_req, res) => res.json({ rooms: [{ id: 'giresun', name: 'Giresun Sokakları', players: players.size, capacity: MAX_PLAYERS }] }));

const ROOM = 'giresun';
const MAX_PLAYERS = 32;
const players = new Map();
const chatTimes = new Map();
const updateTimes = new Map();
const rides = new Map(); // passenger socket id -> { driverId, seat }
const clean = (v, n = 80) => String(v ?? '').replace(/[<>\u0000-\u001f\u007f-\u009f]/g, '').trim().slice(0, n);
const finite = (v, lo, hi, fallback = 0) => Number.isFinite(Number(v)) ? Math.max(lo, Math.min(hi, Number(v))) : fallback;

function seatCapacity(type) {
  if (type === 'otobus') return 24;
  if (type === 'sprinter' || type === 'transit' || type === 'transit99') return 8;
  if (type === 'doblo' || type === 'berlingo') return 5;
  if (type === 'mt07' || type === 'scooter' || type === 'actros') return 1;
  return 3;
}
function sanitizePresence(p = {}) {
  const out = {};
  out.n = clean(p.n, 14) || 'Oyuncu';
  out.o = clean(p.o, 24) || 'varsayilan';
  out.x = p.x === null ? null : finite(p.x, -1600, 1600, 0);
  out.z = p.z === null ? null : finite(p.z, -400, 900, 0);
  out.w = finite(p.w, -20, 20, 0);
  out.s = finite(p.s, -60, 60, 0);
  out.t = Math.round(finite(p.t, 0, 3, 0));
  out.c = p.c == null ? null : clean(p.c, 40);
  out.v = p.v == null ? null : clean(p.v, 64);
  out.k = p.k == null ? null : Math.round(finite(p.k, 0, 0xffffff, 0));
  out.a = finite(p.a, -1.2, 1.2, 0);
  out.l = finite(p.l, -1.2, 1.2, 0);
  out.r = p.r == null ? null : Math.round(finite(p.r, 0, 80, 0));
  out.d = finite(p.d, -0.2, 0.5, 0);
  out.dt = finite(p.dt, -0.2, 0.5, 0);
  out.q = null; // Only the server may assign a passenger's driver.
  out.seat = -1;
  return out;
}
function snapshot(forId) {
  const list = [];
  for (const [id, player] of players) {
    if (id === forId) continue;
    const presence = { ...player.presence };
    const ride = rides.get(id);
    if (ride) { presence.q = ride.driverId; presence.seat = ride.seat; }
    list.push({ peer: id, kind: 'viewer', isMe: false, presence });
  }
  return list;
}
function broadcastSnapshots() {
  for (const id of players.keys()) io.to(id).emit('room:peers', snapshot(id));
}
function broadcastPresence(socket, player) {
  const presence = { ...player.presence };
  const ride = rides.get(socket.id);
  if (ride) { presence.q = ride.driverId; presence.seat = ride.seat; }
  socket.broadcast.to(ROOM).emit('presence:update', { peer: socket.id, presence });
}
function leaveRide(passengerId) {
  const ride = rides.get(passengerId);
  if (!ride) return;
  rides.delete(passengerId);
  const passenger = players.get(passengerId);
  if (passenger) { passenger.presence.q = null; passenger.presence.seat = -1; }
}
function clearDriverPassengers(driverId) {
  for (const [passengerId, ride] of rides) if (ride.driverId === driverId) leaveRide(passengerId);
}
function fail(socket, ack, message) {
  if (typeof ack === 'function') ack({ ok: false, error: message });
  socket.emit('room:error', { message });
}

io.on('connection', socket => {
  socket.on('room:join', (data = {}, ack = () => {}) => {
    if (players.size >= MAX_PLAYERS) return ack({ ok: false, error: 'Sunucu dolu. Daha sonra tekrar dene.' });
    const name = clean(data.name, 14) || 'Oyuncu';
    socket.join(ROOM);
    players.set(socket.id, { name, joinedAt: Date.now(), presence: { n: name, o: 'varsayilan', x: null, z: null, w: 0, s: 0, t: 0, c: null, k: null, a: 0, l: 0, r: null, d: 0, dt: 0, v: null, q: null, seat: -1 } });
    ack({ ok: true, peers: snapshot(socket.id), room: ROOM, capacity: MAX_PLAYERS });
    broadcastSnapshots();
  });

  socket.on('presence:update', (patch = {}, ack = () => {}) => {
    const p = players.get(socket.id);
    if (!p) return ack({ ok: false, error: 'Önce online odaya katılmalısın.' });
    const now = Date.now(), last = updateTimes.get(socket.id) || 0;
    if (now - last < 55) return ack({ ok: false, error: 'Çok sık güncelleme.' });
    updateTimes.set(socket.id, now);
    const oldCar = p.presence.c, oldVehicle = p.presence.v;
    const next = sanitizePresence({ ...p.presence, ...patch, q: null, seat: -1 });
    p.name = next.n;
    p.presence = next;
    // Sürücü araçtan inerse yolcular güvenli şekilde serbest bırakılır.
    if (oldCar && (!next.c || next.v !== oldVehicle)) clearDriverPassengers(socket.id);
    // Yolcu bilgisi sunucu tarafındaki koltuk kaydından eklenir.
    broadcastPresence(socket, p);
    ack({ ok: true });
  });

  socket.on('chat:send', (data = {}, ack = () => {}) => {
    const p = players.get(socket.id);
    if (!p) return ack({ ok: false, error: 'Online odaya bağlı değilsin.' });
    const text = clean(data.text, 80);
    if (!text) return ack({ ok: false, error: 'Mesaj boş olamaz.' });
    const now = Date.now(), last = chatTimes.get(socket.id) || 0;
    if (now - last < 900) return ack({ ok: false, error: 'Mesaj göndermek için biraz bekle.' });
    chatTimes.set(socket.id, now);
    io.to(ROOM).emit('chat:message', { peer: socket.id, name: p.name, text, at: now });
    ack({ ok: true });
  });

  socket.on('vehicle:join', (data = {}, ack = () => {}) => {
    const passenger = players.get(socket.id);
    const driverId = clean(data.driverId, 80);
    const driver = players.get(driverId);
    if (!passenger || !driver || driverId === socket.id) return ack({ ok: false, error: 'Sürücü bulunamadı.' });
    if (!driver.presence.c || driver.presence.t !== 2 || !Number.isFinite(driver.presence.x) || !Number.isFinite(driver.presence.z)) return ack({ ok: false, error: 'Bu oyuncu şu anda araç kullanmıyor.' });
    if (rides.has(socket.id)) return ack({ ok: false, error: 'Zaten bir araçta yolcusun.' });
    if (rides.has(driverId)) return ack({ ok: false, error: 'Sürücü başka bir aracın yolcusu.' });
    if ([...rides.values()].some(r => r.driverId === socket.id)) return ack({ ok: false, error: 'Önce aracındaki yolcuları indir.' });
    const capacity = seatCapacity(driver.presence.c), wanted = Math.round(finite(data.seat, 0, capacity - 1, 0));
    const used = new Set([...rides.values()].filter(r => r.driverId === driverId).map(r => r.seat));
    let seat = wanted;
    if (used.has(seat)) { seat = -1; for (let i = 0; i < capacity; i++) if (!used.has(i)) { seat = i; break; } }
    if (seat < 0 || seat >= capacity || used.size >= capacity) return ack({ ok: false, error: 'Araçta boş yolcu koltuğu kalmadı.' });
    rides.set(socket.id, { driverId, seat });
    passenger.presence.q = driverId; passenger.presence.seat = seat;
    ack({ ok: true, driverId, seat, capacity });
    broadcastSnapshots();
  });

  socket.on('vehicle:leave', (_data = {}, ack = () => {}) => {
    leaveRide(socket.id);
    if (typeof ack === 'function') ack({ ok: true });
    broadcastSnapshots();
  });

  socket.on('disconnect', () => {
    leaveRide(socket.id);
    clearDriverPassengers(socket.id);
    players.delete(socket.id);
    chatTimes.delete(socket.id); updateTimes.delete(socket.id);
    broadcastSnapshots();
  });
});

const PORT = Number(process.env.PORT || 3000);
server.listen(PORT, '0.0.0.0', () => console.log(`Giresun Sokakları Online listening on ${PORT}`));
