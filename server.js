'use strict';
// Vanguard Team Speak - relay server (fasa 1: bilik + kedudukan rider). Tanpa dependency luar.
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = parseInt(process.env.PORT || '8080', 10);
const HOST = process.env.HOST || '0.0.0.0';          // 127.0.0.1 bila di belakang Caddy
const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/+$/, '');   // cth. https://vanguard.duckdns.org
const MAX_MEMBERS = 100;          // maksimum orang dalam satu bilik
const MAX_ADMINS = 15;            // maksimum admin dalam satu bilik
const MAX_ROOMS = 500;
const MAX_AUDIO = 640;           // bait maksimum satu bingkai audio (u-law 8 kHz)
const MAX_CHAT = 500;            // aksara maksimum satu mesej chat
const MEMBER_TTL_MS = parseFloat(process.env.MEMBER_TTL_DAYS || '60') * 86400000; // ahli offline lebih lama dari ini dibuang
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'rooms.json');
const POS_STALE_MS = 60 * 1000;
const MAX_PAYLOAD = 256 * 1024;
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const rooms = new Map();

// ---------------- Simpanan kekal (bilik & ahli kekal walaupun server dimulakan semula) ----------------
let saveTimer = null;
function markDirty() { if (saveTimer) return; saveTimer = setTimeout(() => { saveTimer = null; saveNow(); }, 1500); }
function saveNow() {
  try {
    const now = Date.now(), out = [];
    for (const r of rooms.values()) {
      out.push({ name: r.name || '', code: r.code, pin: r.pin, createdAt: r.createdAt,
        members: [...r.members.values()].map((m) => ({ id: m.id, token: m.token, name: m.name, admin: m.admin, joinedAt: m.joinedAt, seen: m.conn ? now : (m.offlineAt || now) })) });
    }
    fs.mkdirSync(DATA_DIR, { recursive: true });
    const tmp = DATA_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ v: 1, rooms: out }));
    fs.renameSync(tmp, DATA_FILE);
  } catch (e) { console.log('Gagal simpan: ' + e.message); }
}
function loadRooms() {
  try {
    const j = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    for (const r of j.rooms || []) {
      const room = { name: r.name || '', code: r.code, pin: r.pin || '', members: new Map(), createdAt: r.createdAt || Date.now() };
      for (const m of r.members || []) {
        room.members.set(m.id, { id: m.id, token: m.token, name: m.name, admin: !!m.admin, joinedAt: m.joinedAt || Date.now(),
          conn: null, offlineAt: m.seen || Date.now(), lat: 0, lon: 0, brg: -1, spd: 0, posAt: 0 });
      }
      if (room.members.size) rooms.set(room.code, room);
    }
    console.log('Dimuat ' + rooms.size + ' bilik dari ' + DATA_FILE);
  } catch (e) { if (e.code !== 'ENOENT') console.log('Gagal muat: ' + e.message); }
}

// ---------------- WebSocket (RFC 6455) minimum ----------------
function frame(opcode, payload) {
  const len = payload.length;
  let h;
  if (len < 126) h = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | opcode; h[1] = 126; h.writeUInt16BE(len, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | opcode; h[1] = 127; h.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([h, payload]);
}

class Conn {
  constructor(socket, ip) {
    this.s = socket; this.ip = ip; this.buf = Buffer.alloc(0); this.frag = null;
    this.alive = true; this.member = null; this.room = null;
    this.lastSeen = Date.now(); this.winStart = 0; this.cnt = 0;
    socket.setNoDelay(true);
    socket.on('data', (d) => this.onData(d));
    socket.on('close', () => this.onClose());
    socket.on('error', () => {});
  }
  send(obj) { this.sendText(JSON.stringify(obj)); }
  sendBin(buf) { if (!this.alive || this.s.writableLength > 262144) return; try { this.s.write(frame(0x2, buf)); } catch (e) { /* abaikan */ } }
  sendText(str) { if (!this.alive) return; try { this.s.write(frame(0x1, Buffer.from(str))); } catch (e) { /* abaikan */ } }
  close(code) {
    if (!this.alive) return;
    try { const b = Buffer.alloc(2); b.writeUInt16BE(code || 1000, 0); this.s.write(frame(0x8, b)); } catch (e) {}
    this.alive = false;
    try { this.s.end(); } catch (e) {}
    setTimeout(() => { try { this.s.destroy(); } catch (e) {} }, 500);
    this.onClose();
  }
  onData(d) {
    this.lastSeen = Date.now();
    this.buf = this.buf.length ? Buffer.concat([this.buf, d]) : d;
    for (;;) {
      const b = this.buf;
      if (b.length < 2) return;
      const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > BigInt(MAX_PAYLOAD)) return this.close(1009); len = Number(big); off = 10; }
      if (len > MAX_PAYLOAD) return this.close(1009);
      if (!masked) return this.close(1002);
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4);
      const pl = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < pl.length; i++) pl[i] ^= mask[i & 3];
      this.buf = b.subarray(off + 4 + len);
      if (op === 0x8) { this.close(1000); return; }
      if (op === 0x9) { try { this.s.write(frame(0xA, pl)); } catch (e) {} continue; }
      if (op === 0xA) continue;
      if (op === 0x1 || op === 0x2) {
        if (fin) this.deliver(op, pl); else this.frag = { op, parts: [pl], size: pl.length };
      } else if (op === 0x0 && this.frag) {
        this.frag.parts.push(pl); this.frag.size += pl.length;
        if (this.frag.size > MAX_PAYLOAD) return this.close(1009);
        if (fin) { const f = this.frag; this.frag = null; this.deliver(f.op, Buffer.concat(f.parts)); }
      }
    }
  }
  deliver(op, payload) {
    if (op === 0x1) onText(this, payload.toString('utf8'));
    if (op === 0x2) onBinary(this, payload);
  }
  onClose() {
    if (this.closed) return;
    this.closed = true; this.alive = false;
    const m = this.member;
    if (m && m.conn === this) {
      m.conn = null; m.offlineAt = Date.now();
      const r = this.room;
      if (r && rooms.get(r.code) === r) broadcastRoster(r);
    }
  }
}

// ---------------- Logik bilik ----------------
function clean(s, n) { return String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, n); }
function newCode() {
  for (let t = 0; t < 50; t++) {
    let c = ''; const rb = crypto.randomBytes(6);
    for (let i = 0; i < 6; i++) c += CODE_CHARS[rb[i] % CODE_CHARS.length];
    if (!rooms.has(c)) return c;
  }
  return null;
}
function adminCount(r) { let n = 0; for (const m of r.members.values()) if (m.admin) n++; return n; }
function uniqueName(r, name) {
  const used = new Set([...r.members.values()].map((m) => m.name.toLowerCase()));
  if (!used.has(name.toLowerCase())) return name;
  for (let i = 2; i < 100; i++) { const n = (name.slice(0, 17) + ' ' + i); if (!used.has(n.toLowerCase())) return n; }
  return name;
}
function rosterOf(r) {
  return [...r.members.values()].map((m) => ({ id: m.id, name: m.name, admin: m.admin, on: !!m.conn }));
}
function broadcastRoster(r) {
  const msg = JSON.stringify({ t: 'roster', name: r.name || '', roster: rosterOf(r), max: MAX_MEMBERS, maxAdmin: MAX_ADMINS });
  for (const m of r.members.values()) if (m.conn) m.conn.sendText(msg);
}
function addMember(r, conn, name, admin) {
  const m = { id: crypto.randomBytes(4).toString('hex'), token: crypto.randomBytes(16).toString('hex'), name, admin,
    joinedAt: Date.now(), conn, offlineAt: null, lat: 0, lon: 0, brg: -1, spd: 0, posAt: 0 };
  r.members.set(m.id, m);
  conn.member = m; conn.room = r;
  markDirty();
  return m;
}
function joinedMsg(r, m) {
  return { t: 'joined', code: r.code, id: m.id, token: m.token, name: m.name, admin: m.admin,
    roster: rosterOf(r), max: MAX_MEMBERS, maxAdmin: MAX_ADMINS };
}
function removeMember(r, m) {
  markDirty();
  if (sosOf(r).delete(m.id)) broadcastAll(r, { t: 'sos', on: false, id: m.id });
  r.members.delete(m.id);
  if (r.members.size === 0) { rooms.delete(r.code); return; }
  if (m.admin && adminCount(r) === 0) {   // pastikan sentiasa ada admin: naikkan ahli paling lama
    let best = null;
    for (const x of r.members.values()) {
      if (!best || (!!x.conn && !best.conn) || ((!!x.conn === !!best.conn) && x.joinedAt < best.joinedAt)) best = x;
    }
    if (best) best.admin = true;
  }
  broadcastRoster(r);
}
function err(conn, code, msg) { conn.send({ t: 'err', code, msg }); }

// ---------------- Audio interkom (relay), chat & SOS ----------------
function broadcastAll(r, obj) { const msg = JSON.stringify(obj); for (const m of r.members.values()) if (m.conn) m.conn.sendText(msg); }
function sosOf(r) { if (!r.sos) r.sos = new Map(); return r.sos; }
function sosEntry(x) { return { id: x.id, name: x.name, lat: x.lat, lon: x.lon }; }
function clearSos(r, id) { if (sosOf(r).delete(id)) broadcastAll(r, { t: 'sos', on: false, id }); }
function sendSosState(r, conn) { const l = [...sosOf(r).values()].map(sosEntry); if (l.length) conn.send({ t: 'sosstate', list: l }); }

// Bingkai audio mentah (u-law) daripada ahli -> dihantar kepada ahli lain dengan awalan 4 bait id penghantar.
function onBinary(conn, buf) {
  const m = conn.member, r = conn.room;
  if (!m || !r || buf.length < 1 || buf.length > MAX_AUDIO) return;
  const now = Date.now();
  if (now - (m.aWin || 0) >= 1000) { m.aWin = now; m.aCnt = 0; }
  if (++m.aCnt > 60) return;                        // jangkaan ~25 bingkai/saat
  const out = Buffer.alloc(4 + buf.length);
  Buffer.from(m.id, 'hex').copy(out, 0); buf.copy(out, 4);
  for (const x of r.members.values()) if (x.conn && x !== m) x.conn.sendBin(out);
}

function onText(conn, text) {
  if (text.length > 4096) return;
  const now = Date.now();
  if (now - conn.winStart >= 1000) { conn.winStart = now; conn.cnt = 0; }
  if (++conn.cnt > 20) return;                       // had kadar mesej
  let o; try { o = JSON.parse(text); } catch (e) { return; }
  if (!o || typeof o.t !== 'string') return;
  const m = conn.member, r = conn.room;
  switch (o.t) {
    case 'create': {
      if (m) return err(conn, 'already', 'Anda sudah dalam bilik');
      const name = clean(o.name, 20); if (!name) return err(conn, 'name', 'Sila isi nama');
      if (rooms.size >= MAX_ROOMS) return err(conn, 'busy', 'Server penuh, cuba sebentar lagi');
      const code = newCode(); if (!code) return err(conn, 'busy', 'Server sibuk');
      const room = { code, pin: clean(o.pin, 8), members: new Map(), createdAt: now };
      rooms.set(code, room);
      const mem = addMember(room, conn, name, true);
      conn.send(joinedMsg(room, mem));
      break;
    }
    case 'join': {
      if (m) return err(conn, 'already', 'Anda sudah dalam bilik');
      const name = clean(o.name, 20); if (!name) return err(conn, 'name', 'Sila isi nama');
      const room = rooms.get(clean(o.code, 8).toUpperCase());
      if (!room) return err(conn, 'nocode', 'Kod bilik tidak dijumpai');
      if (room.pin && room.pin !== clean(o.pin, 8)) return err(conn, 'badpin', 'PIN salah');
      if (room.members.size >= MAX_MEMBERS) return err(conn, 'full', 'Bilik penuh (' + MAX_MEMBERS + '/' + MAX_MEMBERS + ')');
      const mem = addMember(room, conn, uniqueName(room, name), false);
      conn.send(joinedMsg(room, mem));
      sendSosState(room, conn);
      broadcastRoster(room);
      break;
    }
    case 'resume': {
      if (m) return;
      const room = rooms.get(clean(o.code, 8).toUpperCase());
      let mem = null;
      if (room) for (const x of room.members.values()) if (x.token === String(o.token || '')) { mem = x; break; }
      if (!room || !mem) return err(conn, 'badtoken', 'Bilik sudah tamat atau anda telah dikeluarkan');
      if (mem.conn && mem.conn !== conn) { const old = mem.conn; mem.conn = null; old.member = null; old.close(1000); }
      mem.conn = conn; mem.offlineAt = null; conn.member = mem; conn.room = room;
      conn.send(joinedMsg(room, mem));
      sendSosState(room, conn);
      broadcastRoster(room);
      break;
    }
    case 'leave': {
      if (!m) return;
      conn.member = null; conn.room = null; m.conn = null;
      removeMember(r, m);
      break;
    }
    case 'pos': {
      if (!m) return;
      const lat = +o.lat, lon = +o.lon, brg = +o.brg, spd = +o.spd;
      if (!(lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180)) return;
      m.lat = lat; m.lon = lon;
      m.brg = (brg >= 0 && brg <= 360) ? Math.round(brg) : m.brg;
      m.spd = (spd >= 0 && spd <= 400) ? Math.round(spd) : 0;
      m.posAt = now; r.dirty = true;
      break;
    }
    case 'chat': {
      if (!m) return;
      const text = clean(o.text, MAX_CHAT);
      if (!text) return;
      broadcastAll(r, { t: 'chat', id: m.id, name: m.name, text, ts: now });
      break;
    }
    case 'sos': {
      if (!m) return;
      const lat = +o.lat, lon = +o.lon;
      const ok = lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180 && !(lat === 0 && lon === 0);
      const has = ok || (m.posAt && now - m.posAt < 120000);
      const x = { id: m.id, name: m.name, lat: ok ? lat : (has ? m.lat : null), lon: ok ? lon : (has ? m.lon : null), since: now };
      sosOf(r).set(m.id, x);
      broadcastAll(r, { t: 'sos', on: true, id: x.id, name: x.name, lat: x.lat, lon: x.lon });
      break;
    }
    case 'rename': {
      if (!m) return;
      if (!m.admin) return err(conn, 'noperm', 'Hanya admin boleh tukar nama bilik');
      r.name = String(o.name || '').trim().slice(0, 24);
      markDirty(); broadcastRoster(r);
      break;
    }
    case 'sosoff': {
      if (!m) return;
      const tid = o.id ? String(o.id) : m.id;
      if (tid !== m.id && !m.admin) return err(conn, 'noperm', 'Hanya admin boleh tamatkan SOS rider lain');
      clearSos(r, tid);
      break;
    }
    case 'admin': {
      if (!m) return;
      if (!m.admin) return err(conn, 'noperm', 'Hanya admin boleh buat ini');
      const t = r.members.get(String(o.id || ''));
      if (!t) return;
      if (o.op === 'promote') {
        if (t.admin) return;
        if (adminCount(r) >= MAX_ADMINS) return err(conn, 'adminmax', 'Maksimum ' + MAX_ADMINS + ' admin setiap bilik');
        t.admin = true; markDirty(); broadcastRoster(r);
      } else if (o.op === 'demote') {
        if (!t.admin) return;
        if (adminCount(r) <= 1) return err(conn, 'lastadmin', 'Mesti ada sekurang-kurangnya seorang admin');
        t.admin = false; markDirty(); broadcastRoster(r);
      } else if (o.op === 'kick') {
        if (t.id === m.id) return err(conn, 'noperm', 'Guna Leave untuk keluar');
        if (t.admin) return err(conn, 'noperm', 'Turunkan pangkat admin dahulu');
        const tc = t.conn;
        if (tc) { tc.send({ t: 'kicked' }); tc.member = null; tc.room = null; }
        t.conn = null;
        removeMember(r, t);
        if (tc) setTimeout(() => tc.close(1000), 200);
      }
      break;
    }
    default: break;
  }
}

// ---------------- Penyiaran kedudukan (1 Hz) ----------------
setInterval(() => {
  const now = Date.now();
  for (const r of rooms.values()) {
    if (!r.dirty) continue;
    r.dirty = false;
    const arr = [];
    for (const m of r.members.values()) {
      if (m.posAt && now - m.posAt < POS_STALE_MS) arr.push([m.id, +m.lat.toFixed(6), +m.lon.toFixed(6), m.brg, m.spd, now - m.posAt]);
    }
    if (!arr.length) continue;
    const msg = JSON.stringify({ t: 'p', r: arr });
    for (const m of r.members.values()) if (m.conn) m.conn.sendText(msg);
  }
}, 1000);

// ---------------- Sapu: sambungan mati & ahli luput ----------------
const allConns = new Set();
setInterval(() => {
  const now = Date.now();
  for (const c of allConns) {
    if (!c.alive) { allConns.delete(c); continue; }
    if (now - c.lastSeen > 75000) { try { c.s.destroy(); } catch (e) {} c.onClose(); allConns.delete(c); }
  }
  for (const r of [...rooms.values()]) {
    for (const m of [...r.members.values()]) {
      if (!m.conn && m.offlineAt && now - m.offlineAt > MEMBER_TTL_MS) removeMember(r, m);
    }
  }
}, 10000);

// ---------------- Halaman jemputan /j/KOD ----------------
function esc(t) { return String(t).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])); }
function invitePage(req, res, code) {
  const room = rooms.get(code);
  const secure = String(req.headers['x-forwarded-proto'] || 'http').split(',')[0].trim() === 'https';
  const host = String(req.headers['x-forwarded-host'] || req.headers.host || '').split(',')[0].trim().replace(/[^A-Za-z0-9.:\-\[\]]/g, '');
  const wsUrl = PUBLIC_URL ? PUBLIC_URL.replace(/^http/i, 'ws') : (secure ? 'wss://' : 'ws://') + host;
  const link = 'vanguard://join?s=' + encodeURIComponent(wsUrl) + '&c=' + code;
  let body;
  if (!room) {
    body = '<h1>Bilik tidak dijumpai</h1><p>Kod <b>' + esc(code) + '</b> tidak wujud atau bilik telah dipadam. Minta pautan baharu daripada admin.</p>';
  } else {
    let on = 0; for (const m of room.members.values()) if (m.conn) on++;
    body = '<h1>Sertai konvoi</h1><div class="code">' + esc(code) + '</div>' +
      '<p>' + room.members.size + '/' + MAX_MEMBERS + ' rider &middot; ' + on + ' online</p>' +
      (room.pin ? '<p class="note">Bilik ini memerlukan PIN daripada admin.</p>' : '') +
      '<a class="btn" href="' + esc(link) + '">Buka dalam app</a>' +
      '<button class="btn alt" onclick="navigator.clipboard&&navigator.clipboard.writeText(\'' + esc(code) + '\');this.textContent=\'Disalin\'">Salin kod</button>' +
      '<p class="note">Belum pasang Vanguard Team Speak? Pasang app dahulu, kemudian tekan &ldquo;Buka dalam app&rdquo;.</p>';
  }
  const html = '<!doctype html><html lang="ms"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Vanguard Team Speak</title><style>' +
    'body{margin:0;background:#0a1020;color:#e6e9f0;font-family:sans-serif;display:flex;min-height:100vh;align-items:center;justify-content:center}' +
    '.c{width:min(420px,90vw);text-align:center}h1{font-size:26px;margin:0 0 12px}.code{font-size:44px;letter-spacing:6px;font-weight:700;color:#7fb2ff;margin:12px 0}' +
    '.btn{display:block;width:100%;box-sizing:border-box;margin:12px 0;padding:16px;border-radius:14px;background:#2f80ed;color:#fff;text-decoration:none;font-size:18px;border:0}' +
    '.alt{background:#2a3a62}.note{color:#9aa4b8;font-size:14px}</style></head><body><div class="c">' + body + '</div></body></html>';
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(html);
}

// ---------------- HTTP + upgrade ----------------
const server = http.createServer((req, res) => {
  const mj = /^\/j\/([A-Za-z0-9]{6})$/.exec(String(req.url || '').split('?')[0]);
  if (mj) return invitePage(req, res, mj[1].toUpperCase());
  if (req.url === '/stats') {
    let members = 0; for (const r of rooms.values()) members += r.members.size;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ rooms: rooms.size, members }));
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Vanguard Team Speak server OK\n');
});
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers['upgrade'] || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  const ip = String(req.headers['x-forwarded-for'] || socket.remoteAddress || '').split(',')[0].trim();
  allConns.add(new Conn(socket, ip));
});
loadRooms();
server.listen(PORT, HOST, () => console.log('Vanguard server dengar pada ' + HOST + ':' + PORT));
function bye() { try { saveNow(); } catch (e) {} process.exit(0); }
process.on('SIGINT', bye); process.on('SIGTERM', bye);
