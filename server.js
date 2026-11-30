// Strike Zone multiplayer server. Zero dependencies: `node server/server.js`
// Serves ./public over HTTP and runs the game rooms over WebSocket on the same port.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = +process.env.PORT || 3000;
const PUB = path.join(__dirname, '..', 'public');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.glb': 'model/gltf-binary', '.wasm': 'application/wasm', '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp', '.mp3': 'audio/mpeg', '.ogg': 'audio/ogg', '.ico': 'image/x-icon' };

// ---------------- static files ----------------
const srv = http.createServer((q, r) => {
  let u; try { u = decodeURIComponent(q.url.split('?')[0]); } catch { r.writeHead(400); return r.end(); }
  if (u === '/healthz') { r.writeHead(200); return r.end('ok'); }
  if (u === '/stats') { r.writeHead(200, { 'Content-Type': 'application/json' }); return r.end(JSON.stringify(stats())); }
  if (u === '/') u = '/index.html';
  const f = path.join(PUB, path.normalize(u)), ext = path.extname(f).toLowerCase();
  if (!f.startsWith(PUB) || !MIME[ext]) { r.writeHead(404); return r.end('not found'); }
  fs.stat(f, (e, st) => {
    if (e || !st.isFile()) { r.writeHead(404); return r.end('not found'); }
    r.writeHead(200, { 'Content-Type': MIME[ext], 'Content-Length': st.size, 'Cache-Control': ext === '.html' ? 'no-cache' : 'public,max-age=86400', 'Access-Control-Allow-Origin': '*' });
    fs.createReadStream(f).pipe(r);
  });
});

// ---------------- minimal RFC6455 websocket ----------------
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function wsSend(sock, str) {
  if (sock.destroyed) return;
  const b = Buffer.from(str), n = b.length;
  let h; if (n < 126) h = Buffer.from([0x81, n]); else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); } else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  sock.write(Buffer.concat([h, b]));
}
srv.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { sock.destroy(); return; }
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { sock, alive: true, buf: Buffer.alloc(0), frag: [], msgs: 0, mt: Date.now() };
  sock.on('data', d => {
    c.buf = Buffer.concat([c.buf, d]);
    if (c.buf.length > 1 << 16) return sock.destroy();
    for (;;) {
      const b = c.buf; if (b.length < 2) break;
      const fin = b[0] & 0x80, op = b[0] & 15, mask = b[1] & 0x80; let len = b[1] & 127, o = 2;
      if (len === 126) { if (b.length < 4) break; len = b.readUInt16BE(2); o = 4; } else if (len === 127) { if (b.length < 10) break; len = Number(b.readBigUInt64BE(2)); o = 10; }
      if (len > 8192) return sock.destroy();
      if (b.length < o + (mask ? 4 : 0) + len) break;
      let p; if (mask) { const m = b.subarray(o, o + 4); p = Buffer.from(b.subarray(o + 4, o + 4 + len)); for (let i = 0; i < len; i++) p[i] ^= m[i & 3]; o += 4 + len; } else { p = b.subarray(o, o + len); o += len; }
      c.buf = b.subarray(o);
      if (op === 8) return sock.end();
      if (op === 9) { const pong = Buffer.concat([Buffer.from([0x8a, p.length]), p]); sock.write(pong); continue; }
      if (op === 10) { c.alive = true; continue; }
      if (op === 1 || op === 0) { c.frag.push(p); if (fin) { const s = Buffer.concat(c.frag).toString(); c.frag = []; onMsg(c, s); } }
    }
  });
  sock.on('close', () => onClose(c)); sock.on('error', () => sock.destroy());
  onOpen(c);
});
setInterval(() => { for (const c of conns) { if (!c.alive) { c.sock.destroy(); continue; } c.alive = false; try { c.sock.write(Buffer.from([0x89, 0])); } catch { } } }, 20000);

// ---------------- game ----------------
const WD = { pistol: { dmg: 25, hs: 50, gap: 70, rng: 120 }, ak: { dmg: 28, hs: 56, gap: 64, rng: 200 }, sniper: { dmg: 100, hs: 100, gap: 850, rng: 350 } };
const WORLDS = { forest: { tdm: true, max: 16 }, night: { tdm: true, max: 16 }, arena: { tdm: false, max: 12 } };
const LIMIT = 30, RESPAWN = 3000, PROTECT = 2000, MAXV = 14;
const conns = new Set(), rooms = {}; let nid = 1;
const clean = s => String(s || '').replace(/[<>&"'\\]/g, '').trim().slice(0, 12);
const num = (v, lo, hi, d = 0) => { v = +v; return Number.isFinite(v) ? Math.max(lo, Math.min(hi, v)) : d; };
const room = w => rooms[w] || (rooms[w] = { w, cfg: WORLDS[w], P: new Map(), sc: { B: 0, R: 0 }, end: 0, win: '' });
function stats() { return Object.values(rooms).map(r => ({ world: r.w, players: r.P.size, score: r.sc })); }
const tell = (p, m) => wsSend(p.c.sock, JSON.stringify(m));
const bcast = (r, m, except) => { const s = JSON.stringify(m); for (const p of r.P.values()) if (p !== except) wsSend(p.c.sock, s); };

function onOpen(c) { conns.add(c); c.p = null; }
function onClose(c) { conns.delete(c); leave(c.p); c.p = null; }
function leave(p) { if (!p) return; const r = p.r; r.P.delete(p.id); bcast(r, { t: 'bye', id: p.id }); }
function join(c, w, name) {
  w = WORLDS[w] ? w : 'forest';
  if (c.p) { if (c.p.r.w === w) { c.p.name = name || c.p.name; return; } leave(c.p); }
  const r = room(w);
  if (r.P.size >= r.cfg.max) { wsSend(c.sock, JSON.stringify({ t: 'full' })); return; }
  let B = 0, R = 0; for (const q of r.P.values()) q.team === 'B' ? B++ : R++;
  const id = nid++, p = { id, c, r, name: name || 'P' + id, team: r.cfg.tdm ? (B <= R ? 'B' : 'R') : '', x: 0, y: 0, z: 0, ry: 0, pt: 0, w: 'ak', sp: 0, cr: 0, sl: 0, rl: 0, hp: 100, k: 0, d: 0, last: 0, tS: Date.now(), free: Date.now() + 2500, prot: Date.now() + PROTECT, dead: 0 };
  c.p = p; r.P.set(id, p);
  tell(p, { t: 'hi', id, team: p.team, world: w, tdm: r.cfg.tdm, lim: LIMIT });
}
function respawn(p) { if (!p.r.P.has(p.id)) return; p.hp = 100; p.dead = 0; p.free = Date.now() + 2500; p.prot = Date.now() + PROTECT; tell(p, { t: 'r', team: p.team }); }
function endMatch(r, win) {
  r.end = Date.now() + 8000; r.win = win; bcast(r, { t: 'end', win, ms: 8000 });
  setTimeout(() => { r.sc = { B: 0, R: 0 }; r.end = 0; for (const p of r.P.values()) { p.k = p.d = 0; respawn(p); } }, 8000);
}
function onMsg(c, s) {
  const now = Date.now(); if (now - c.mt > 1000) { c.mt = now; c.msgs = 0; } if (++c.msgs > 90) return;
  let d; try { d = JSON.parse(s); } catch { return; }
  if (d.t === 'j') return join(c, d.world, clean(d.n));
  const p = c.p; if (!p) return; const r = p.r;
  if (d.t === 's') {
    if (p.hp <= 0) return;
    const x = num(d.x, -1000, 1000), y = num(d.y, -50, 300), z = num(d.z, -1000, 1000), dt = Math.max(.02, (now - p.tS) / 1000);
    if (now > p.free && Math.hypot(x - p.x, z - p.z) > MAXV * dt + 3) { tell(p, { t: 'fix', x: p.x, y: p.y, z: p.z }); return; }  // anti-teleport
    p.tS = now; p.x = x; p.y = y; p.z = z; p.ry = num(d.ry, -20, 20); p.pt = num(d.pt, -1.6, 1.6); p.sp = num(d.sp, 0, 20);
    p.w = WD[d.w] ? d.w : 'ak'; p.cr = d.cr ? 1 : 0; p.sl = d.sl ? 1 : 0; p.rl = d.rl ? 1 : 0; p.ar = d.ar ? 1 : 0;
  } else if (d.t === 'f') {
    if (p.hp <= 0 || now - (p.lf || 0) < 40) return; p.lf = now;
    bcast(r, { t: 'f', id: p.id, s: [num(d.sx, -1e3, 1e3), num(d.sy, -50, 300), num(d.sz, -1e3, 1e3)], e: [num(d.ex, -1e3, 1e3), num(d.ey, -50, 300), num(d.ez, -1e3, 1e3)], w: WD[d.w] ? d.w : 'ak' }, p);
  } else if (d.t === 'h') {
    const v = r.P.get(+d.id), W = WD[d.w] || WD.ak;
    if (!v || v === p || v.hp <= 0 || p.hp <= 0 || r.end) return;
    if (r.cfg.tdm && v.team === p.team) return;
    if (now < v.prot) return;
    if (now - p.last < W.gap) return; p.last = now;
    if (Math.hypot(v.x - p.x, v.z - p.z) > W.rng) return;
    v.hp -= d.hs ? W.hs : W.dmg;
    if (v.hp <= 0) {
      v.hp = 0; v.dead = now; p.k++; v.d++;
      if (r.cfg.tdm) { r.sc[p.team]++; }
      tell(p, { t: 'kill', name: v.name, hs: d.hs ? 1 : 0 });
      bcast(r, { t: 'kf', a: p.name, b: v.name, ta: p.team, tb: v.team, hs: d.hs ? 1 : 0 });
      setTimeout(() => respawn(v), RESPAWN);
      if (r.cfg.tdm && r.sc[p.team] >= LIMIT && !r.end) endMatch(r, p.team);
    }
    tell(v, { t: 'hp', hp: v.hp, by: p.id });
  } else if (d.t === 'ping') tell(p, { t: 'pong', c: d.c });
}
setInterval(() => {
  for (const r of Object.values(rooms)) {
    if (!r.P.size) continue;
    const list = []; for (const p of r.P.values()) list.push({ id: p.id, name: p.name, x: +p.x.toFixed(2), y: +p.y.toFixed(2), z: +p.z.toFixed(2), ry: +p.ry.toFixed(3), pt: +p.pt.toFixed(2), hp: p.hp, k: p.k, d: p.d, tm: p.team, w: p.w, sp: +p.sp.toFixed(1), cr: p.cr, sl: p.sl, rl: p.rl, ar: p.ar });
    bcast(r, { t: 'w', p: list, sc: r.sc, lim: LIMIT, tdm: r.cfg.tdm });
  }
}, 50);
srv.listen(PORT, () => console.log('Strike Zone server on :' + PORT));
