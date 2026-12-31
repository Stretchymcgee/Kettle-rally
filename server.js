// Kettle Rally: serves the game and runs online rooms. No packages needed, only Node 18 or newer.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), zlib = require('zlib');
const PUB = path.join(__dirname, 'public'), PORT = process.env.PORT || 3000;
const NR = 28, NV = 30, NT = 30, NA = 10, MAX = 8, PTS = [10, 8, 6, 5, 4, 3, 2, 1];
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.png': 'image/png', '.webmanifest': 'application/manifest+json' };

const files = {};
for (const f of fs.readdirSync(PUB)) {
  const body = fs.readFileSync(path.join(PUB, f)), type = TYPES[path.extname(f)] || 'application/octet-stream';
  files['/' + f] = { body, type, gz: type.startsWith('image') ? null : zlib.gzipSync(body), tag: '"' + crypto.createHash('sha1').update(body).digest('hex').slice(0, 16) + '"' };
}
files['/'] = files['/index.html'];

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  const f = files[url];
  if (!f || (req.method !== 'GET' && req.method !== 'HEAD')) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('Not found'); }
  const h = { 'content-type': f.type, etag: f.tag, 'cache-control': 'no-cache', vary: 'accept-encoding', 'x-content-type-options': 'nosniff' };
  if (req.headers['if-none-match'] === f.tag) { res.writeHead(304, h); return res.end(); }
  const gz = f.gz && /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  if (gz) h['content-encoding'] = 'gzip';
  const body = gz ? f.gz : f.body; h['content-length'] = body.length;
  res.writeHead(200, h); res.end(req.method === 'HEAD' ? undefined : body);
});

/* ---- small WebSocket layer ---- */
function frame(op, data) {
  const n = data.length, h = n < 126 ? Buffer.alloc(2) : n < 65536 ? Buffer.alloc(4) : Buffer.alloc(10);
  h[0] = 0x80 | op;
  if (n < 126) h[1] = n; else if (n < 65536) { h[1] = 126; h.writeUInt16BE(n, 2); } else { h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, data]);
}
const LIMIT = 16384;
server.on('upgrade', (req, sock, head) => {
  const key = req.headers['sec-websocket-key'];
  if (req.url !== '/ws' || !key) return sock.destroy();
  try { if (req.headers.origin && new URL(req.headers.origin).host !== req.headers.host) return sock.destroy(); } catch (e) { return sock.destroy(); }
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { alive: true, open: true, p: null, room: null, n: 0, send(o) { this.raw(frame(1, Buffer.from(typeof o === 'string' ? o : JSON.stringify(o)))); }, raw(b) { if (this.open) sock.write(b); }, get busy() { return sock.writableLength > 200000; }, end() { if (this.open) { this.open = false; sock.end(frame(8, Buffer.alloc(0))); setTimeout(() => sock.destroy(), 1000).unref(); gone(c); } }, kill() { sock.destroy(); } };
  conns.add(c);
  let buf = head && head.length ? Buffer.from(head) : Buffer.alloc(0), part = [];
  const read = () => {
    while (c.open && buf.length >= 2) {
      const op = buf[0] & 15, fin = buf[0] & 128, masked = buf[1] & 128; let n = buf[1] & 127, o = 2;
      if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); o = 4; } else if (n === 127) return c.kill();
      if (!masked || n > LIMIT) return c.kill();
      if (buf.length < o + 4 + n) return;
      const m = buf.subarray(o, o + 4), d = Buffer.from(buf.subarray(o + 4, o + 4 + n)); for (let i = 0; i < n; i++) d[i] ^= m[i & 3];
      buf = buf.subarray(o + 4 + n);
      if (op === 8) return c.end();
      if (op === 9) { c.raw(frame(10, d)); continue; }
      if (op === 10) { c.alive = true; continue; }
      part.push(d); if (part.reduce((a, b) => a + b.length, 0) > LIMIT) return c.kill();
      if (fin) { const t = Buffer.concat(part).toString(); part = []; c.alive = true; if (++c.n > 160) return c.kill(); let j; try { j = JSON.parse(t); } catch (e) { continue; } if (j && typeof j === 'object') { try { onMsg(c, j); } catch (e) { console.error('message error', e); } } }
    }
  };
  sock.on('data', d => { buf = buf.length ? Buffer.concat([buf, d]) : d; read(); });
  sock.on('error', () => {}); sock.on('close', () => { c.open = false; conns.delete(c); gone(c); });
  read();
});

/* ---- rooms ---- */
const conns = new Set(), rooms = new Map();
const int = (v, a, b, d) => Number.isInteger(v) && v >= a && v <= b ? v : d;
const name = s => (typeof s === 'string' ? s : '').replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u2028-\u202e\u2066-\u2069]/g, '').trim().slice(0, 12) || 'Racer';
const shuffle = a => { for (let i = a.length; i > 1;) { const j = Math.floor(Math.random() * i--); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const all = (r, o) => { const b = frame(1, Buffer.from(JSON.stringify(o))); for (const p of r.pl) if (p.c) p.c.raw(b); };
const here = p => p.c && !p.away;
function sync(r) {
  const h = r.pl.find(p => p.id === r.host);
  if (!h || !here(h)) { const n = r.pl.find(here) || h || r.pl[0]; if (n) r.host = n.id; }
  if (r.st === 'race') { const o = owners(r); if (o.join() !== r.own.join()) { r.own = o; all(r, { t: 'own', own: o }); } }
  all(r, { t: 'room', code: r.code, host: r.host, st: r.st, ti: r.ti, d: r.d, l: r.l, bots: r.bots, rnd: r.rnd, pl: r.pl.map(p => ({ id: p.id, nm: p.nm, ri: p.ri, vi: p.vi, pts: p.pts, away: here(p) ? 0 : 1 })) });
}
// Rivals, and the karts of anyone who has stepped away, are driven by one player who is in the race.
const owners = r => { const act = r.pl.filter(p => here(p) && p.inRace), d = (act.find(p => p.id === r.host) || act[0] || { id: 0 }).id; return r.grid.map(g => act.some(p => p.id === g.id) ? g.id : d); };
function make(pub) { let code; do code = Array.from({ length: 4 }, () => 'BCDFGHJKLMNPQRSTVWXZ'[crypto.randomInt(20)]).join(''); while (rooms.has(code)); const r = { code, pub, pl: [], host: 0, st: 'lobby', ti: Math.floor(Math.random() * NT), d: 1, l: 1, bots: true, rnd: false, last: [], n: 0 }; rooms.set(code, r); return r; }
function enter(c, r, m) {
  if (c.p) return;
  const p = { id: ++r.n, tok: crypto.randomBytes(12).toString('hex'), nm: name(m.nm), ri: int(m.ri, 0, NR - 1, 0), vi: int(m.vi, 0, NV - 1, 0), pts: 0, c, away: false };
  r.pl.push(p); c.p = p; c.room = r; if (!r.host) r.host = p.id;
  c.send({ t: 'you', id: p.id, tok: p.tok, code: r.code }); sync(r);
}
function remove(r, p) { r.pl = r.pl.filter(q => q !== p); clearTimeout(p.tm); if (p.c) { p.c.p = null; p.c = null; } if (!r.pl.length) { clearTimeout(r.tm); clearTimeout(r.rt); rooms.delete(r.code); r.st = 'dead'; } else { sync(r); ready(r); check(r); } }
function gone(c) { const p = c.p, r = c.room; if (!p || p.c !== c) return; p.c = null; c.p = null; p.tm = setTimeout(() => remove(r, p), 30000); sync(r); ready(r); check(r); }

function startRace(r) {
  const act = r.pl.filter(here); if (!act.length) return;
  if (r.rnd) { const b = r.ti >= 100; do r.ti = b ? 100 + crypto.randomInt(NA) : crypto.randomInt(NT); while (r.last.includes(r.ti)); }
  r.last = [r.ti, ...r.last].slice(0, 8);
  const grid = act.map(p => ({ id: p.id, nm: p.nm, ri: p.ri, vi: p.vi }));
  r.bat = r.ti >= 100;
  if (r.bots || (r.bat && grid.length < 2)) { const free = (n, k) => shuffle([...Array(n).keys()].filter(i => !grid.some(g => g[k] === i))), rs = free(NR, 'ri'), vs = free(NV, 'vi'); while (grid.length < MAX) grid.push({ id: 0, nm: '', ri: rs.pop(), vi: vs.pop() }); }
  r.pl.forEach(p => { p.inRace = act.includes(p); p.ok = false; });
  r.grid = shuffle(grid); r.st = 'race'; r.gone = false; r.state = []; r.fresh = new Set(); r.doneAt = 0; r.firstFin = 0; r.t0 = Date.now(); r.own = owners(r);
  r.rn = 1; r.lv = r.grid.map(() => 3); r.kp = r.grid.map(() => 0); r.wins = r.grid.map(() => 0); r.rover = false; r.doneBat = false; clearTimeout(r.rt);
  const load = { t: 'load', ti: r.ti, d: r.d, l: r.l, grid: r.grid, own: r.own }; for (const p of act) p.c.send(load);
  clearTimeout(r.tm); r.tm = setTimeout(() => go(r), 20000); sync(r);
}
function go(r) { if (r.st !== 'race' || r.gone) return; r.gone = true; clearTimeout(r.tm); r.goAt = Date.now(); for (const p of r.pl) if (p.c && p.inRace) p.c.send({ t: 'go' }); }
function ready(r) { if (r.st === 'race' && !r.gone) { const a = r.pl.filter(p => p.inRace && here(p)); if (a.length && a.every(p => p.ok)) go(r); } }
// Rally battles: the server keeps lives, points and rounds.
function endRound(r) {
  if (r.rover || r.st !== 'race') return; r.rover = true;
  const top = Math.max(...r.lv), w = top > 0 ? r.lv.indexOf(top) : -1; if (w >= 0) r.wins[w]++;
  const b = { t: 'rnd', n: r.rn, w, pts: r.kp }; for (const p of r.pl) if (p.c && p.inRace) p.c.send(b);
  r.rt = setTimeout(() => { if (r.st !== 'race') return; if (r.rn >= 3) return finish(r); r.rn++; r.rover = false; r.lv = r.grid.map(() => 3); r.state = []; r.fresh.clear(); r.goAt = Date.now(); for (const p of r.pl) if (p.c && p.inRace) p.c.send({ t: 'rgo', n: r.rn, pts: r.kp, wins: r.wins }); }, 4500);
}
function check(r) {
  if (r.st !== 'race' || !r.gone) return;
  if (r.bat) { if (!r.pl.some(p => p.inRace && here(p))) { clearTimeout(r.rt); return finish(r); } if (!r.rover && Date.now() - r.goAt > 310000) endRound(r); return; }
  const act = r.pl.filter(p => p.inRace && here(p)), fin = g => r.state[g] ? r.state[g][14] : 0, slot = p => r.grid.findIndex(g => g.id === p.id);
  const done = act.every(p => fin(slot(p))), now = Date.now(); if (act.some(p => fin(slot(p))) && !r.firstFin) r.firstFin = now;
  if (!act.length || (done && now - r.firstFin > 3500 && (r.doneAt ||= now) && now - r.doneAt > 3000) || (r.firstFin && now - r.firstFin > 60000) || now - r.goAt > 15 * 60000) finish(r);
}
function finish(r) {
  const o = r.grid.map((g, i) => ({ g: i, id: g.id, fin: r.state[i] ? r.state[i][14] : 0, pr: r.state[i] ? r.state[i][7] : -1e9 })).sort((a, b) => r.bat ? r.kp[b.g] - r.kp[a.g] || r.wins[b.g] - r.wins[a.g] : a.fin && b.fin ? a.fin - b.fin : a.fin ? -1 : b.fin ? 1 : b.pr - a.pr);
  o.forEach((x, i) => { x.p = i + 1; x.pt = PTS[i]; const p = x.id && r.pl.find(p => p.id === x.id); if (p) p.pts += x.pt; });
  r.st = 'lobby'; r.doneAt = 0; for (const p of r.pl) if (p.c && p.inRace) p.c.send({ t: 'end', order: o.map(({ g, fin, p, pt }) => ({ g, fin: r.bat ? 0 : fin, p, pt, k: r.kp[g], w: r.wins[g] })) }); r.pl.forEach(p => p.inRace = false); sync(r);
}
const ITEMS = new Set(['bolt', 'soot', 'coal', 'shield', 'whistle', 'oil', 'mine', 'jam', 'firework', 'tornado', 'anvil', 'globe', 'grapple', 'spring', 'bees', 'boombox', 'over', 'tacks', 'pie', 'bowl']), KINDS = new Set(['slow', 'tug', 'skid', 'flat', 'freeze', 'sting', 'pie', 'toss']), fine = Number.isFinite;
function onMsg(c, m) {
  if (!c.p) {
    if (rooms.size > 400 && (m.t === 'make' || m.t === 'quick')) return c.send({ t: 'err', m: 'The server is full. Try again soon.', fatal: 1 });
    if (m.t === 'make') return enter(c, make(false), m);
    if (m.t === 'quick') return enter(c, [...rooms.values()].find(r => r.pub && r.pl.length < MAX && r.pl.some(here)) || make(true), m);
    if (m.t === 'join') { const r = rooms.get(String(m.code).toUpperCase()); if (!r) return c.send({ t: 'err', m: 'No room has that code.', fatal: 1 }); if (r.pl.length >= MAX) return c.send({ t: 'err', m: 'That room is full.', fatal: 1 }); return enter(c, r, m); }
    if (m.t === 're') { const r = rooms.get(m.code), p = r && r.pl.find(p => p.tok === m.tok); if (!p) return c.send({ t: 'err', m: 'The room has closed.', fatal: 1 }); if (p.c) { const old = p.c; p.c = null; old.p = null; old.end(); } clearTimeout(p.tm); p.c = c; p.away = false; c.p = p; c.room = r; c.send({ t: 'you', id: p.id, tok: p.tok, code: r.code }); if (r.st === 'race') { r.own = owners(r); all(r, { t: 'own', own: r.own }); if (r.gone && p.inRace) { if (r.bat) c.send({ t: 'bat', n: r.rn, lv: r.lv, pts: r.kp, wins: r.wins }); c.send({ t: 's', k: r.state.filter(Boolean) }); } } sync(r); }
    return;
  }
  const p = c.p, r = c.room, host = r.host === p.id;
  switch (m.t) {
    case 's': if (r.st === 'race' && r.gone && Array.isArray(m.k)) for (const a of m.k.slice(0, MAX)) if (Array.isArray(a) && a.length === 21 && (!r.bat || a[14] === r.rn) && a.every(fine) && r.own[a[0]] === p.id) { const old = r.state[a[0]]; if (!r.bat && old && old[14]) a[14] = old[14]; r.state[a[0]] = a; (r.fresh ||= new Set()).add(a[0]); } break;
    case 'e': {
      if (r.st !== 'race' || !r.gone || r.own[m.k] !== p.id) return; let o;
      if (m.e === 'f' && ITEMS.has(m.it) && fine(m.sid)) o = { t: 'e', e: 'f', k: m.k, it: m.it, sid: m.sid, tg: int(m.tg, 0, 7, -1) };
      if (m.e === 'b' && int(m.i, 0, 99, -1) >= 0) o = { t: 'e', e: 'b', k: m.k, i: m.i };
      if (m.e === 'x' && fine(m.sid)) o = { t: 'e', e: 'x', k: m.k, sid: m.sid, h: m.h ? 1 : 0, kd: KINDS.has(m.kd) ? m.kd : 0, kl: r.bat && m.kl && m.h && r.lv[m.k] > 0 && !r.rover ? 1 : 0, o: int(m.o, 0, 7, -1) };
      if (o) { const b = frame(1, Buffer.from(JSON.stringify(o))); for (const q of r.pl) if (q !== p && q.c && q.inRace) q.c.raw(b);
        if (o.kl) { r.lv[o.k]--; if (o.o >= 0 && o.o !== o.k && o.o < r.grid.length) r.kp[o.o]++; if (r.lv.filter(l => l > 0).length <= 1) endRound(r); } } break;
    }
    case 'ok': p.ok = true; ready(r); break;
    case 'me': p.ri = int(m.ri, 0, NR - 1, p.ri); p.vi = int(m.vi, 0, NV - 1, p.vi); sync(r); break;
    case 'opt': if (host) { r.ti = int(m.ti, 100, 99 + NA, int(m.ti, 0, NT - 1, r.ti)); r.d = int(m.d, 0, 2, r.d); r.l = int(m.l, 0, 2, r.l); if (typeof m.bots === 'boolean') r.bots = m.bots; if (typeof m.rnd === 'boolean') r.rnd = m.rnd; sync(r); } break;
    case 'start': if (host && r.st === 'lobby') startRace(r); break;
    case 'away': p.away = !!m.v; sync(r); ready(r); break;
    case 'bye': remove(r, p); c.end(); break;
  }
}
setInterval(() => { for (const r of rooms.values()) { if (r.st !== 'race') continue; if (r.fresh && r.fresh.size) { const b = frame(1, Buffer.from(JSON.stringify({ t: 's', k: [...r.fresh].map(i => r.state[i]) }))); r.fresh.clear(); for (const p of r.pl) if (here(p) && p.inRace && !p.c.busy) p.c.raw(b); } } }, 66);
setInterval(() => { for (const r of rooms.values()) check(r); for (const c of conns) c.n = 0; }, 1000);
setInterval(() => { for (const c of conns) { if (!c.alive) { c.kill(); continue; } c.alive = false; c.raw(frame(9, Buffer.alloc(0))); } }, 20000);
process.on('SIGTERM', () => { server.close(); setTimeout(() => process.exit(0), 500); });
server.listen(PORT, () => console.log('Kettle Rally is running on port ' + PORT));
