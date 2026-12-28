// 잿빛 왕관 대륙편 · 멀티플레이 중계 서버
// 실행: npm install && npm start   (PORT 환경변수가 있으면 그 포트, 없으면 8080)
// 환경변수: PORT, MAX_PER_ROOM(기본 64), ADMIN_KEY(관리자 비밀번호, 밴 기능에 쓴다), RANK_FILE
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const MAX_PER_ROOM = +process.env.MAX_PER_ROOM || 64;
const RANK_FILE = process.env.RANK_FILE || path.join(__dirname, 'rank.json');
const NAMES_FILE = path.join(__dirname, 'names.json');
const BANS_FILE = path.join(__dirname, 'bans.json');
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const ADMIN_NAME = '서준';
const TOPICS = new Set(['chat', 'es', 'ek', 'ed', 'pd', 'pk', 'ba', 'rs', 'fx', 'ev', 'tr']);   // 게임이 쓰는 이벤트 이름만 중계
const RATE = 80;                                        // 한 접속자당 초당 최대 메시지 수

const load = (f, d) => { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch (_) { return d; } };
let rank = load(RANK_FILE, {});
let names = load(NAMES_FILE, {});     // 소문자 이름 -> uid
let bans = load(BANS_FILE, {});       // uid -> { until, n }
let dirty = false;
setInterval(() => {
  if (!dirty) return;
  dirty = false;
  fs.writeFile(RANK_FILE, JSON.stringify(rank), () => {});
  fs.writeFile(NAMES_FILE, JSON.stringify(names), () => {});
  fs.writeFile(BANS_FILE, JSON.stringify(bans), () => {});
}, 30000).unref();

const clamp = (v, lo, hi) => { v = +v; return Number.isFinite(v) ? Math.max(lo, Math.min(hi, v)) : lo; };
const normName = (s) => String(s || '').normalize('NFC').trim().slice(0, 16).toLowerCase();
const safeEq = (a, b) => { const x = Buffer.from(String(a)), y = Buffer.from(String(b)); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const banLeft = (uid) => { const b = bans[uid]; if (!b) return 0; const s = Math.ceil((b.until - Date.now()) / 1000); if (s <= 0) { delete bans[uid]; dirty = true; return 0; } return s; };

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('잿빛 왕관 멀티 서버 동작 중\n');
});
const wss = new WebSocketServer({ server, maxPayload: 8192 });
const rooms = new Map();   // 방 이름 -> Map(id -> client)
let seq = 0;

const send = (c, o) => { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const others = (room, me, o) => { const s = JSON.stringify(o); for (const c of room.values()) if (c !== me && c.ws.readyState === 1) c.ws.send(s); };

wss.on('connection', (ws, req) => {
  let rn = 'main';
  try { const q = new URL(req.url, 'http://x').searchParams.get('room'); if (q && /^[\w-]{1,24}$/.test(q)) rn = q; } catch (_) {}
  let room = rooms.get(rn);
  if (!room) { room = new Map(); rooms.set(rn, room); }
  if (room.size >= MAX_PER_ROOM) { ws.close(1013, 'full'); return; }

  const id = 'p' + String(++seq).padStart(8, '0');   // 먼저 접속한 사람일수록 작은 번호
  const c = { ws, id, pres: {}, uid: '', nm: '', badName: false, isAdmin: false, tok: RATE, alive: true };
  room.set(id, c);
  ws.on('pong', () => { c.alive = true; });
  send(c, { t: 'hello', id, peers: [...room.values()].filter(x => x !== c).map(x => ({ id: x.id, p: x.pres })) });
  others(room, c, { t: 'join', id });

  ws.on('message', (buf) => {
    if (c.tok <= 0) return;
    c.tok--;
    let m; try { m = JSON.parse(buf.toString()); } catch (_) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'hi') {
      if (typeof m.uid === 'string' && /^[\w-]{4,40}$/.test(m.uid)) {
        c.uid = m.uid;
        // 같은 사람이 새로 접속하면 예전 접속(새로고침 전 찌꺼기, 다른 탭)을 끊는다
        for (const o of room.values()) if (o !== c && o.uid === c.uid) { try { o.ws.close(4001, 'dup'); } catch (_) {} }
        const left = banLeft(c.uid);
        if (left > 0) send(c, { t: 'ban', secs: left });
      }
    }
    else if (m.t === 'nm') {
      // 이름 등록: 이미 다른 사람이 쓰는 이름이면 거절한다
      const key = normName(m.n);
      if (!key || !c.uid) { send(c, { t: 'nmr', n: m.n, ok: true }); return; }
      const owner = names[key];
      const ok = !owner || owner === c.uid;
      if (ok && !owner && m.claim !== false) { names[key] = c.uid; dirty = true; }
      if (m.claim !== false) { c.nm = ok ? String(m.n).trim().slice(0, 16) : ''; c.badName = !ok; }
      send(c, { t: 'nmr', n: m.n, ok, ask: m.claim === false });
    }
    else if (m.t === 'pres') {
      if (c.badName) return;
      if (!m.d || typeof m.d !== 'object' || Array.isArray(m.d)) return;
      if (JSON.stringify(m.d).length > 4000) return;
      c.pres = m.d;
      others(room, c, { t: 'pres', id, p: c.pres });
    } else if (m.t === 'emit') {
      if (c.badName || banLeft(c.uid) > 0) return;
      if (!TOPICS.has(m.k)) return;
      others(room, c, { t: 'emit', k: m.k, d: m.d, id });
    } else if (m.t === 'adm') {
      // 관리자 기능: 이름이 서준 이고 (ADMIN_KEY 가 설정돼 있으면) 비밀번호가 맞아야 한다
      const okName = c.nm === ADMIN_NAME && names[normName(ADMIN_NAME)] === c.uid;
      const okKey = ADMIN_KEY ? safeEq(m.k || '', ADMIN_KEY) : true;
      if (!okName || !okKey) { send(c, { t: 'admr', ok: false, why: !okName ? 'name' : 'key' }); return; }
      c.isAdmin = true;
      if (m.op === 'ban') {
        const tgt = room.get(String(m.to || ''));
        const secs = clamp(m.secs, 10, 7 * 86400);
        if (!tgt || !tgt.uid || tgt === c) { send(c, { t: 'admr', ok: false, why: 'target' }); return; }
        bans[tgt.uid] = { until: Date.now() + secs * 1000, n: tgt.nm || String((tgt.pres && tgt.pres.n) || '모험가').slice(0, 16) };
        dirty = true;
        send(tgt, { t: 'ban', secs: Math.round(secs) });
        send(c, { t: 'admr', ok: true, op: 'ban', n: bans[tgt.uid].n, secs: Math.round(secs) });
      } else if (m.op === 'unban') {
        const uidT = String(m.uid || '');
        let n = '';
        for (const o of room.values()) if (o.id === String(m.to || '') || (uidT && o.uid === uidT)) { if (bans[o.uid]) { n = bans[o.uid].n; delete bans[o.uid]; dirty = true; } send(o, { t: 'ban', secs: 0 }); }
        if (uidT && bans[uidT]) { n = bans[uidT].n; delete bans[uidT]; dirty = true; }
        send(c, { t: 'admr', ok: true, op: 'unban', n });
      } else if (m.op === 'list') {
        const list = Object.entries(bans).map(([uid, b]) => ({ uid, n: b.n, secs: Math.max(0, Math.ceil((b.until - Date.now()) / 1000)) })).filter(x => x.secs > 0).slice(0, 50);
        send(c, { t: 'admr', ok: true, op: 'list', list });
      } else send(c, { t: 'admr', ok: true, op: 'hi' });
    } else if (m.t === 'rset') {
      if (!c.uid || !m.d || c.badName) return;
      const d = m.d;
      rank[c.uid] = { n: String(d.n || '모험가').slice(0, 16), l: clamp(d.l, 0, 1e15), b: clamp(d.b, 0, 1e9), k: clamp(d.k, 0, 1e12), r: String(d.r || '').slice(0, 12), u: Date.now() };
      dirty = true;
    } else if (m.t === 'rq') {
      const n = clamp(m.n || 15, 1, 50);
      const list = Object.values(rank).sort((a, b) => b.l - a.l).slice(0, n).map(({ n, l, b, k, r }) => ({ n, l, b, k, r }));
      send(c, { t: 'rr', q: m.q, list });
    }
  });
  ws.on('close', () => {
    if (room.get(id) === c) room.delete(id);
    others(room, c, { t: 'left', id });
    if (!room.size) rooms.delete(rn);
  });
  ws.on('error', () => {});
});

setInterval(() => { for (const room of rooms.values()) for (const c of room.values()) c.tok = RATE; }, 1000).unref();
setInterval(() => {
  for (const room of rooms.values()) for (const c of room.values()) {
    if (!c.alive) { c.ws.terminate(); continue; }
    c.alive = false; try { c.ws.ping(); } catch (_) {}
  }
}, 30000).unref();

server.listen(PORT, () => {
  console.log('멀티 서버 시작: 포트 ' + PORT);
  if (!ADMIN_KEY) console.log('알림: ADMIN_KEY 가 설정되지 않았다. 관리자 밴 기능은 이름(' + ADMIN_NAME + ')만 확인한다. 비밀번호를 설정하는 것을 권장한다.');
});
