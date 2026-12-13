'use strict';
/* Игровой сервер комнат (Free Fire-стиль) v2: дуэль, битва отрядов, королевская битва.
   Один процесс, WebSocket. Комнаты хранятся только в памяти.
   Что нового в v2:
   - слоты игроков (ps): у каждого игрока стабильный номер 0..N-1 (0 = хозяин);
   - сообщение g: адресная пересылка игровых данных (to: 'all' | 'h' | номер слота);
   - сообщение gone: сообщает, что игрок вышел во время матча;
   - быстрый поиск (quick): ищет открытую комнату нужного режима, а если за FILL_MS
     (12 секунд) не набрался полный состав, матч стартует сам, а недостающих добавляют боты. */
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const FILL_MS = +process.env.FILL_MS || 12000;   /* ждать живых игроков, потом стартовать с ботами */
const MODES = { duel: 2, rank: 2, squad: 4, br: 30 };    /* вместимость по умолчанию */
const SQUAD_MIN = 2, SQUAD_MAX = 4;                       /* размер отряда выбирает хозяин */
const MAX_ROOMS = 300;
const MAX_CONN = 400;
const MAX_MSG = 16384;                 /* снимок боя больше обычного сообщения */
const RATE = 70, BURST = 140;          /* сообщений в секунду / запас на всплеск */
const IDLE_MS = 30 * 60 * 1000;
const CODE_CH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const rooms = new Map();
let conns = 0;

function code() {
  for (let k = 0; k < 50; k++) {
    let c = '';
    for (let i = 0; i < 5; i++) c += CODE_CH[(Math.random() * CODE_CH.length) | 0];
    if (!rooms.has(c)) return c;
  }
  return null;
}
const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').slice(0, n);
const send = (ws, o) => { if (ws.readyState === 1) { try { ws.send(typeof o === 'string' ? o : JSON.stringify(o)); } catch (e) {} } };
const roleOf = (i) => (i === 0 ? 'h' : i === 1 ? 'g' : 'p' + (i + 1));

const members = (r) => r.slots.filter(Boolean);
const slotOf = (r, ws) => r.slots.findIndex(p => p && p.ws === ws);

function publicRoom(r) {
  const ps = r.slots.map(p => (p ? { id: p.uid, n: p.name, role: roleOf(r.slots.indexOf(p)) } : null));
  while (ps.length && ps[ps.length - 1] === null) ps.pop();       /* хвост из пустых слотов не нужен */
  const h = r.slots[0] ? { id: r.slots[0].uid, n: r.slots[0].name } : null;
  const g = r.slots[1] ? { id: r.slots[1].uid, n: r.slots[1].name } : null;
  return { code: r.code, cfg: r.cfg, st: r.st, size: r.size, h, g, ps, n: members(r).length,
           fill: r.fillAt && r.st === 'wait' ? Math.max(0, r.fillAt - Date.now()) : 0 };
}
function broadcast(r, o, except) {
  const s = typeof o === 'string' ? o : JSON.stringify(o);
  for (const p of members(r)) if (p.ws !== except) send(p.ws, s);
}
function pushRoom(r) { broadcast(r, { t: 'room', room: publicRoom(r) }); }

function newRoom(cfg, ws, pass, pub) {
  const mode = MODES[cfg.mode] ? cfg.mode : 'duel';
  let size = MODES[mode];
  if (mode === 'squad') size = Math.max(SQUAD_MIN, Math.min(SQUAD_MAX, +cfg.size || SQUAD_MAX));
  const c = code(); if (!c) return null;
  const r = {
    code: c, size, st: 'wait', slots: new Array(size).fill(null), pass: pass || '', last: Date.now(),
    pub: !!pub, fillAt: 0,
    cfg: { mode, size, rounds: Math.max(1, Math.min(15, +cfg.rounds || 7)), hs: cfg.hs ? 1 : 0,
           style: clean(cfg.style, 8) || 'def', zone: cfg.zone ? 1 : 0, abil: cfg.abil === 0 || cfg.abil === false ? 0 : 1,
           name: clean(cfg.name, 20), lock: pass ? 1 : 0, quick: pub ? 1 : 0 }
  };
  if (pub) r.fillAt = Date.now() + FILL_MS;
  rooms.set(c, r);
  return r;
}
function seat(r, ws) {                  /* посадить игрока в первый свободный слот */
  const i = r.slots.findIndex(p => !p);
  if (i < 0) return -1;
  r.slots[i] = { ws, uid: ws.uid, name: ws.name };
  ws.room = r; r.last = Date.now();
  return i;
}
function startRoom(r) {
  if (r.st !== 'wait') return;
  r.st = 'play'; r.startAt = Date.now(); r.fillAt = 0;
  pushRoom(r);
}
function closeRoom(r, reason) {
  broadcast(r, { t: 'closed', reason });
  for (const p of members(r)) p.ws.room = null;
  rooms.delete(r.code);
}
function removePlayer(ws) {
  const r = ws.room; if (!r) return;
  ws.room = null;
  const i = slotOf(r, ws); if (i < 0) return;
  r.slots[i] = null;
  if (i === 0 || members(r).length === 0) { closeRoom(r, 'host_left'); return; }   /* хозяин ушёл - комната закрывается */
  if (r.st === 'play') broadcast(r, { t: 'gone', i });
  broadcast(r, { t: 'left', role: roleOf(i), i });
  pushRoom(r);
}

const server = http.createServer((req, res) => {
  const h = { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };
  if (req.url === '/' || req.url.startsWith('/health')) {
    res.writeHead(200, h);
    res.end(JSON.stringify({ ok: true, name: 'ff-game-server', v: 2, rooms: rooms.size, players: conns, up: Math.round(process.uptime()) }));
  } else { res.writeHead(404, h); res.end('{"ok":false}'); }
});
const wss = new WebSocketServer({ server, maxPayload: MAX_MSG, perMessageDeflate: false });

wss.on('connection', (ws) => {
  if (conns >= MAX_CONN) { send(ws, { t: 'error', e: 'busy' }); ws.close(); return; }
  conns++;
  ws.room = null; ws.alive = true; ws.tokens = BURST; ws.tokAt = Date.now(); ws.uid = ''; ws.name = '';
  send(ws, { t: 'hello', v: 2, modes: MODES, fill: FILL_MS });
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', (raw) => {
    const now = Date.now();
    ws.tokens = Math.min(BURST, ws.tokens + (now - ws.tokAt) / 1000 * RATE); ws.tokAt = now;
    if (--ws.tokens < 0) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    const room = ws.room;
    if (room) room.last = now;
    const who = () => (room ? slotOf(room, ws) : -1);

    switch (m.t) {
      case 'ping': send(ws, { t: 'pong', c: m.c, s: now }); break;

      case 'create': {
        if (room) return send(ws, { t: 'error', e: 'already_in_room' });
        if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'error', e: 'server_full' });
        ws.uid = clean(m.uid, 24); ws.name = clean(m.name, 16) || 'Игрок';
        const r = newRoom((m.cfg && typeof m.cfg === 'object') ? m.cfg : {}, ws, m.pass ? clean(m.pass, 12) : '', false);
        if (!r) return send(ws, { t: 'error', e: 'server_full' });
        seat(r, ws);
        send(ws, { t: 'created', code: r.code, role: 'h', i: 0 });
        pushRoom(r);
        break;
      }

      case 'join': {
        if (room) return send(ws, { t: 'error', e: 'already_in_room' });
        const r = rooms.get(clean(m.code, 5).toUpperCase());
        if (!r) return send(ws, { t: 'error', e: 'no_room' });
        if (r.pass && r.pass !== clean(m.pass, 12)) return send(ws, { t: 'error', e: 'bad_pass' });
        if (r.st !== 'wait') return send(ws, { t: 'error', e: 'already_started' });
        ws.uid = clean(m.uid, 24); ws.name = clean(m.name, 16) || 'Игрок';
        const i = seat(r, ws);
        if (i < 0) return send(ws, { t: 'error', e: 'room_full' });
        send(ws, { t: 'joined', code: r.code, role: roleOf(i), i });
        pushRoom(r);
        break;
      }

      case 'quick': {                       /* быстрый поиск: войти в открытую комнату или создать свою */
        if (room) return send(ws, { t: 'error', e: 'already_in_room' });
        const mode = MODES[m.mode] ? m.mode : 'duel';
        ws.uid = clean(m.uid, 24); ws.name = clean(m.name, 16) || 'Игрок';
        let r = null;
        for (const x of rooms.values()) {
          if (x.pub && x.st === 'wait' && x.cfg.mode === mode && x.slots.some(p => !p) && now < x.fillAt) { r = x; break; }
        }
        if (r) {
          const i = seat(r, ws);
          send(ws, { t: 'joined', code: r.code, role: roleOf(i), i, quick: 1 });
        } else {
          if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'error', e: 'server_full' });
          r = newRoom(Object.assign({ mode }, (m.cfg && typeof m.cfg === 'object') ? m.cfg : {}), ws, '', true);
          if (!r) return send(ws, { t: 'error', e: 'server_full' });
          seat(r, ws);
          send(ws, { t: 'created', code: r.code, role: 'h', i: 0, quick: 1 });
        }
        if (!r.slots.some(p => !p)) startRoom(r); else pushRoom(r);   /* состав полный - старт сразу */
        break;
      }

      case 'start': {                       /* только хозяин запускает матч */
        if (!room) return;
        if (who() !== 0) return send(ws, { t: 'error', e: 'not_host' });
        if (members(room).length < 2 && room.cfg.mode !== 'br') return send(ws, { t: 'error', e: 'need_players' });
        startRoom(room);
        break;
      }

      case 'cfg': {                         /* хозяин меняет настройки до старта */
        if (!room || room.st !== 'wait' || who() !== 0 || !m.cfg || typeof m.cfg !== 'object') return;
        const c = m.cfg;
        if (c.rounds != null) room.cfg.rounds = Math.max(1, Math.min(15, +c.rounds || 7));
        if (c.hs != null) room.cfg.hs = c.hs ? 1 : 0;
        if (c.style != null) room.cfg.style = clean(c.style, 8) || 'def';
        if (c.zone != null) room.cfg.zone = c.zone ? 1 : 0;
        if (c.abil != null) room.cfg.abil = c.abil ? 1 : 0;
        pushRoom(room);
        break;
      }

      case 'chat': {
        if (!room) return;
        const i = who(); if (i < 0) return;
        const text = clean(m.text, 80); if (!text) return;
        broadcast(room, { t: 'chat', n: room.slots[i].name, text, role: roleOf(i), i });
        break;
      }

      case 'rt': {                          /* дуэль: положение игрока -> всем остальным */
        if (!room || room.st !== 'play' || !m.p || typeof m.p !== 'object') return;
        const i = who(); if (i < 0) return;
        broadcast(room, { t: 'rt', from: roleOf(i), p: m.p }, ws);
        break;
      }

      case 'ev': {                          /* дуэль: урон -> всем остальным (ограничен) */
        if (!room || room.st !== 'play' || !m.ev || typeof m.ev !== 'object') return;
        const i = who(); if (i < 0) return;
        const ev = { n: m.ev.n | 0, d: Math.max(0, Math.min(250, +m.ev.d || 0)), h: m.ev.h ? 1 : 0 };
        broadcast(room, { t: 'ev', from: roleOf(i), ev }, ws);
        break;
      }

      case 'g': {                           /* отряд/БР: игровые данные. to: 'all' | 'h' | номер слота */
        if (!room || room.st !== 'play' || m.d == null || typeof m.d !== 'object') return;
        const i = who(); if (i < 0) return;
        const out = JSON.stringify({ t: 'g', i, d: m.d });
        if (m.to === 'all') { for (const p of members(room)) if (p.ws !== ws) send(p.ws, out); }
        else if (m.to === 'h') { const p = room.slots[0]; if (p && p.ws !== ws) send(p.ws, out); }
        else if (Number.isInteger(m.to) && m.to >= 0 && m.to < room.size) { const p = room.slots[m.to]; if (p && p.ws !== ws) send(p.ws, out); }
        break;
      }

      case 'leave': removePlayer(ws); send(ws, { t: 'left_ok' }); break;
    }
  });

  ws.on('close', () => { conns--; removePlayer(ws); });
  ws.on('error', () => {});
});

/* пульс: убираем «мёртвые» соединения; заодно сервер не засыпает, пока кто-то в игре */
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch (e) {}
  }
}, 20000);
/* быстрый поиск: время вышло (12 c) - стартуем, недостающих добавят боты; зависшие комнаты удаляем */
setInterval(() => {
  const now = Date.now();
  for (const r of [...rooms.values()]) {
    if (r.st === 'wait' && r.fillAt && now >= r.fillAt) startRoom(r);
    if (now - r.last > IDLE_MS) closeRoom(r, 'idle');
  }
}, 250);

server.listen(PORT, '0.0.0.0', () => console.log('ff-game-server v2 слушает порт ' + PORT));
