/*
 * Сервер комнат для «Битвы отрядов» (до 8 игроков, 4 на 4).
 * Работает на Node.js + WebSocket. Открой ссылку сервера в браузере: должно быть написано "ok".
 *
 * Что делает сервер:
 *  - держит комнаты по коду, раздаёт игрокам команды A/B (по 4 человека),
 *  - принимает позицию каждого игрока и рассылает всем остальным 15 раз в секунду (одним пакетом),
 *  - сам считает здоровье и убийства (клиент присылает только «попал»), чтобы нельзя было просто написать себе 200 HP,
 *  - пересылает события (выстрел, упал, подняли, граната, смена оружия) и чат.
 *
 * Сообщения клиент -> сервер (JSON):
 *  {t:'join', room:'ABC12', name:'Asan', fi:'wolf', team:'A'|'B' (необязательно), uid:'...'}
 *  {t:'s', x,z,y,pe,sp,st,w,fi,h,rl,hl,dn}        позиция и состояние, слать ~15 раз в секунду
 *  {t:'hit', to:'<id>', dmg:35, hs:0|1}           я попал в игрока
 *  {t:'heal', v:50}  {t:'ev', k:'fire'|'down'|'rev'|'gren'|'wep'|..., d:{...}}
 *  {t:'chat', m:'текст'}  {t:'start'} (только хозяин)  {t:'ping', n:1}
 * Сообщения сервер -> клиент:
 *  joined, pj (вошёл), pl (вышел), host, snap, hp, kill, ev, chat, start, pong, err
 */
'use strict';
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const TEAM_MAX = 4;            // игроков в команде
const MAX_PLAYERS = TEAM_MAX * 2;
const MAX_ROOMS = 300;
const MAX_HP = 200;
const TICK_MS = 66;            // ~15 раз в секунду
const MSG_PER_SEC = 80;        // защита от спама
const ROOM_IDLE_MS = 30 * 60 * 1000;

const rooms = new Map();
let nextId = 1;

/* ---------- HTTP: ссылка в браузере показывает "ok" ---------- */
const server = http.createServer((req, res) => {
  const h = {
    'Content-Type': 'text/plain; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
    'Cache-Control': 'no-store'
  };
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, h);
    res.end('ok');
  } else if (req.url === '/stats') {
    let players = 0;
    rooms.forEach(r => (players += r.players.size));
    res.writeHead(200, { ...h, 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, players, uptime: Math.round(process.uptime()) }));
  } else {
    res.writeHead(404, h);
    res.end('not found');
  }
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });

/* ---------- вспомогательное ---------- */
const num = (v, lo, hi, def = 0) => (typeof v === 'number' && isFinite(v) ? Math.min(hi, Math.max(lo, v)) : def);
const r3 = x => Math.round(x * 1000) / 1000;
const cleanCode = c => String(c || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
const cleanName = n => String(n || 'Игрок').replace(/[<>&"]/g, '').slice(0, 16) || 'Игрок';
function send(ws, obj) {
  if (ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (e) { /* соединение закрыто */ }
  }
}
function broadcast(room, obj, exceptId) {
  const s = JSON.stringify(obj);
  room.players.forEach(p => {
    if (p.id !== exceptId && p.ws.readyState === 1) {
      try { p.ws.send(s); } catch (e) { /* ignore */ }
    }
  });
}
function teamCount(room, team) {
  let n = 0;
  room.players.forEach(p => { if (p.team === team) n++; });
  return n;
}
function pickTeam(room, want) {
  if ((want === 'A' || want === 'B') && teamCount(room, want) < TEAM_MAX) return want;
  const a = teamCount(room, 'A'), b = teamCount(room, 'B');
  if (a >= TEAM_MAX && b >= TEAM_MAX) return null;
  return a <= b ? 'A' : 'B';
}
function publicInfo(p) {
  return { id: p.id, name: p.name, team: p.team, fi: p.fi, hp: p.hp, dead: p.dead ? 1 : 0 };
}

/* ---------- подключения ---------- */
wss.on('connection', ws => {
  ws.isAlive = true;
  ws.meta = null;               // {room, player}
  ws.cnt = 0;
  ws.cntT = Date.now();

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', raw => {
    // защита от спама
    const now = Date.now();
    if (now - ws.cntT > 1000) { ws.cnt = 0; ws.cntT = now; }
    if (++ws.cnt > MSG_PER_SEC) return;

    let m;
    try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'ping') { send(ws, { t: 'pong', n: m.n || 0 }); return; }

    if (m.t === 'join') { onJoin(ws, m); return; }

    const meta = ws.meta;
    if (!meta) return;
    const room = meta.room, me = meta.player;
    room.last = now;

    switch (m.t) {
      case 's': {   // состояние игрока
        if (me.dead) return;
        me.s = [
          r3(num(m.x, -5000, 5000)), r3(num(m.z, -5000, 5000)), r3(num(m.y, -10, 10)),
          r3(num(m.pe, -2, 2)), r3(num(m.sp, 0, 30)), num(m.st, 0, 3) | 0,
          String(m.w || '').slice(0, 12), String(m.fi || me.fi).slice(0, 12),
          r3(num(m.h, -5, 200)), m.rl ? 1 : 0, m.hl ? 1 : 0, m.dn ? 1 : 0
        ];
        me.dirty = true;
        break;
      }
      case 'hit': {   // я попал в игрока: урон считает сервер
        if (room.state !== 'play' || me.dead || me.dn) return;
        const v = room.players.get(m.to);
        if (!v || v.dead || v.team === me.team) return;
        if (now - me.hitT < 25) return;           // не чаще 40 попаданий в секунду
        me.hitT = now;
        const dmg = num(m.dmg, 1, 200);
        v.hp = Math.max(0, v.hp - dmg);
        broadcast(room, { t: 'hp', id: v.id, hp: v.hp, by: me.id, hs: m.hs ? 1 : 0 });
        if (v.hp <= 0) {
          v.dead = true;
          me.kills++;
          broadcast(room, { t: 'kill', id: v.id, by: me.id, hs: m.hs ? 1 : 0, kills: me.kills });
          checkRound(room);
        }
        break;
      }
      case 'heal': {
        if (me.dead) return;
        me.hp = Math.min(MAX_HP, me.hp + num(m.v, 0, 200));
        broadcast(room, { t: 'hp', id: me.id, hp: me.hp, by: me.id });
        break;
      }
      case 'ev': {   // выстрел, упал, подняли, граната и т.п. просто пересылаем остальным
        const k = String(m.k || '').slice(0, 12);
        if (!k) return;
        let d = m.d;
        if (d && JSON.stringify(d).length > 400) d = null;
        broadcast(room, { t: 'ev', from: me.id, k, d: d === undefined ? null : d }, me.id);
        break;
      }
      case 'chat': {
        const text = String(m.m || '').slice(0, 120);
        if (text) broadcast(room, { t: 'chat', from: me.id, name: me.name, m: text });
        break;
      }
      case 'start': {   // начать матч (только хозяин комнаты)
        if (room.host !== me.id || room.state === 'play') return;
        startRound(room);
        break;
      }
      default: break;
    }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

function onJoin(ws, m) {
  if (ws.meta) return;
  const code = cleanCode(m.room);
  if (code.length < 3) { send(ws, { t: 'err', m: 'Код комнаты: от 3 до 8 букв или цифр' }); return; }
  let room = rooms.get(code);
  if (!room) {
    if (rooms.size >= MAX_ROOMS) { send(ws, { t: 'err', m: 'Сервер переполнен, попробуй позже' }); return; }
    room = { code, players: new Map(), host: null, state: 'lobby', round: 0, score: { A: 0, B: 0 }, last: Date.now() };
    rooms.set(code, room);
  }
  if (room.players.size >= MAX_PLAYERS) { send(ws, { t: 'err', m: 'Комната полная (8 игроков)' }); return; }
  if (room.state === 'play') { send(ws, { t: 'err', m: 'Матч уже идёт' }); return; }
  // тот же игрок зашёл второй раз: выкидываем старое соединение
  room.players.forEach(p => { if (m.uid && p.uid === String(m.uid)) { try { p.ws.close(); } catch (e) { /* */ } } });
  const team = pickTeam(room, m.team);
  if (!team) { send(ws, { t: 'err', m: 'Обе команды заполнены' }); return; }
  const p = {
    id: 'p' + (nextId++), uid: String(m.uid || '').slice(0, 24), ws, name: cleanName(m.name),
    team, fi: String(m.fi || '').slice(0, 12), hp: MAX_HP, dead: false, dn: 0, kills: 0,
    s: null, dirty: false, hitT: 0
  };
  room.players.set(p.id, p);
  if (!room.host) room.host = p.id;
  ws.meta = { room, player: p };
  send(ws, {
    t: 'joined', id: p.id, team, host: room.host, room: code, state: room.state,
    players: Array.from(room.players.values()).map(publicInfo)
  });
  broadcast(room, { t: 'pj', p: publicInfo(p) }, p.id);
}

function leave(ws) {
  const meta = ws.meta;
  if (!meta) return;
  ws.meta = null;
  const room = meta.room, p = meta.player;
  room.players.delete(p.id);
  broadcast(room, { t: 'pl', id: p.id });
  if (room.players.size === 0) { rooms.delete(room.code); return; }
  if (room.host === p.id) {
    room.host = room.players.keys().next().value;
    broadcast(room, { t: 'host', id: room.host });
  }
  if (room.state === 'play') checkRound(room);
}

/* ---------- раунды ---------- */
function startRound(room) {
  room.state = 'play';
  room.round++;
  room.players.forEach(p => { p.hp = MAX_HP; p.dead = false; p.dn = 0; p.s = null; });
  broadcast(room, { t: 'start', round: room.round, score: room.score });
}
function checkRound(room) {
  if (room.state !== 'play') return;
  let a = 0, b = 0;
  room.players.forEach(p => { if (!p.dead) { if (p.team === 'A') a++; else b++; } });
  if (a > 0 && b > 0) return;
  const win = a > 0 ? 'A' : b > 0 ? 'B' : null;
  if (win) room.score[win]++;
  room.state = 'lobby';
  broadcast(room, { t: 'round', win, score: room.score, round: room.round });
}

/* ---------- рассылка позиций пакетом ---------- */
setInterval(() => {
  rooms.forEach(room => {
    if (room.state !== 'play') return;
    const snap = {};
    let any = false;
    room.players.forEach(p => {
      if (p.dirty && p.s) { snap[p.id] = p.s; p.dirty = false; any = true; }
    });
    if (any) broadcast(room, { t: 'snap', p: snap });
  });
}, TICK_MS);

/* ---------- обрыв связи и чистка ---------- */
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) { ws.terminate(); return; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { /* */ }
  });
  const now = Date.now();
  rooms.forEach((room, code) => { if (now - room.last > ROOM_IDLE_MS) rooms.delete(code); });
}, 15000);

server.listen(PORT, () => console.log('FF squad server on port ' + PORT));
