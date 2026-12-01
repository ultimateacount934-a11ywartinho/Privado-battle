'use strict';
/**
 * BATTLE PRIVS - servidor online
 * - Serve o index.html
 * - WebSocket no mesmo host/porta (o cliente conecta em location.host)
 * - Lobby com contagem de 15s, partidas de até 12 jogadores (duelo 1x1 = 2)
 * - Relay das mensagens do jogo (o 1º jogador é o "host" que simula os bots)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const LOBBY_SECONDS = 15;
const MAX_PLAYERS = 12;
const MAX_DUEL = 2;
const MSG_PER_SEC = 250; // limite por conexão (anti-flood)

// ---------- HTTP (estático) ----------
const htmlPath = path.join(__dirname, 'index.html');
let html = fs.readFileSync(htmlPath);
let htmlGz = zlib.gzipSync(html, { level: 9 });
if (process.env.NODE_ENV !== 'production') {
  fs.watchFile(htmlPath, () => {
    try { html = fs.readFileSync(htmlPath); htmlGz = zlib.gzipSync(html, { level: 9 }); } catch (e) {}
  });
}

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', Vary: 'Accept-Encoding' };
    if (gz) h['Content-Encoding'] = 'gzip';
    res.writeHead(200, h);
    return res.end(gz ? htmlGz : html);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

// ---------- Estado ----------
let nextId = 1;
const clients = new Map(); // id -> client
const lobbies = new Map(); // key -> lobby
const matches = new Map(); // id -> match

const num = (v, lo = -1e6, hi = 1e6) => (typeof v === 'number' && isFinite(v) ? Math.min(hi, Math.max(lo, v)) : 0);
const v3 = a => Array.isArray(a) && a.length === 3 && a.every(n => typeof n === 'number' && isFinite(n));
const send = (c, o) => { if (c && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const sendAll = (list, o, except) => {
  const s = JSON.stringify(o);
  for (const c of list) if (c !== except && c.ws.readyState === 1) c.ws.send(s);
};

// ---------- Lobby ----------
function lobbyKey(c) { return `${c.m}|${c.du}|${c.dq}`; }
function needsTwo(l) { return l.m === 3 || l.du === 1; }

function joinLobby(c, j) {
  leave(c);
  c.n = String(j.n || 'Jogador').slice(0, 12) || 'Jogador';
  c.skin = (Number(j.skin) | 0) || 0;
  if (c.skin < 0) c.skin = 0;
  c.m = Math.max(0, Math.min(4, Number(j.m) | 0));
  c.du = (j.du || c.m === 4) ? 1 : 0;
  c.dq = j.dq ? 1 : 0;
  c.comp = c.m === 1 ? 1 : 0;

  const key = lobbyKey(c);
  let l = lobbies.get(key);
  if (!l) {
    l = { key, m: c.m, du: c.du, dq: c.dq, comp: c.comp, players: [], left: LOBBY_SECONDS, timer: null };
    lobbies.set(key, l);
    l.timer = setInterval(() => tickLobby(l), 1000);
  }
  l.players.push(c);
  c.lobby = l;

  const cap = l.du ? MAX_DUEL : MAX_PLAYERS;
  if (l.players.length >= cap && (l.du || l.m === 3 || l.players.length >= MAX_PLAYERS)) return startMatch(l);
  sendAll(l.players, { t: 'lobby', left: l.left, n: l.players.length });
}

function tickLobby(l) {
  l.left--;
  if (l.left <= 0) {
    if (needsTwo(l) && l.players.length < 2) l.left = LOBBY_SECONDS; // espera mais gente
    else return startMatch(l);
  }
  sendAll(l.players, { t: 'lobby', left: l.left, n: l.players.length });
}

function closeLobby(l) {
  clearInterval(l.timer);
  if (lobbies.get(l.key) === l) lobbies.delete(l.key);
}

function startMatch(l) {
  closeLobby(l);
  const players = l.players.slice(0, l.du ? MAX_DUEL : MAX_PLAYERS);
  if (!players.length) return;
  const match = { id: nextId++, players: players.slice(), host: players[0], du: l.du };
  matches.set(match.id, match);
  for (const p of players) { p.lobby = null; p.match = match; }
  sendAll(players, {
    t: 'start',
    seed: (Math.random() * 1e9) | 0,
    c: l.comp, du: l.du, dq: l.dq,
    host: match.host.id,
    ps: players.map(p => ({ id: p.id, n: p.n, skin: p.skin }))
  });
}

// ---------- Saída ----------
function leave(c) {
  const l = c.lobby;
  if (l) {
    l.players = l.players.filter(p => p !== c);
    c.lobby = null;
    if (!l.players.length) closeLobby(l);
    else sendAll(l.players, { t: 'lobby', left: l.left, n: l.players.length });
  }
  const m = c.match;
  if (m) {
    m.players = m.players.filter(p => p !== c);
    c.match = null;
    if (!m.players.length) { matches.delete(m.id); return; }
    sendAll(m.players, { t: 'left', id: c.id });
    if (m.host === c) {
      m.host = m.players[0];
      sendAll(m.players, { t: 'host', id: m.host.id });
    }
  }
}

// ---------- Relay do jogo ----------
function onGame(c, m) {
  const match = c.match;
  if (!match) return;
  const others = match.players;
  switch (m.t) {
    case 'p':
      sendAll(others, { t: 'p', id: c.id, x: num(m.x), y: num(m.y), z: num(m.z), yaw: num(m.yaw, -100, 100), w: num(m.w, 0, 50) | 0, n: m.n ? 1 : 0, c: m.c ? 1 : 0 }, c);
      break;
    case 'b':
      if (match.host !== c || !Array.isArray(m.a)) return;
      sendAll(others, { t: 'b', a: m.a.slice(0, 40) }, c);
      break;
    case 'f':
      if (!v3(m.a) || !v3(m.b)) return;
      sendAll(others, { t: 'f', a: m.a, b: m.b, w: typeof m.w === 'number' ? m.w : -1 }, c);
      break;
    case 'pk':
      sendAll(others, { t: 'pk', i: num(m.i, 0, 1e5) | 0 }, c);
      break;
    case 'dmg': {
      const to = others.find(p => p.id === String(m.to));
      if (to && to !== c) send(to, { t: 'dmg', from: c.id, d: num(m.d, 0, 100), bot: m.bot ? 1 : 0 });
      break;
    }
    case 'hit':
      if (match.host !== c) send(match.host, { t: 'hit', from: c.id, i: num(m.i, 0, 1e5) | 0, d: num(m.d, 0, 100) });
      else send(c, { t: 'hit', from: c.id, i: num(m.i, 0, 1e5) | 0, d: num(m.d, 0, 100) });
      break;
    case 'd':
      sendAll(others, { t: 'd', id: c.id, by: m.by == null ? 0 : String(m.by) }, c);
      break;
    case 'em':
      sendAll(others, { t: 'em', id: c.id, k: (Number(m.k) | 0) & 3 }, c);
      break;
    case 'rv':
      if (!v3(m.p)) return;
      sendAll(others, { t: 'rv', id: c.id, a: m.a ? 1 : 0, i: m.a ? num(m.i, 0, 1e5) | 0 : String(m.i), p: m.p }, c);
      break;
  }
}

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024, perMessageDeflate: false });

wss.on('connection', ws => {
  const c = { id: String(nextId++), ws, n: 'Jogador', skin: 0, m: 0, du: 0, dq: 0, comp: 0, lobby: null, match: null, alive: true, tokens: MSG_PER_SEC, ts: Date.now() };
  clients.set(c.id, c);
  send(c, { t: 'hi', id: c.id });

  ws.on('pong', () => { c.alive = true; });
  ws.on('message', data => {
    const now = Date.now();
    c.tokens = Math.min(MSG_PER_SEC, c.tokens + ((now - c.ts) / 1000) * MSG_PER_SEC);
    c.ts = now;
    if (--c.tokens < 0) return;
    let m;
    try { m = JSON.parse(data); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'join') joinLobby(c, m);
    else if (m.t === 'leave') leave(c);
    else onGame(c, m);
  });
  const bye = () => { leave(c); clients.delete(c.id); };
  ws.on('close', bye);
  ws.on('error', () => {});
});

// derruba conexões mortas (também mantém o proxy da hospedagem acordado)
setInterval(() => {
  for (const c of clients.values()) {
    if (!c.alive) { c.ws.terminate(); continue; }
    c.alive = false;
    try { c.ws.ping(); } catch (e) {}
  }
}, 25000);

server.listen(PORT, () => console.log(`BATTLE PRIVS online na porta ${PORT}`));
