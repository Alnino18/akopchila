// Akopchila online server: accounts, friends, rooms, authoritative game, chat and WebRTC signalling.
// Run:  node server.js   then open http://localhost:3000
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const DATA = path.join(ROOT, 'data');
const USERS_FILE = path.join(DATA, 'users.json');
const LIMIT = 108;
const SUITS = ['♠', '♥', '♣', '♦'];
const R36 = ['6', '7', '8', '9', '10', 'J', 'Q', 'K', 'A'];
const R52 = ['2', '3', '4', '5'].concat(R36);
const POINTS = { J: 2, Q: 20, K: 4, A: 11 };
const BOTS = ['Anvar', 'Dilnoza', 'Sardor', 'Malika', 'Jasur'];
const MIME = { '.html': 'text/html; charset=utf-8', '.png': 'image/png', '.js': 'text/javascript', '.css': 'text/css', '.webmanifest': 'application/manifest+json' };

/* ---------- storage ---------- */
let users = {};
let pool = null;          // Postgres when DATABASE_URL is set, otherwise data/users.json
let fire = null;          // Firestore when FIREBASE_SERVICE_ACCOUNT is set (takes priority)
const snap = {};          // login -> last JSON written to the database
async function loadUsers() {
  const key = process.env.FIREBASE_SERVICE_ACCOUNT;
  if (key) {   // the service-account JSON, pasted as is or base64-encoded
    const { initializeApp, cert } = require('firebase-admin/app');
    const { getFirestore } = require('firebase-admin/firestore');
    const sa = JSON.parse(key.trim()[0] === '{' ? key : Buffer.from(key, 'base64').toString('utf8'));
    fire = getFirestore(initializeApp({ credential: cert(sa) })).collection('akopchila_users');   // own collection, so a shared Firebase project's data is never touched
    const docs = await fire.get();
    docs.forEach(d => { users[d.id] = d.data(); snap[d.id] = JSON.stringify(users[d.id]); });
    console.log('Firestore: ' + docs.size + ' users loaded');
    return;
  }
  const url = process.env.DATABASE_URL;
  if (!url) { try { users = JSON.parse(fs.readFileSync(USERS_FILE, 'utf8')); } catch (e) {} return; }
  const { Pool } = require('pg');
  pool = new Pool({ connectionString: url, max: 3, ssl: /render\.com/.test(url) ? { rejectUnauthorized: false } : false });
  await pool.query('CREATE TABLE IF NOT EXISTS users (login text PRIMARY KEY, data jsonb NOT NULL)');
  const r = await pool.query('SELECT login, data FROM users');
  r.rows.forEach(x => { users[x.login] = x.data; snap[x.login] = JSON.stringify(x.data); });
  console.log('Postgres: ' + r.rows.length + ' users loaded');
}
let saveT = null;
function saveUsers() {
  clearTimeout(saveT);
  saveT = setTimeout(() => {
    if (!pool && !fire) { fs.mkdirSync(DATA, { recursive: true }); return fs.writeFileSync(USERS_FILE, JSON.stringify(users)); }
    for (const l in users) {
      const j = JSON.stringify(users[l]);
      if (snap[l] === j) continue;
      snap[l] = j;
      (fire ? fire.doc(l).set(JSON.parse(j)) : pool.query('INSERT INTO users (login, data) VALUES ($1, $2) ON CONFLICT (login) DO UPDATE SET data = $2', [l, j]))
        .catch(e => { delete snap[l]; console.error('db save', e.message); });
    }
  }, 200);
}
const hashPw = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const sha = x => crypto.createHash('sha256').update(String(x)).digest('hex');   // only a hash of the session token is stored
const online = new Map();   // login -> ws
const rooms = new Map();    // id -> room
let roomSeq = 1;

/* ---------- static files ---------- */
const server = http.createServer((req, res) => {
  let p = decodeURIComponent(req.url.split('?')[0]);
  if (p === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (p === '/') p = '/index.html';
  const file = path.normalize(path.join(ROOT, p));
  const ok = ['index.html', 'manifest.webmanifest', 'sw.js'].some(f => file === path.join(ROOT, f)) || file.startsWith(path.join(ROOT, 'assets') + path.sep);
  if (!ok || !fs.existsSync(file)) { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
  fs.createReadStream(file).pipe(res);
});

/* ---------- helpers ---------- */
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const err = (ws, m) => send(ws, { t: 'err', m });
const pts = c => c.r === '9' ? 0 : POINTS[c.r] || +c.r;   // a nine left in hand costs nothing
const txt = c => c.r + c.s;
function shuffle(a) { for (let i = a.length - 1; i > 0; i--) { const j = crypto.randomInt(i + 1); [a[i], a[j]] = [a[j], a[i]]; } return a; }
const avaOf = login => [...login].reduce((s, ch) => s + ch.charCodeAt(0), 0) % 6;

function meInfo(login) {
  const u = users[login];
  return { t: 'me', login, friends: u.friends.map(f => ({ login: f, on: online.has(f) })), req: u.req };
}
function pushMe(login) { if (online.has(login)) send(online.get(login), meInfo(login)); }
function notifyFriends(login) { (users[login] ? users[login].friends : []).forEach(pushMe); }

function roomList() {
  return [...rooms.values()].filter(r => r.state === 'wait').map(r => ({
    id: r.id, host: r.host, n: r.opts.n, have: r.seats.length, deck: r.opts.deck, hand: r.opts.hand, speed: r.opts.speed, lock: !!r.pass, tour: !!r.tour
  }));
}
function pushRooms() { const m = { t: 'rooms', list: roomList() }; online.forEach(ws => { if (!ws.room) send(ws, m); }); }
function humans(r) { return r.seats.filter(s => !s.bot && online.has(s.login)); }
function toRoom(r, o) { humans(r).forEach(s => send(online.get(s.login), o)); }
function pushRoom(r) {
  r.seats.forEach((s, i) => {
    if (s.bot || !online.has(s.login)) return;
    send(online.get(s.login), { t: 'room', id: r.id, code: r.code, host: r.host, opts: r.opts, lock: !!r.pass, tour: r.tour ? r.tour.games : 0, state: r.state, you: i,
      seats: r.seats.map(x => ({ name: x.name, bot: x.bot, ava: x.ava, login: x.bot ? null : x.login })) });
  });
}

/* ---------- game engine (authoritative) ---------- */
function canPlay(g, c) {
  if (g.pending) return c.r === g.pendRank;
  const top = g.pile[g.pile.length - 1];
  return c.r === 'Q' || c.s === g.suit || c.r === top.r;
}
function draw(g, p, n) {
  let k = 0;
  for (; k < n; k++) {
    if (!g.deck.length) { const top = g.pile.pop(); g.deck = shuffle(g.pile); g.pile = [top]; }
    if (!g.deck.length) break;
    p.hand.push(g.deck.pop());
  }
  return k;
}
function pushState(r) {
  const g = r.game, N = r.seats.length;
  r.seats.forEach((s, i) => {
    if (s.bot || !online.has(s.login)) return;
    const order = r.seats.map((_, k) => r.seats[(i + k) % N]);
    send(online.get(s.login), {
      t: 'state', round: g.round, you: i, cur: (g.cur - i + N) % N, busy: g.busy, top: g.pile[g.pile.length - 1], pile: g.pile.slice(-6), pileN: g.pile.length, suit: g.suit, deckN: g.deck.length,
      pending: g.pending, pendRank: g.pendRank, mustCover: g.mustCover, hasDrawn: g.hasDrawn, msg: g.msg, hand: s.hand, secs: r.opts.speed === 'f' ? 12 : 30,
      players: order.map(x => ({ name: x.name, ava: x.ava, score: x.score, n: x.hand.length, gift: x.gift || '', out: !!x.out, login: x.bot ? null : x.login }))
    });
  });
}
// players who reached 108 are out and get skipped
function nextOf(r, i, n) { for (let k = 0; k < n; k++) do { i = (i + 1) % r.seats.length; } while (r.seats[i].out); return i; }
function newRound(r) {
  if (!rooms.has(r.id)) return;
  const g = r.game;
  g.round++;
  g.dealer = nextOf(r, g.dealer, 1);
  const deck = [];
  for (let k = 0; k < (r.opts.deck === 72 ? 2 : 1); k++)   // 72 = two 36-card decks
    for (const s of SUITS) for (const rk of R36) deck.push({ r: rk, s });
  g.deck = shuffle(deck);
  r.seats.forEach(p => p.hand = p.out ? [] : g.deck.splice(0, r.opts.hand));
  g.pile = [g.deck.pop()];
  g.suit = g.pile[0].s;
  g.pending = 0; g.pendRank = ''; g.mustCover = false; g.hasDrawn = false; g.msg = [];
  g.cur = nextOf(r, g.dealer, 1);
  g.fresh = true;   // clients are still showing the deal
  startTurn(r);
}
function later(r, f, ms) { clearTimeout(r.game.timer); r.game.timer = setTimeout(() => { if (rooms.has(r.id) && r.state === 'play') f(r); }, ms); }
function endTurn(r, n) {
  const g = r.game;
  g.mustCover = false; g.busy = true;
  g.cur = nextOf(r, g.cur, n);
  later(r, startTurn, 1000);
}
function startTurn(r) {
  const g = r.game, p = r.seats[g.cur];
  g.hasDrawn = false; g.busy = false;
  if (g.pending && !p.hand.some(c => canPlay(g, c))) {
    const k = draw(g, p, g.pending);
    g.msg = [['drew', { n: p.name, k }]]; g.pending = 0; g.busy = true;
    pushState(r); return endTurn(r, 1);
  }
  pushState(r);
  const absent = p.bot || !online.has(p.login);
  const fresh = g.fresh; g.fresh = false;
  later(r, botMove, absent ? (fresh ? 3200 : 1500) : (r.opts.speed === 'f' ? 12 : 30) * 1000 + 2500);
}
function play(r, p, c, suit) {
  const g = r.game;
  p.hand.splice(p.hand.indexOf(c), 1);
  g.pile.push(c); g.suit = c.s; g.mustCover = false; g.hasDrawn = false; g.busy = true;
  g.msg = [['played', { n: p.name, c: txt(c) }]];
  if (!p.hand.length && c.r !== '8') { pushState(r); return later(r, () => endRound(r, p, c), 1200); }   // a last 8 still has to be covered
  const nx = r.seats[nextOf(r, g.cur, 1)];
  switch (c.r) {
    case 'Q': g.suit = SUITS.includes(suit) ? suit : c.s; g.msg.push(['chose', { n: p.name, s: g.suit }]); break;
    case 'A': g.msg.push(['skip', { n: nx.name }]); pushState(r); return endTurn(r, 2);
    case '8': g.mustCover = true; pushState(r); return later(r, startTurn, 1000);
    case '6': g.pending += 1; g.pendRank = '6'; break;
    case '7': g.pending += 2; g.pendRank = '7'; break;
    case 'K':
      if (c.s === '♠') { const k = draw(g, nx, 5); g.msg.push(['drew', { n: nx.name, k }]); pushState(r); return endTurn(r, 2); }
  }
  pushState(r); endTurn(r, 1);
}
function passTurn(r, p) {
  const g = r.game;
  if (!p.hand.length) { g.busy = true; return endRound(r, p, g.pile[g.pile.length - 1]); }   // deck ran out while covering a last 8
  g.msg = [['passed', { n: p.name }]]; g.busy = true;
  pushState(r); endTurn(r, 1);
}
function botMove(r) {   // also used when a human runs out of time or is disconnected
  const g = r.game, p = r.seats[g.cur];
  let ok = p.hand.filter(c => canPlay(g, c));
  if (!ok.length && !g.pending) {
    // one card at a time, with a pause, so everybody sees the draw before the move
    if ((!g.hasDrawn || g.mustCover) && draw(g, p, 1)) { g.hasDrawn = true; g.msg = [['drew', { n: p.name, k: 1 }]]; pushState(r); return later(r, botMove, 900); }
  }
  if (!ok.length) return passTurn(r, p);
  ok.sort((a, b) => (a.r === 'Q') - (b.r === 'Q') || pts(b) - pts(a));
  const c = ok[0];
  let best = c.s;
  if (c.r === 'Q') {
    const cnt = {};
    p.hand.forEach(x => { if (x !== c) cnt[x.s] = (cnt[x.s] || 0) + 1; });
    best = SUITS.reduce((a, s) => (cnt[s] || 0) > (cnt[a] || 0) ? s : a, c.s);
  }
  play(r, p, c, best);
}
function humanDraw(r, p) {
  const g = r.game;
  if (g.pending) {
    const k = draw(g, p, g.pending);
    g.msg = [['drew', { n: p.name, k }]]; g.pending = 0; g.busy = true;
    pushState(r); return endTurn(r, 1);
  }
  if (g.hasDrawn && !g.mustCover) return;
  const k = draw(g, p, 1);
  g.hasDrawn = true;
  const ok = p.hand.some(c => canPlay(g, c));
  if (!k || (!ok && !g.mustCover)) return passTurn(r, p);
  g.msg = [];
  pushState(r);
}
function endRound(r, winner, last) {
  const g = r.game;
  const rows = r.seats.map(p => {
    if (p.out) return { name: p.name, add: 0, score: p.score, reset: false, out: true };
    let add = p.hand.reduce((s, c) => s + pts(c), 0);
    if (p === winner && last.r === 'Q') add = last.s === '♠' ? -40 : -20;   // finishing with a queen; the queen of spades counts double
    p.score += add;                                                         // the score may go below zero
    let reset = false;
    if (p.score === LIMIT - 1) { p.score = 0; reset = true; }
    else if (p.score >= LIMIT) { p.out = true; p.hand = []; }
    return { name: p.name, add, score: p.score, reset, out: !!p.out };
  });
  const live = r.seats.filter(p => !p.out);
  const over = live.length < 2;
  const min = Math.min(...live.map(p => p.score));
  const champ = r.seats.findIndex(p => !p.out && p.score === min);
  let tour = null;
  if (over && r.tour) {   // tournament points for the game: 3 for the winner, 1 for the runner-up
    const order = r.seats.slice().sort((a, b) => (a === r.seats[champ] ? -1 : b === r.seats[champ] ? 1 : a.score - b.score));
    order[0].tp = (order[0].tp || 0) + 3; if (order[1]) order[1].tp = (order[1].tp || 0) + 1;
    r.tour.n++;
    const table = r.seats.map((p, i) => ({ i, name: p.name, tp: p.tp || 0 })).sort((a, b) => b.tp - a.tp);
    tour = { game: r.tour.n, of: r.tour.games, done: r.tour.n >= r.tour.games, table };
  }
  r.seats.forEach((s, i) => {
    if (s.bot || !online.has(s.login)) return;
    send(online.get(s.login), { t: 'end', rows, over, winner: r.seats.indexOf(winner), champ, you: i, lastR: last.r, tour });
  });
  if (!over) return later(r, newRound, 7000);
  clearTimeout(g.timer);
  if (tour && !tour.done) {   // friends tournament: the next game starts by itself
    if (!humans(r).length) return void rooms.delete(r.id);
    r.seats.forEach(s => { s.score = 0; s.hand = []; s.gift = ''; s.out = false; });
    r.game = { round: 0, dealer: -1, timer: null };
    return later(r, newRound, 9000);
  }
  r.state = 'wait'; r.game = null;
  r.seats = r.seats.filter(s => !s.left && (s.bot || online.has(s.login)));
  r.seats.forEach(s => { s.score = 0; s.hand = []; s.gift = ''; s.out = false; });
  if (!humans(r).length) rooms.delete(r.id);
  else { if (!humans(r).some(s => s.login === r.host)) r.host = humans(r)[0].login; setTimeout(() => { if (rooms.has(r.id)) pushRoom(r); pushRooms(); }, 6000); }
}

/* ---------- rooms ---------- */
function leaveRoom(ws) {
  const r = ws.room; if (!r) return;
  ws.room = null;
  const seat = r.seats.find(s => !s.bot && s.login === ws.login);
  if (seat) {
    if (r.state === 'play') { seat.bot = true; seat.left = true; }       // a bot finishes the game for them
    else r.seats.splice(r.seats.indexOf(seat), 1);
  }
  const left = r.seats.filter(s => !s.bot);
  if (!left.length) { if (r.game) clearTimeout(r.game.timer); rooms.delete(r.id); }
  else {
    if (r.host === ws.login) r.host = left[0].login;
    if (r.state === 'wait') pushRoom(r);
    else { toRoom(r, { t: 'gone', login: ws.login }); const g = r.game; if (g && !g.busy && r.seats[g.cur] === seat) later(r, botMove, 800); }
  }
  pushRooms();
}
function seatOf(ws) { const r = ws.room; return r ? r.seats.findIndex(s => !s.bot && s.login === ws.login) : -1; }

/* ---------- message handlers ---------- */
const LOGIN_RE = /^[a-z0-9_]{3,16}$/;
const CODE_ABC = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';   // no look-alikes (0/O, 1/I/L)
function newCode() {
  for (;;) {
    let c = ''; for (const b of crypto.randomBytes(5)) c += CODE_ABC[b % CODE_ABC.length];
    if (![...rooms.values()].some(r => r.code === c)) return c;
  }
}
function enter(ws, login) {
  const old = online.get(login);
  if (old && old !== ws) { send(old, { t: 'kick' }); leaveRoom(old); old.login = null; old.close(); }
  ws.login = login; online.set(login, ws);
  const token = crypto.randomBytes(24).toString('hex');
  users[login].tok = sha(token); saveUsers();
  send(ws, Object.assign(meInfo(login), { token }));
  send(ws, { t: 'rooms', list: roomList() });
  notifyFriends(login);
}
const H = {
  reg(ws, m) {
    const login = String(m.login || '').toLowerCase().replace(/^@/, ''), pw = String(m.pass || '');
    if (!LOGIN_RE.test(login)) return err(ws, 'badLogin');
    if (pw.length < 4 || pw.length > 64) return err(ws, 'badPass');
    if (users[login]) return err(ws, 'taken');
    const salt = crypto.randomBytes(12).toString('hex');
    users[login] = { salt, hash: hashPw(pw, salt), friends: [], req: [] };
    saveUsers(); enter(ws, login);
  },
  login(ws, m) {
    const login = String(m.login || '').toLowerCase().replace(/^@/, ''), u = users[login];
    if (!u || !u.hash || !crypto.timingSafeEqual(Buffer.from(u.hash, 'hex'), Buffer.from(hashPw(String(m.pass || ''), u.salt), 'hex'))) return err(ws, 'badAuth');
    enter(ws, login);
  },
  guest(ws, m) {   // one-tap entry without a password; the device keeps the session token
    if (ws.login) return;
    let login = String(m.name || '').toLowerCase().replace(/[^a-z0-9_]/g, '').slice(0, 16);
    while (!LOGIN_RE.test(login) || users[login]) login = 'mehmon_' + crypto.randomBytes(2).toString('hex');
    users[login] = { guest: true, friends: [], req: [] };
    saveUsers(); enter(ws, login);
  },
  auth(ws, m) {
    const h = sha(m.token), login = Object.keys(users).find(l => users[l].tok === h);
    if (!login) return send(ws, { t: 'noauth' });
    enter(ws, login);
  }
};
const A = {   // handlers that need a logged-in user
  rooms(ws) { send(ws, { t: 'rooms', list: roomList() }); },
  create(ws, m) {
    if (ws.room) return;
    const o = m.opts || {};
    const opts = { n: Math.min(6, Math.max(2, o.n | 0)), deck: o.deck === 72 ? 72 : 36, hand: Math.min(6, Math.max(4, o.hand | 0)), speed: o.speed === 'f' ? 'f' : 'n' };
    const r = { id: roomSeq++, code: newCode(), host: ws.login, opts, pass: String(m.pass || '').slice(0, 32), state: 'wait', game: null, tour: m.tour ? { games: 3, n: 0 } : null,
      seats: [{ login: ws.login, name: ws.login, bot: false, ava: avaOf(ws.login), score: 0, hand: [] }] };
    rooms.set(r.id, r); ws.room = r;
    pushRoom(r); pushRooms();
  },
  join(ws, m) {
    if (ws.room) return;
    const code = String(m.code || '').toUpperCase().trim();   // an invite link or code lets a friend in without the table password
    const r = code ? [...rooms.values()].find(x => x.code === code) : rooms.get(m.id | 0);
    if (!r || r.state !== 'wait') return err(ws, 'noRoom');
    if (r.seats.length >= r.opts.n) return err(ws, 'full');
    if (!code && r.pass && r.pass !== String(m.pass || '') && !(r.invited && r.invited.has(ws.login))) return err(ws, 'badRoomPass');
    r.seats.push({ login: ws.login, name: ws.login, bot: false, ava: avaOf(ws.login), score: 0, hand: [] });
    ws.room = r;
    pushRoom(r); pushRooms();
  },
  leave(ws) { leaveRoom(ws); send(ws, { t: 'rooms', list: roomList() }); },
  addbot(ws) {
    const r = ws.room;
    if (!r || r.host !== ws.login || r.state !== 'wait' || r.seats.length >= r.opts.n) return;
    const used = r.seats.map(s => s.name), name = BOTS.find(b => !used.includes(b));
    r.seats.push({ login: null, name, bot: true, ava: BOTS.indexOf(name), score: 0, hand: [] });
    pushRoom(r); pushRooms();
  },
  start(ws) {
    const r = ws.room;
    if (!r || r.host !== ws.login || r.state !== 'wait' || r.seats.length < 2) return;
    r.state = 'play'; r.game = { round: 0, dealer: -1, timer: null };
    r.seats.forEach(s => { s.score = 0; s.gift = ''; s.out = false; s.tp = 0; });
    if (r.tour) r.tour.n = 0;
    pushRoom(r); pushRooms(); newRound(r);
  },
  play(ws, m) {
    const r = ws.room, i = seatOf(ws); if (!r || r.state !== 'play') return;
    const g = r.game, p = r.seats[i];
    if (g.busy || g.cur !== i) return;
    const c = p.hand.find(x => x.r === m.r && x.s === m.s);
    if (!c || !canPlay(g, c)) return;
    play(r, p, c, m.suit);
  },
  draw(ws) {
    const r = ws.room, i = seatOf(ws); if (!r || r.state !== 'play') return;
    if (r.game.busy || r.game.cur !== i) return;
    humanDraw(r, r.seats[i]);
  },
  pass(ws) {
    const r = ws.room, i = seatOf(ws); if (!r || r.state !== 'play') return;
    const g = r.game;
    if (g.busy || g.cur !== i || g.pending || g.mustCover || !g.hasDrawn) return;
    passTurn(r, r.seats[i]);
  },
  chat(ws, m) { const r = ws.room, s = String(m.s || '').trim().slice(0, 60); if (r && s) toRoom(r, { t: 'chat', from: seatOf(ws), s }); },
  fx(ws, m) { const r = ws.room; if (r && r.seats[m.to | 0]) toRoom(r, { t: 'fx', from: seatOf(ws), to: m.to | 0, k: m.k ? 2 : 0 }); },
  gift(ws, m) {
    const r = ws.room, g = ['🌹', '🎂', '🎆', '💍'][m.g | 0];
    if (!r || !g || !r.seats[m.to | 0]) return;
    r.seats[m.to | 0].gift = ' ' + g;
    toRoom(r, { t: 'gift', from: seatOf(ws), to: m.to | 0, g });
  },
  talk(ws, m) { const r = ws.room; if (r) toRoom(r, { t: 'talk', from: seatOf(ws), on: !!m.on }); },
  rtc(ws, m) {   // WebRTC signalling relay, only between players of the same room
    const r = ws.room, to = online.get(String(m.to));
    if (r && to && to.room === r) send(to, { t: 'rtc', from: ws.login, data: m.data });
  },
  friendAdd(ws, m) {
    const f = String(m.login || '').toLowerCase().replace(/^@/, ''), me = users[ws.login];
    if (!users[f] || f === ws.login) return err(ws, 'noUser');
    if (me.friends.includes(f)) return;
    if (me.req.includes(f)) return A.friendOk(ws, { login: f });
    if (!users[f].req.includes(ws.login)) users[f].req.push(ws.login);
    saveUsers(); pushMe(f); send(ws, { t: 'info', m: 'reqSent' });
  },
  friendOk(ws, m) {
    const f = String(m.login || ''), me = users[ws.login];
    if (!me.req.includes(f) || !users[f]) return;
    me.req = me.req.filter(x => x !== f);
    if (!me.friends.includes(f)) me.friends.push(f);
    if (!users[f].friends.includes(ws.login)) users[f].friends.push(ws.login);
    saveUsers(); pushMe(ws.login); pushMe(f);
  },
  friendDel(ws, m) {
    const f = String(m.login || ''), me = users[ws.login];
    me.friends = me.friends.filter(x => x !== f); me.req = me.req.filter(x => x !== f);
    if (users[f]) users[f].friends = users[f].friends.filter(x => x !== ws.login);
    saveUsers(); pushMe(ws.login); pushMe(f);
  },
  invite(ws, m) {
    const r = ws.room, f = String(m.login || '');
    if (!r || r.state !== 'wait' || !users[ws.login].friends.includes(f) || !online.has(f)) return;
    (r.invited = r.invited || new Set()).add(f);   // an invited friend may enter a private room without the password
    send(online.get(f), { t: 'invite', from: ws.login, id: r.id });
  }
};

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 64 * 1024 });
const tries = new Map();   // ip -> sign-in / sign-up attempts in the current 10 minutes
setInterval(() => tries.clear(), 10 * 60 * 1000).unref();
wss.on('connection', (ws, req) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  let count = 0, stamp = Date.now();
  ws.on('message', raw => {
    if (Date.now() - stamp > 1000) { stamp = Date.now(); count = 0; }
    if (++count > 40) return ws.close();
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'reg' || m.t === 'login' || m.t === 'guest') {
      const n = (tries.get(ip) || 0) + 1; tries.set(ip, n);
      if (n > 30) return err(ws, 'tooMany');
    }
    try {
      if (H[m.t]) return H[m.t](ws, m);
      if (ws.login && A[m.t]) return A[m.t](ws, m);
    } catch (e) { console.error(m.t, e); }
  });
  ws.on('close', () => {
    if (!ws.login) return;
    const login = ws.login;
    leaveRoom(ws);
    if (online.get(login) === ws) { online.delete(login); notifyFriends(login); }
  });
});

loadUsers().catch(e => { fire = null; console.error('storage', e.message); }).then(() => server.listen(PORT, () => console.log('Akopchila: http://localhost:' + PORT)));
