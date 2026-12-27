const { WebSocketServer } = require('ws');
const fs = require('fs'), crypto = require('crypto');
const FILE = process.env.DATA_FILE || 'players.json';
const BELTS = 4;
let db = {};
if (fs.existsSync(FILE)) db = JSON.parse(fs.readFileSync(FILE, 'utf8'));
const save = () => { fs.writeFileSync(FILE + '.tmp', JSON.stringify(db)); fs.renameSync(FILE + '.tmp', FILE); };
const send = (s, m) => s && s.readyState === 1 && s.send(JSON.stringify(m));
// never send tokens, mail or private stats to other players
const pub = ({ token, inbox, stats, seen, ...p }) => p;

// ---- admin, presence and mail ----
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const live = new Map(); // player id -> { sock, seen, where }
const isOnline = id => { const l = live.get(id); return !!l && l.sock.readyState === 1 && Date.now() - l.seen < 30000; };
const digest = v => crypto.createHash('sha256').update(String(v)).digest();
let fails = [];

const deliver = p => {
  const l = live.get(p.id);
  if (l && p.inbox && p.inbox.length) send(l.sock, { t: 'mail', list: p.inbox });
};

const cleanStats = x => {
  const out = {};
  if (x && typeof x === 'object') {
    for (const k of ['money', 'wins', 'losses', 'kos']) out[k] = Math.max(0, Math.floor(Number(x[k]) || 0));
    out.gloves = String(x.gloves || '').slice(0, 30);
  }
  return out;
};

const ids = v => Array.isArray(v) ? [...new Set(v.filter(x => typeof x === 'string' && /^[a-z0-9_]{1,40}$/.test(x)))].slice(0, 60) : [];

function playerRows() {
  return Object.values(db).map(p => ({
    id: p.id, name: p.name, online: isOnline(p.id), where: isOnline(p.id) ? live.get(p.id).where : '',
    seen: p.seen || 0, pending: (p.inbox || []).length, stats: p.stats || {},
    wins: p.wins, losses: p.losses, belts: p.belts.length,
  })).sort((a, b) => b.online - a.online || b.seen - a.seen).slice(0, 300);
}

function adminMessage(s, m) {
  if (m.t === 'players') {
    const rows = playerRows();
    send(s, { t: 'players', rows, total: Object.keys(db).length, online: Object.keys(db).filter(isOnline).length });
  } else if (m.t === 'gift') {
    const g = m.gift || {};
    const gift = { money: Math.min(1000000, Math.max(0, Math.floor(Number(g.money) || 0))), items: ids(g.items), styles: ids(g.styles) };
    const title = String(m.title || '').trim().slice(0, 60) || 'A gift for you';
    const body = String(m.body || '').trim().slice(0, 500);
    const empty = !gift.money && !gift.items.length && !gift.styles.length;
    if (empty && !body) return send(s, { t: 'gift_error', msg: 'Add money, gear or a message first.' });
    const targets = m.to === '*' ? Object.values(db) : Object.hasOwn(db, m.to) ? [db[m.to]] : [];
    if (!targets.length) return send(s, { t: 'gift_error', msg: 'That player is no longer on the server. Refresh the list.' });
    let now = 0;
    for (const p of targets) {
      p.inbox = [...(p.inbox || []), { id: crypto.randomUUID(), title, body, gift: empty ? {} : gift }].slice(-50);
      if (isOnline(p.id)) { now++; deliver(p); }
    }
    save();
    send(s, { t: 'sent', count: targets.length, online: now });
  }
}
let waiting = null;
const online = new Map();

function finish(match, winner, ko) {
  if (match.done) return;
  match.done = true;
  const [a, b] = match.socks;
  if (winner !== 'draw') {
    const w = winner === 'player' ? a : b, l = w === a ? b : a;
    const W = db[w.pid], L = db[l.pid];
    W.wins++; L.losses++; if (ko) W.kos++;
    let took = L.belts.splice(0);
    W.belts = [...new Set([...W.belts, ...took])];
    // a vacant belt goes to the winner
    for (let i = 0; i < BELTS; i++)
      if (!Object.values(db).some(p => p.belts.includes(i))) { W.belts.push(i); break; }
    W.belts.sort();
    save();
    send(w, { t: 'over', title: 'YOU WIN', you: pub(W) });
    send(l, { t: 'over', title: 'YOU LOSE', you: pub(L) });
  } else for (const s of match.socks) send(s, { t: 'over', title: 'DRAW', you: pub(db[s.pid]) });
  a.match = b.match = null;
}

const wss = new WebSocketServer({ port: process.env.PORT || 8080, maxPayload: 65536 });
wss.on('connection', s => {
  s.on('error', () => {});
  s.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (m.t === 'admin') {
      fails = fails.filter(t => Date.now() - t < 60000);
      if (!ADMIN_KEY) return send(s, { t: 'denied', msg: 'Set ADMIN_KEY on the server first.' });
      if (fails.length >= 10) return send(s, { t: 'denied', msg: 'Too many wrong tries. Wait a minute.' });
      if (!crypto.timingSafeEqual(digest(m.key), digest(ADMIN_KEY))) {
        fails.push(Date.now());
        return send(s, { t: 'denied', msg: 'Wrong admin key.' });
      }
      s.admin = true;
      return send(s, { t: 'admin_ok' });
    }
    if (s.admin) return adminMessage(s, m);
    if (m.t === 'hello') {
      let p = Object.hasOwn(db, m.id) ? db[m.id] : null;
      if (!p || p.token !== m.token) {
        // a restarted server keeps a returning player's identity
        const known = !p && UUID.test(m.id || '') && UUID.test(m.token || '');
        const id = known ? m.id : crypto.randomUUID();
        p = db[id] = { id, token: known ? m.token : crypto.randomUUID(), wins: 0, losses: 0, kos: 0, belts: [] };
      }
      const name = String(m.name || '').trim().slice(0, 16);
      p.name = name || p.name || 'Fighter-' + p.id.slice(0, 4);
      if (m.look) p.look = m.look;
      s.pid = p.id; p.seen = Date.now();
      if (m.live) {
        s.live = true;
        p.stats = cleanStats(m.stats);
        live.set(p.id, { sock: s, seen: Date.now(), where: String(m.where || '').slice(0, 20) });
      }
      save();
      send(s, { t: 'welcome', you: pub(p), token: p.token });
      if (m.live) deliver(p);
      return;
    }
    if (!s.pid) return;
    const me = db[s.pid];
    if (s.live && m.t === 'ping') {
      const name = String(m.name || '').trim().slice(0, 16);
      if (name) me.name = name;
      me.seen = Date.now();
      me.stats = cleanStats(m.stats);
      live.set(me.id, { sock: s, seen: Date.now(), where: String(m.where || '').slice(0, 20) });
      send(s, { t: 'pong' });
    } else if (s.live && m.t === 'mail_ack' && Array.isArray(m.ids)) {
      me.inbox = (me.inbox || []).filter(x => !m.ids.includes(x.id));
      save();
    } else if (m.t === 'board') {
      const rows = Object.values(db).filter(p => p.wins + p.losses > 0 || p.belts.length).sort((x, y) => y.belts.length - x.belts.length || y.wins - x.wins).slice(0, 50).map(pub);
      send(s, { t: 'board', rows });
    } else if (m.t === 'queue') {
      if (s.match || online.has(s.pid)) return send(s, { t: 'error', msg: 'Already in a match' });
      if (!waiting || waiting.readyState !== 1 || waiting.pid === s.pid) { waiting = s; return send(s, { t: 'searching' }); }
      const match = { socks: [waiting, s], start: Date.now() };
      waiting = null;
      match.socks.forEach((x, i) => {
        x.match = match; online.set(x.pid, x);
        send(x, { t: 'faceoff', host: i === 0, you: pub(db[x.pid]), rival: pub(db[match.socks[1 - i].pid]) });
      });
    } else if (s.match && m.t === 'relay') {
      send(s.match.socks.find(x => x !== s), { t: 'relay', d: m.d });
    } else if (s.match && m.t === 'end' && s === s.match.socks[0] && ['player', 'opp', 'draw'].includes(m.winner)) {
      const socks = s.match.socks;
      finish(s.match, m.winner, !!m.ko);
      socks.forEach(x => online.delete(x.pid));
    }
  });
  s.on('close', () => {
    if (s.live && live.get(s.pid)?.sock === s) {
      live.delete(s.pid);
      db[s.pid].seen = Date.now();
    }
    if (waiting === s) waiting = null;
    const match = s.match;
    if (!match) return;
    // leaving a live fight counts as a loss
    const socks = match.socks;
    finish(match, s === socks[0] ? 'opp' : 'player', false);
    socks.forEach(x => online.delete(x.pid));
  });
});
