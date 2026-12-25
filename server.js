const { WebSocketServer } = require('ws');
const fs = require('fs'), crypto = require('crypto');
const FILE = process.env.DATA_FILE || 'players.json';
const BELTS = 4;
let db = {};
if (fs.existsSync(FILE)) db = JSON.parse(fs.readFileSync(FILE, 'utf8'));
const save = () => { fs.writeFileSync(FILE + '.tmp', JSON.stringify(db)); fs.renameSync(FILE + '.tmp', FILE); };
const send = (s, m) => s && s.readyState === 1 && s.send(JSON.stringify(m));
const pub = ({ token, ...p }) => p;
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
    if (m.t === 'hello') {
      let p = Object.hasOwn(db, m.id) ? db[m.id] : null;
      if (!p || p.token !== m.token) {
        const id = crypto.randomUUID();
        p = db[id] = { id, token: crypto.randomUUID(), wins: 0, losses: 0, kos: 0, belts: [] };
      }
      p.name = String(m.name || 'Fighter').slice(0, 16);
      p.look = m.look; s.pid = p.id; save();
      return send(s, { t: 'welcome', you: pub(p), token: p.token });
    }
    if (!s.pid) return;
    if (m.t === 'board') {
      const rows = Object.values(db).sort((x, y) => y.belts.length - x.belts.length || y.wins - x.wins).slice(0, 50).map(pub);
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
    if (waiting === s) waiting = null;
    const match = s.match;
    if (!match) return;
    // leaving a live fight counts as a loss
    const socks = match.socks;
    finish(match, s === socks[0] ? 'opp' : 'player', false);
    socks.forEach(x => online.delete(x.pid));
  });
});
