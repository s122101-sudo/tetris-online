// テトリス オンライン対戦サーバー（レート戦つき）
// ・index.html を配信する
// ・同じルームの参加者どうしの「状態(presence)」を中継する（最大7人）
// ・対戦の結果からレートを計算し、GitHubのデータ用リポジトリ(ratings.json)に保存する
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const html = fs.readFileSync(path.join(__dirname, 'index.html'));
const MAX = 7; // 1ルームの最大人数
const MAXROOMS = 10; // 同時に存在できるルームの最大数
const NAME = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
const KEY = /^[A-Za-z_][A-Za-z0-9_-]{0,63}$/;
const UID = /^[a-f0-9]{32}$/;
const SAVE_DELAY = Number(process.env.SAVE_DELAY_MS) || 10000; // 変更からGitHubへ書くまでの待ち時間
const MIN_ROUND = process.env.MIN_ROUND_MS !== undefined ? Number(process.env.MIN_ROUND_MS) : 15000; // これより短い対戦はレートに入れない

// ---- CPU対戦をレートに入れるときの決まり（不正対策） ----
const envNum = (k, d) => (process.env[k] !== undefined ? Number(process.env[k]) : d);
const CPU_CAP = 1300; // CPU対戦でレートが動くのは、この値より下のときだけ（上がるのもここまで）
const CPU_K = 16; // 増減の大きさ（オンライン対戦のおよそ半分）
const CPU_DAILY_GAIN = 80; // 1日にCPU対戦で上がるレートの上限
const CPU_HOURLY_MAX = 30; // 1時間に記録できるCPU対戦の回数
const CPU_MIN_MS = envNum('CPU_MIN_MS', 60000); // 勝ちとして認める最短の時間
const CPU_MIN_PIECES = envNum('CPU_MIN_PIECES', 30); // 勝ちとして認める最少のブロック数
const CPU_MS_PER_PIECE = envNum('CPU_MS_PER_PIECE', 250); // 1ブロックあたりの最短の時間（これより速い申告は無効）

// ===================== レートの保存（GitHub） =====================
const GH_TOKEN = process.env.GITHUB_TOKEN;
const GH_REPO = process.env.GITHUB_REPO; // 例: ユーザー名/tetris-data
const GH_PATH = process.env.GITHUB_PATH || 'ratings.json';
const persistent = !!(GH_TOKEN && GH_REPO);
// players: { プレイヤーID: { r: レート, g: 対戦数, u: 最終更新 } }
const store = { players: {}, ready: !persistent, sha: null, version: 0, saved: 0, busy: false, timer: 0 };

const apiUrl = () => `https://api.github.com/repos/${GH_REPO}/contents/${GH_PATH}`;
const ghHeaders = () => ({
  Authorization: 'Bearer ' + GH_TOKEN,
  Accept: 'application/vnd.github+json',
  'X-GitHub-Api-Version': '2022-11-28',
  'User-Agent': 'tetris-online',
  'Content-Type': 'application/json',
});

async function loadRatings() {
  try {
    const res = await fetch(apiUrl(), { headers: ghHeaders() });
    if (res.status === 404) { store.ready = true; console.log('ratings: 新しいファイルから始めます'); return; }
    if (!res.ok) throw new Error('GitHub ' + res.status);
    const j = await res.json();
    const data = JSON.parse(Buffer.from(j.content, 'base64').toString('utf8'));
    store.players = data && typeof data.players === 'object' && data.players ? data.players : {};
    store.sha = j.sha;
    store.ready = true;
    console.log('ratings: 読み込み完了 (' + Object.keys(store.players).length + '人)');
  } catch (e) {
    // 読み込めないまま上書きしないよう、成功するまで対戦をレートに入れない
    console.error('ratings: 読み込み失敗 -', e.message);
    setTimeout(loadRatings, 30000);
  }
}

function putRatings() {
  const body = {
    message: 'update ratings',
    content: Buffer.from(JSON.stringify({ v: 1, players: store.players })).toString('base64'),
  };
  if (store.sha) body.sha = store.sha;
  return fetch(apiUrl(), { method: 'PUT', headers: ghHeaders(), body: JSON.stringify(body) });
}

async function flushRatings() {
  if (!persistent || !store.ready || store.busy || store.saved === store.version) return;
  store.busy = true;
  const v = store.version;
  try {
    let res = await putRatings();
    if (res.status === 409 || res.status === 422) { // sha が古い → 最新を取り直して書き直す
      const g = await fetch(apiUrl(), { headers: ghHeaders() });
      if (g.ok) { store.sha = (await g.json()).sha; res = await putRatings(); }
    }
    if (!res.ok) throw new Error('GitHub ' + res.status);
    store.sha = (await res.json()).content.sha;
    store.saved = v;
  } catch (e) {
    console.error('ratings: 保存失敗 -', e.message);
  } finally {
    store.busy = false;
  }
}

function scheduleSave(ms) {
  if (!persistent || store.timer) return;
  store.timer = setTimeout(async () => {
    store.timer = 0;
    await flushRatings();
    if (store.saved !== store.version) scheduleSave(30000); // 失敗したらあとで再挑戦
  }, ms);
}

function markDirty() { store.version++; scheduleSave(SAVE_DELAY); }

// サーバーが止まる前に、書き残しがないようにする
async function drain() {
  for (let i = 0; i < 50 && persistent && store.ready && (store.busy || store.saved !== store.version); i++) {
    await flushRatings();
    await new Promise((r) => setTimeout(r, 100));
  }
}

const rtOf = (uid) => (uid && store.ready ? (store.players[uid] ? store.players[uid].r : 1000) : null);
// n人中 k位 の増減。1位が +8n、最下位が -8n、真ん中は±0
const delta = (n, k) => Math.round((8 * n * (n + 1 - 2 * k)) / (n - 1));

// プレイヤーIDと接続の対応（結果の通知用。IDは他のプレイヤーには送らない）
const uidSockets = new Map();
function bindUid(ws, uid) {
  if (!UID.test(uid || '')) return null;
  ws.uid = uid;
  let s = uidSockets.get(uid);
  if (!s) { s = new Set(); uidSockets.set(uid, s); }
  s.add(ws);
  return uid;
}
function unbindUid(ws) {
  if (!ws.uid) return;
  const s = uidSockets.get(ws.uid);
  if (s) { s.delete(ws); if (!s.size) uidSockets.delete(ws.uid); }
}
function sendUid(uid, obj) {
  const s = uidSockets.get(uid);
  if (!s) return;
  const msg = JSON.stringify(obj);
  for (const w of s) if (w.readyState === 1) w.send(msg);
}
const clOf = (uid) => (uid && store.ready ? Math.min(20, Math.max(1, ((store.players[uid] && store.players[uid].cl) | 0) || 1)) : null);
const meMsg = (uid) => ({ t: 'me', rt: rtOf(uid), rated: persistent, cl: clOf(uid), cap: CPU_CAP });

// ---- CPU対戦の記録 ----
// 開始のとき、サーバーが「対戦券」(使い捨て・CPUレベル入り)を発行する。結果は券つきの報告だけを受け付ける。
const cpuTickets = new Map(); // uid -> { id, lv, t0 }
const cpuLog = new Map(); // uid -> 記録した時刻の一覧(1時間分)
const cpuStrength = (L) => 700 + 150 * L;

function finishCpu(uid, m) {
  const fail = (reason) => ({ t: 'cres', ok: false, reason });
  const tk = cpuTickets.get(uid);
  if (!tk || tk.id !== m.id) return fail('ticket');
  cpuTickets.delete(uid); // 使い捨て
  if (!store.ready) return fail('notready');
  const now = Date.now();
  const won = m.won === true;
  const pieces = Math.max(0, Math.min(100000, Number(m.pieces) | 0));
  const el = now - tk.t0;
  if (won && (el < CPU_MIN_MS || pieces < CPU_MIN_PIECES || el < pieces * CPU_MS_PER_PIECE)) return fail('short');
  const log = (cpuLog.get(uid) || []).filter((x) => now - x < 3600000);
  if (log.length >= CPU_HOURLY_MAX) { cpuLog.set(uid, log); return fail('rate'); }
  log.push(now);
  cpuLog.set(uid, log);

  const p = { r: 1000, g: 0, ...(store.players[uid] || {}) };
  const old = p.r;
  let d = 0;
  const notes = [];
  if (old >= CPU_CAP) {
    notes.push('レートが' + CPU_CAP + '以上なので、CPU対戦ではレートは動きません');
  } else {
    const ex = 1 / (1 + Math.pow(10, (cpuStrength(tk.lv) - old) / 400));
    d = Math.round(CPU_K * ((won ? 1 : 0) - ex));
    if (won) {
      const day = new Date(now).toISOString().slice(0, 10);
      const used = p.cgd === day ? (p.cg | 0) : 0;
      const lim = Math.min(CPU_CAP - old, CPU_DAILY_GAIN - used);
      if (d > lim) notes.push(lim <= 0 ? '今日CPU対戦で上がるレートの上限に達しました' : 'CPU対戦で上がるのは' + CPU_CAP + 'までです');
      d = Math.max(0, Math.min(d, lim));
      p.cgd = day;
      p.cg = used + d;
    }
  }
  const nw = Math.max(0, old + d);
  d = nw - old;
  let cl = clOf(uid);
  if (won) {
    if (tk.lv === cl && cl < 20) { cl += 1; notes.push('CPUがLv.' + cl + 'にレベルアップ！'); }
    else if (cl >= 20) notes.push('CPUは最高レベルです');
  }
  store.players[uid] = { ...p, r: nw, cl, cw: (p.cw | 0) + (won ? 1 : 0), cn: (p.cn | 0) + 1, u: now };
  markDirty();
  return { t: 'cres', ok: true, won, old, rt: nw, d, cl, lv: tk.lv, note: notes.join('　') };
}

// ===================== サーバー本体 =====================
const server = http.createServer((req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200);
    return res.end('ok');
  }
  if (req.url === '/' || req.url === '/index.html' || req.url.startsWith('/?')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    return res.end(html);
  }
  res.writeHead(404);
  res.end('not found');
});

const wss = new WebSocketServer({ server, maxPayload: 8192 });
const rooms = new Map(); // ルーム名 -> { name, peers: Map(id -> {ws, presence, uid}), timer, round, lastRd }
const lobby = new Set(); // ルーム一覧を見ているだけの接続

const roomList = () => JSON.stringify({
  t: 'rooms', max: MAXROOMS, cap: MAX,
  rooms: [...rooms.values()].map((r) => ({
    name: r.name,
    n: r.peers.size,
    playing: [...r.peers.values()].some((p) => p.presence.run === 1),
  })),
});

let listTimer = 0;
function markList() {
  if (listTimer) return;
  listTimer = setTimeout(() => {
    listTimer = 0;
    const msg = roomList();
    for (const ws of lobby) if (ws.readyState === 1) ws.send(msg);
  }, 300);
}

const newId = () => Math.random().toString(36).slice(2, 10).padEnd(8, '0');

function broadcast(room) {
  const body = JSON.stringify([...room.peers].map(([peer, p]) => ({ peer, presence: p.presence, rt: rtOf(p.uid) })));
  for (const [id, p] of room.peers) {
    if (p.ws.readyState === 1) {
      p.ws.send('{"t":"peers","me":' + JSON.stringify(id) + ',"peers":' + body + '}');
    }
  }
}

// 短い間隔の更新はまとめて送る（約25回/秒まで）
function mark(room) {
  if (room.timer) return;
  room.timer = setTimeout(() => {
    room.timer = 0;
    broadcast(room);
  }, 40);
}

// ---------- 対戦（ラウンド）の記録とレート計算 ----------
// 対戦開始の合図（go=1, pl=参加者, rd=回数）を見て記録を始め、
// 各自の dead=1 と退出を「脱落」として順番に数え、残り1人以下で順位を確定する。
function trackRound(room, id, pres) {
  if (pres.go === 1 && Array.isArray(pres.pl) && Number.isInteger(pres.rd) && pres.rd > (room.lastRd | 0)) {
    const pl = [...new Set(pres.pl.filter((x) => typeof x === 'string' && room.peers.has(x)))];
    if (pl.includes(id) && pl.length >= 2) {
      room.lastRd = pres.rd;
      room.round = {
        rd: pres.rd,
        players: pl,
        uids: Object.fromEntries(pl.map((x) => [x, room.peers.get(x).uid])),
        names: Object.fromEntries(pl.map((x) => [x, String(room.peers.get(x).presence.nm || '').slice(0, 12)])),
        dead: [],
        t0: Date.now(),
      };
    }
  }
  const r = room.round;
  if (r && pres.dead && pres.rd === r.rd && r.players.includes(id) && !r.dead.includes(id)) {
    r.dead.push(id);
    checkRound(room);
  }
}

// 参加者ひとりに結果を届ける（ルームの接続と、同じアカウントのほかの接続の両方へ）
function deliver(room, id, uid, msg) {
  const w = room.peers.get(id) && room.peers.get(id).ws;
  const text = JSON.stringify(msg);
  if (w && w.readyState === 1) w.send(text);
  const set = uid && uidSockets.get(uid);
  if (set) for (const x of set) if (x !== w && x.readyState === 1) x.send(text);
}

function checkRound(room) {
  const r = room.round;
  if (!r) return;
  const alive = r.players.filter((id) => !r.dead.includes(id));
  if (alive.length > 1) return;
  room.round = null;
  const order = [...alive, ...[...r.dead].reverse()]; // 1位から順
  const n = order.length;
  const rated = store.ready && Date.now() - r.t0 >= MIN_ROUND; // 短すぎる対戦はレートに入れない
  const info = order.map((id, i) => {
    const uid = r.uids[id];
    let old = null, d = null, nw = null;
    if (rated && uid) {
      old = rtOf(uid);
      nw = Math.max(0, old + delta(n, i + 1));
      d = nw - old;
      const prev = store.players[uid] || { r: 1000, g: 0 };
      store.players[uid] = { r: nw, g: (prev.g | 0) + 1, u: Date.now() };
    }
    return { id, uid, place: i + 1, old, d, nw };
  });
  const rank = info.map((x) => ({ peer: x.id, place: x.place, nm: r.names[x.id] || '', d: x.d }));
  for (const x of info) {
    deliver(room, x.id, x.uid, { t: 'result', n, place: x.place, old: x.old, delta: x.d, rt: x.nw, rank });
    if (x.uid && x.nw !== null) sendUid(x.uid, meMsg(x.uid));
  }
  if (info.some((x) => x.nw !== null)) markDirty();
  mark(room);
}

wss.on('connection', (ws) => {
  let room = null;
  let id = '';
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('error', () => {});

  ws.on('message', (data) => {
    let m;
    try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m !== 'object') return;
    ws.isAlive = true;

    if (m.t === 'cs' && !room && ws.uid) { // CPU対戦の開始（対戦券を発行）
      if (!store.ready) { ws.send('{"t":"ct","err":"notready"}'); return; }
      const id = Math.random().toString(36).slice(2, 12) + Date.now().toString(36);
      const lv = clOf(ws.uid);
      cpuTickets.set(ws.uid, { id, lv, t0: Date.now() });
      ws.send(JSON.stringify({ t: 'ct', id, lv }));
      return;
    }

    if (m.t === 'cr' && !room && ws.uid) { // CPU対戦の結果の報告
      ws.send(JSON.stringify(finishCpu(ws.uid, m)));
      sendUid(ws.uid, meMsg(ws.uid));
      return;
    }

    if (m.t === 'l' && !room) {
      lobby.add(ws);
      const uid = bindUid(ws, m.uid);
      ws.send(roomList());
      ws.send(JSON.stringify(meMsg(uid)));
      return;
    }

    if (m.t === 'j' && !room) {
      const name = String(m.room || '');
      if (!NAME.test(name)) { ws.close(); return; }
      let r = rooms.get(name);
      if (!r) {
        if (rooms.size >= MAXROOMS) { ws.send('{"t":"nomore"}'); ws.close(); return; }
        r = { name, peers: new Map(), timer: 0, round: null, lastRd: 0 };
        rooms.set(name, r);
      }
      if (r.peers.size >= MAX) { ws.send('{"t":"full"}'); ws.close(); return; }
      const uid = UID.test(m.uid || '') ? m.uid : null;
      if (uid && [...r.peers.values()].some((p) => p.uid === uid)) { // 同じアカウントの二重参加は断る
        ws.send('{"t":"dup"}');
        ws.close();
        return;
      }
      do { id = newId(); } while (r.peers.has(id));
      r.peers.set(id, { ws, presence: {}, uid });
      bindUid(ws, uid);
      room = r;
      lobby.delete(ws);
      ws.send(JSON.stringify(meMsg(uid)));
      mark(room);
      markList();
      return;
    }

    if (m.t === 'p' && room && m.patch && typeof m.patch === 'object' && !Array.isArray(m.patch)) {
      const me = room.peers.get(id);
      const next = { ...me.presence };
      for (const k of Object.keys(m.patch)) {
        if (!KEY.test(k) || k === '__proto__') continue;
        if (m.patch[k] === null) delete next[k];
        else next[k] = m.patch[k];
      }
      if (Buffer.byteLength(JSON.stringify(next)) <= 4096) {
        me.presence = next;
        mark(room);
        if ('run' in m.patch) markList();
        trackRound(room, id, next);
      }
    }
  });

  ws.on('close', () => {
    lobby.delete(ws);
    unbindUid(ws);
    if (!room) return;
    const r = room.round;
    if (r && r.players.includes(id) && !r.dead.includes(id)) { // 対戦中の退出は脱落として数える
      r.dead.push(id);
      checkRound(room);
    }
    room.peers.delete(id);
    if (room.peers.size === 0) {
      clearTimeout(room.timer);
      rooms.delete(room.name);
    } else {
      mark(room);
    }
    markList();
  });
});

// 切れた接続を片付ける
setInterval(() => {
  const now = Date.now();
  for (const [u, tk] of cpuTickets) if (now - tk.t0 > 3600000) cpuTickets.delete(u);
  for (const [u, l] of cpuLog) if (!l.some((x) => now - x < 3600000)) cpuLog.delete(u);
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

if (persistent) loadRatings();
else console.warn('GITHUB_TOKEN / GITHUB_REPO が未設定のため、レートはサーバーを再起動すると消えます。');

process.on('SIGTERM', () => { drain().finally(() => process.exit(0)); });

const port = process.env.PORT || 3000;
server.listen(port, '0.0.0.0', () => console.log('listening on ' + port));
