const express = require("express");
const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const app = express();
app.use(express.static(__dirname));
app.use(express.json());
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// ---------- Settings (Render > Environment) ----------
const BOT_TOKEN = process.env.BOT_TOKEN || "";
const idList = (v) => (v || "").split(",").map((s) => s.trim()).filter(Boolean);
const BLOCKED = new Set(idList(process.env.BLOCKED_IDS));
const ADMINS = new Set(idList(process.env.ADMIN_IDS));
const WELCOME_BIRR = Math.max(0, Math.floor(Number(process.env.WELCOME_BIRR || 0)) || 0);
const HOST_USERNAME = /^[A-Za-z0-9_]{4,32}$/.test(process.env.HOST_USERNAME || "")
  ? process.env.HOST_USERNAME
  : "";
const PUBLIC_URL = (
  process.env.PUBLIC_URL ||
  process.env.RENDER_EXTERNAL_URL ||
  "https://hodmilitia.onrender.com"
).replace(/\/$/, "");
const HOOK_SECRET = BOT_TOKEN
  ? crypto.createHash("sha256").update(BOT_TOKEN).digest("hex").slice(0, 40)
  : "";

const DB_URL = (process.env.UPSTASH_REDIS_REST_URL || "").replace(/\/$/, "");
const DB_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || "";
const DB_ON = !!(DB_URL && DB_TOKEN);
let dbOk = false;

// ---------- Game rules ----------
const MAX_PLAYERS = 12;
const MIN_PLAYERS = 2;
const LOBBY_SECONDS = 20;
const RESULT_SECONDS = 12;
let matchSeconds = Math.min(1800, Math.max(30, Number(process.env.MATCH_SECONDS) || 120));

// DEMO BIRR ONLY: not real money
const STAKE = 10;
const HOUSE_PERCENT = 20;
const START_BALANCE = 0;
const MAX_DEPOSIT = 10000;
const MAX_BALANCE = 100000;
const wallets = {};
const registered = {};
const names = {};
let houseTotal = 0;

// ---------- World ----------
const DT = 1 / 30;
const WORLD_W = 1600;
const WORLD_H = 800;
const PW = 24;
const PH = 40;
const PLATS = [
  { x: 0, y: 760, w: 1600, h: 40 },
  { x: 200, y: 600, w: 300, h: 16 },
  { x: 650, y: 520, w: 300, h: 16 },
  { x: 1100, y: 600, w: 300, h: 16 },
  { x: 400, y: 400, w: 250, h: 16 },
  { x: 950, y: 400, w: 250, h: 16 },
  { x: 100, y: 250, w: 250, h: 16 },
  { x: 1250, y: 250, w: 250, h: 16 },
  { x: 675, y: 260, w: 250, h: 16 },
];
const SPAWNS = [
  { x: 300, y: 560 }, { x: 750, y: 480 }, { x: 1200, y: 560 }, { x: 480, y: 360 },
  { x: 1050, y: 360 }, { x: 180, y: 210 }, { x: 1330, y: 210 }, { x: 760, y: 220 },
  { x: 350, y: 700 }, { x: 650, y: 700 }, { x: 950, y: 700 }, { x: 1250, y: 700 },
];
let state = "lobby";
let countdown = LOBBY_SECONDS;
let timeLeft = 0;
let players = [];
let bullets = [];
let result = null;
let roundPrize = 0;
let roundHouse = 0;
let nextId = 1;
const lobby = [];

// ---------- Database ----------
async function dbPipe(cmds) {
  if (!DB_ON || !cmds.length) return null;
  try {
    const r = await fetch(DB_URL + "/pipeline", {
      method: "POST",
      headers: { Authorization: "Bearer " + DB_TOKEN, "Content-Type": "application/json" },
      body: JSON.stringify(cmds),
    });
    return await r.json();
  } catch (e) {
    console.log("DB FAIL", e.message);
    return null;
  }
}
function save(cmds) {
  if (dbOk && cmds.length) dbPipe(cmds);
}
async function loadDb() {
  if (!DB_ON) return;
  const res = await dbPipe([
    ["HGETALL", "m_wallets"],
    ["HGETALL", "m_registered"],
    ["HGET", "m_stats", "house"],
    ["HGET", "m_settings", "match"],
  ]);
  if (!res || !Array.isArray(res) || !res[0] || res[0].error) {
    console.log("DB load failed");
    return;
  }
  const toObj = (arr) => {
    const o = {};
    for (let i = 0; i + 1 < arr.length; i += 2) o[arr[i]] = arr[i + 1];
    return o;
  };
  const w = toObj(res[0].result || []);
  const r = toObj((res[1] && res[1].result) || []);
  Object.keys(w).forEach((k) => (wallets[k] = Number(w[k]) || 0));
  Object.keys(r).forEach((k) => {
    registered[k] = true;
    try {
      const rec = JSON.parse(r[k]);
      if (rec && rec.n) names[k] = rec.n;
    } catch (e) {}
  });
  houseTotal = Number(res[2] && res[2].result) || 0;
  const ms = Number(res[3] && res[3].result);
  if (ms >= 30 && ms <= 1800) matchSeconds = ms;
  dbOk = true;
  console.log("DB loaded:", Object.keys(wallets).length, "wallets");
}
function histCmd(key, d, b, w) {
  return ["LPUSH", "m_hist:" + key, JSON.stringify({ t: Date.now(), d: d, b: b, w: w })];
}
function addBalance(key, delta, why, batch) {
  const cur = wallets[key] === undefined ? START_BALANCE : wallets[key];
  const next = Math.max(0, Math.min(MAX_BALANCE, cur + delta));
  wallets[key] = next;
  if (String(key).startsWith("anon")) return next;
  const cmds = [["HSET", "m_wallets", String(key), String(next)], histCmd(key, next - cur, next, why)];
  if (batch) cmds.forEach((c) => batch.push(c));
  else save(cmds);
  return next;
}

function walletKey(ws) {
  return ws.tgId || "anon" + ws.wid;
}
function balanceOf(ws) {
  const k = walletKey(ws);
  if (wallets[k] === undefined) wallets[k] = START_BALANCE;
  return wallets[k];
}
function sendTo(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

// ---------- Telegram bot ----------
async function tg(method, body) {
  try {
    const r = await fetch("https://api.telegram.org/bot" + BOT_TOKEN + "/" + method, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    const j = await r.json();
    if (!j.ok) console.log("TG ERROR", method, j.description);
    return j;
  } catch (e) {
    console.log("TG FAIL", method, e.message);
  }
}
function say(chatId, text, markup) {
  const b = { chat_id: chatId, text: text };
  if (markup) b.reply_markup = markup;
  return tg("sendMessage", b);
}
const playMarkup = () => ({
  inline_keyboard: [[{ text: "🎮 Start Game", web_app: { url: PUBLIC_URL } }]],
});
const hostLine = HOST_USERNAME ? "\n\nNeed help? Contact: @" + HOST_USERNAME : "";
const hostMarkup = (kind) => ({
  inline_keyboard: [[{ text: "📩 Contact host", callback_data: kind }]],
});
const hostChatMarkup = () =>
  HOST_USERNAME
    ? { inline_keyboard: [[{ text: "💬 Open host chat", url: "https://t.me/" + HOST_USERNAME }]] }
    : undefined;
const contactMarkup = {
  keyboard: [[{ text: "✅ Share Contact to Register", request_contact: true }]],
  resize_keyboard: true,
  one_time_keyboard: true,
};
function askRegister(chatId, name) {
  return say(
    chatId,
    "Hello, " + name + "! 👋\nPlease share your phone number to register your account:",
    contactMarkup
  );
}
async function notifyHost(m, kind) {
  if (!BOT_TOKEN) return;
  const u = m.from;
  const who = (u.first_name || "Player") + (u.last_name ? " " + u.last_name : "");
  const uname = u.username ? " (@" + u.username + ")" : "";
  const bal = wallets[String(u.id)] === undefined ? START_BALANCE : wallets[String(u.id)];
  const text =
    who + uname + "\nID: " + u.id + "\nBalance: " + bal + " Birr\nAsks to " + kind + " demo Birr.";
  for (const hid of Array.from(ADMINS)) await say(hid, text);
}
async function handleCallback(q) {
  if (!q || !q.from) return;
  const kind = q.data === "wd" ? "withdraw" : "deposit";
  await tg("answerCallbackQuery", { callback_query_id: q.id, text: "✅ Message sent to the host" });
  await notifyHost({ from: q.from }, kind);
  if (q.message && q.message.chat) {
    await say(
      q.message.chat.id,
      "✅ Your message was sent to the host. Please wait for a reply." + hostLine,
      hostChatMarkup()
    );
  }
}
const LABELS = {
  entry: "Match entry", win: "Won the match", lost: "Lost the match",
  refund: "Refund", host: "Added by host", bonus: "Welcome bonus",
};
async function handleUpdate(u) {
  if (u && u.callback_query) return handleCallback(u.callback_query);
  const m = u && u.message;
  if (!m || !m.from || !m.chat || m.chat.type !== "private") return;
  const id = String(m.from.id);
  const chatId = m.chat.id;
  const name = m.from.first_name || m.from.username || "Player";
  if (BLOCKED.has(id)) return;
  names[id] = name;

  if (m.contact) {
    if (m.contact.user_id && String(m.contact.user_id) === id) {
      const first = !registered[id];
      registered[id] = true;
      if (first) {
        save([["HSET", "m_registered", id, JSON.stringify({ n: name, p: m.contact.phone_number, t: Date.now() })]]);
      }
      let bonus = "";
      if (first && WELCOME_BIRR > 0) {
        addBalance(id, WELCOME_BIRR, "bonus");
        bonus = " You've been credited with " + WELCOME_BIRR + " demo Birr.";
      }
      await say(chatId, "✅ Registration successful!" + bonus + "\nTap below to start playing:", playMarkup());
    } else {
      await say(chatId, "Please share your own contact using the button below.", contactMarkup);
    }
    return;
  }

  const cmd = (m.text || "").trim().split(/\s+/)[0].split("@")[0].toLowerCase();
  if (cmd === "/start") {
    if (!registered[id]) return askRegister(chatId, name);
    return say(chatId, "Welcome back, " + name + "! 👋\nTap below to start playing:", playMarkup());
  }
  if (!registered[id]) return askRegister(chatId, name);
  if (cmd === "/play") return say(chatId, "Tap below to play:", playMarkup());
  if (cmd === "/balance") {
    const b = wallets[id] === undefined ? START_BALANCE : wallets[id];
    let extra = "";
    if (dbOk) {
      const res = await dbPipe([["LRANGE", "m_hist:" + id, "0", "4"]]);
      const rows = (res && res[0] && res[0].result) || [];
      const lines = rows
        .map((s) => {
          try {
            const e = JSON.parse(s);
            const when = new Date(e.t + 3 * 3600 * 1000).toISOString().slice(5, 16).replace("T", " ");
            return when + "  " + (e.d > 0 ? "+" : "") + e.d + " Birr  " + (LABELS[e.w] || e.w);
          } catch (err) {
            return "";
          }
        })
        .filter(Boolean);
      if (lines.length) extra = "\n\nLast activity (Ethiopia time):\n" + lines.join("\n");
    }
    return say(chatId, "💰 Your demo balance: " + b + " Birr" + extra);
  }
  if (cmd === "/deposit") {
    return say(chatId, "💵 Tap the button below to send your deposit request to the host." + hostLine, hostMarkup("dep"));
  }
  if (cmd === "/withdrawal" || cmd === "/withdraw") {
    return say(chatId, "🏧 Tap the button below to message the host about your demo Birr." + hostLine, hostMarkup("wd"));
  }
  return say(chatId, "Please choose a command from the Menu, or tap /play to start.");
}
if (BOT_TOKEN) {
  app.post("/tg/" + HOOK_SECRET, (req, res) => {
    if (req.get("x-telegram-bot-api-secret-token") !== HOOK_SECRET) return res.sendStatus(403);
    res.sendStatus(200);
    handleUpdate(req.body).catch((e) => console.log("UPDATE ERROR", e.message));
  });
}
async function setupBot() {
  if (!BOT_TOKEN) return;
  await tg("setWebhook", {
    url: PUBLIC_URL + "/tg/" + HOOK_SECRET,
    secret_token: HOOK_SECRET,
    allowed_updates: ["message", "callback_query"],
  });
  await tg("setMyCommands", {
    commands: [
      { command: "start", description: "Start the bot" },
      { command: "play", description: "🎮 Play Game" },
      { command: "balance", description: "💰 Check Balance" },
      { command: "deposit", description: "💵 Deposit" },
      { command: "withdrawal", description: "🏧 Withdraw" },
    ],
  });
  await tg("setChatMenuButton", { menu_button: { type: "commands" } });
  console.log("Bot chat is ready");
}

// ---------- Telegram identity check ----------
function verifyInitData(initData) {
  try {
    const params = new URLSearchParams(initData);
    const hash = params.get("hash");
    if (!hash) return null;
    params.delete("hash");
    const check = Array.from(params.entries()).map(([k, v]) => k + "=" + v).sort().join("\n");
    const secret = crypto.createHmac("sha256", "WebAppData").update(BOT_TOKEN).digest();
    const calc = crypto.createHmac("sha256", secret).update(check).digest("hex");
    if (calc !== hash) return null;
    const age = Date.now() / 1000 - Number(params.get("auth_date") || 0);
    if (age > 86400) return null;
    return JSON.parse(params.get("user") || "null");
  } catch (e) {
    return null;
  }
}
function handleAuth(ws, initData) {
  if (!BOT_TOKEN) {
    ws.authed = true;
    return;
  }
  const u = verifyInitData(initData || "");
  if (!u || !u.id) {
    sendTo(ws, { type: "denied", reason: "Please open the game from Telegram." });
    ws.close();
    return;
  }
  const id = String(u.id);
  if (BLOCKED.has(id)) {
    sendTo(ws, { type: "blocked" });
    ws.close();
    return;
  }
  wss.clients.forEach((c) => {
    if (c !== ws && c.tgId === id) {
      leaveLobby(c);
      c.close();
    }
  });
  ws.authed = true;
  ws.tgId = id;
  ws.tgName = u.first_name || u.username || "Player";
  names[id] = ws.tgName;
  // come back into a running match
  if (state === "playing") {
    const ex = players.find((p) => p.key === id);
    if (ex) {
      ex.ws = ws;
      ex.left = false;
      ws.slot = ex.id;
      if (!ex.alive) ex.respawn = Math.min(ex.respawn, 1);
    }
  }
  console.log("JOIN", id, ws.tgName);
  broadcast();
}

// ---------- Lobby and match flow ----------
function leaveLobby(ws) {
  const i = lobby.indexOf(ws);
  if (i >= 0) lobby.splice(i, 1);
}
function makePlayer(ws, i) {
  const s = SPAWNS[i % SPAWNS.length];
  return {
    id: i, key: walletKey(ws), name: ws.tgName || "Player", ws: ws,
    x: s.x, y: s.y, vx: 0, vy: 0, hp: 100, fuel: 100, ammo: 30, reload: 0, cool: 0,
    alive: true, respawn: 0, kills: 0, deaths: 0, aim: 0, left: false,
    inp: { l: 0, r: 0, u: 0, d: 0, f: 0, a: 0 },
  };
}
function startMatch() {
  for (let i = lobby.length - 1; i >= 0; i--) {
    if (balanceOf(lobby[i]) < STAKE) {
      sendTo(lobby[i], { type: "nofunds" });
      lobby.splice(i, 1);
    }
  }
  if (lobby.length < MIN_PLAYERS) {
    countdown = LOBBY_SECONDS;
    return;
  }
  const batch = [];
  players = lobby.map((w, i) => {
    addBalance(walletKey(w), -STAKE, "entry", batch);
    w.slot = i;
    return makePlayer(w, i);
  });
  save(batch);
  const pot = players.length * STAKE;
  roundPrize = pot - Math.floor((pot * HOUSE_PERCENT) / 100);
  roundHouse = pot - roundPrize;
  bullets = [];
  timeLeft = matchSeconds;
  result = null;
  state = "playing";
}
function finishMatch() {
  state = "result";
  countdown = RESULT_SECONDS;
  bullets = [];
  const ranked = players.slice().sort((a, b) => b.kills - a.kills || a.deaths - b.deaths);
  const top = ranked[0];
  let winners = [];
  if (top && top.kills > 0) winners = ranked.filter((p) => p.kills === top.kills && p.deaths === top.deaths);
  const cmds = [];
  let share = 0;
  if (winners.length) {
    share = Math.floor(roundPrize / winners.length);
    winners.forEach((p) => addBalance(p.key, share, "win"));
    const house = roundHouse + (roundPrize - share * winners.length);
    houseTotal += house;
    cmds.push(["HINCRBY", "m_stats", "house", String(house)]);
    players.forEach((p) => {
      if (!winners.includes(p)) cmds.push(histCmd(p.key, 0, wallets[p.key] || 0, "lost"));
    });
  } else {
    players.forEach((p) => addBalance(p.key, STAKE, "refund"));
  }
  save(cmds);
  result = {
    refund: winners.length === 0,
    prize: share,
    winners: winners.map((p) => p.name),
    ranked: ranked.map((p) => ({ n: p.name, k: p.kills, d: p.deaths, w: winners.includes(p) ? 1 : 0 })),
  };
}
function backToLobby() {
  state = "lobby";
  countdown = LOBBY_SECONDS;
  players = [];
  bullets = [];
  result = null;
  lobby.length = 0;
  wss.clients.forEach((c) => (c.slot = -1));
}

// ---------- Physics ----------
function step(dt) {
  for (const p of players) {
    if (!p.alive) {
      if (!p.left) {
        p.respawn -= dt;
        if (p.respawn <= 0) {
          const s = SPAWNS[Math.floor(Math.random() * SPAWNS.length)];
          p.x = s.x; p.y = s.y; p.vx = 0; p.vy = 0;
          p.hp = 100; p.fuel = 100; p.ammo = 30; p.reload = 0; p.alive = true;
        }
      }
      continue;
    }
    const i = p.inp;
    p.vx = ((i.r ? 1 : 0) - (i.l ? 1 : 0)) * 260;
    p.vy += 1400 * dt;
    if (i.d) p.vy += 1800 * dt; // fast fall, and drop through platforms below
    if (i.u && p.fuel > 0) {
      p.vy = Math.max(p.vy - 3200 * dt, -380);
      p.fuel -= 70 * dt;
    }
    const prevBottom = p.y + PH;
    p.x += p.vx * dt;
    p.y += p.vy * dt;
    if (p.x < 0) p.x = 0;
    if (p.x > WORLD_W - PW) p.x = WORLD_W - PW;
    if (p.y < 0) { p.y = 0; if (p.vy < 0) p.vy = 0; }
    let ground = false;
    for (const pl of i.d ? [] : PLATS) {
      if (p.vy >= 0 && prevBottom <= pl.y + 2 && p.y + PH >= pl.y && p.x + PW > pl.x && p.x < pl.x + pl.w) {
        p.y = pl.y - PH; p.vy = 0; ground = true;
      }
    }
    if (ground) p.fuel = Math.min(100, p.fuel + 45 * dt);
    if (p.fuel < 0) p.fuel = 0;
    p.aim = i.a;
    p.cool -= dt;
    if (p.reload > 0) {
      p.reload -= dt;
      if (p.reload <= 0) p.ammo = 30;
    }
    if (i.f && p.cool <= 0 && p.reload <= 0 && p.ammo > 0) {
      bullets.push({
        x: p.x + PW / 2, y: p.y + 16,
        vx: Math.cos(p.aim) * 900, vy: Math.sin(p.aim) * 900,
        o: p.id, life: 1.0,
      });
      p.ammo--;
      p.cool = 0.12;
      if (p.ammo === 0) p.reload = 1.5;
    }
  }
  for (let bi = bullets.length - 1; bi >= 0; bi--) {
    const b = bullets[bi];
    b.life -= dt;
    let dead = b.life <= 0;
    for (let s = 0; s < 3 && !dead; s++) {
      b.x += (b.vx * dt) / 3;
      b.y += (b.vy * dt) / 3;
      if (b.x < 0 || b.x > WORLD_W || b.y < 0 || b.y > WORLD_H) { dead = true; break; }
      for (const pl of PLATS) {
        if (b.x > pl.x && b.x < pl.x + pl.w && b.y > pl.y && b.y < pl.y + pl.h) { dead = true; break; }
      }
      if (dead) break;
      for (const t of players) {
        if (!t.alive || t.id === b.o) continue;
        if (b.x > t.x && b.x < t.x + PW && b.y > t.y && b.y < t.y + PH) {
          t.hp -= 12;
          dead = true;
          if (t.hp <= 0) {
            t.alive = false; t.deaths++; t.respawn = 3;
            if (players[b.o]) players[b.o].kills++;
          }
          break;
        }
      }
    }
    if (dead) bullets.splice(bi, 1);
  }
}

// ---------- Broadcast ----------
function broadcast() {
  const lobbyNames = lobby.map((w) => w.tgName || "Player");
  const pot = (state === "lobby" ? lobby.length : players.length) * STAKE;
  const prizeNow = state === "lobby" ? pot - Math.floor((pot * HOUSE_PERCENT) / 100) : roundPrize;
  let pl, bl;
  if (state === "playing") {
    pl = players.map((p) => ({
      i: p.id, n: p.name, x: Math.round(p.x), y: Math.round(p.y), h: Math.max(0, Math.round(p.hp)),
      k: p.kills, d: p.deaths, a: p.alive ? 1 : 0, g: Number(p.aim.toFixed(2)), f: Math.round(p.fuel),
      am: p.ammo,
    }));
    bl = bullets.map((b) => [Math.round(b.x), Math.round(b.y)]);
  }
  let roster;
  let onlineCount = 0;
  const online = {};
  wss.clients.forEach((c) => {
    if (c.authed && c.tgId) { online[c.tgId] = c; onlineCount++; }
  });
  if (Object.keys(online).some((k) => ADMINS.has(k))) {
    const ids = new Set(Object.keys(wallets).filter((k) => !k.startsWith("anon")));
    Object.keys(online).forEach((k) => ids.add(k));
    roster = Array.from(ids).map((k) => ({
      id: k,
      name: names[k] || (online[k] && online[k].tgName) || "Player",
      balance: wallets[k] === undefined ? START_BALANCE : wallets[k],
      online: !!online[k],
    }));
    roster.sort((a, b) => (b.online - a.online) || (b.balance - a.balance));
    roster = roster.slice(0, 300);
  }
  wss.clients.forEach((c) => {
    if (c.readyState !== 1 || !c.authed) return;
    const isAdmin = !!c.tgId && ADMINS.has(c.tgId);
    c.send(JSON.stringify({
      type: "state", state, countdown,
      timeLeft: Math.max(0, Math.ceil(timeLeft)), matchSeconds,
      lobby: lobbyNames, inLobby: lobby.includes(c),
      me: c.slot === undefined ? -1 : c.slot,
      pl, b: bl, result,
      balance: balanceOf(c), stake: STAKE, prize: prizeNow,
      maxPlayers: MAX_PLAYERS, minPlayers: MIN_PLAYERS, housePercent: HOUSE_PERCENT,
      isAdmin, roster: isAdmin ? roster : undefined,
      houseTotal: isAdmin ? houseTotal : undefined,
      onlineCount: isAdmin ? onlineCount : undefined,
    }));
  });
}

let tickN = 0;
setInterval(() => {
  tickN++;
  if (state === "playing") {
    step(DT);
    timeLeft -= DT;
    if (timeLeft <= 0 || players.every((p) => p.left)) finishMatch();
    broadcast();
  } else if (tickN % 30 === 0) {
    if (state === "lobby") {
      if (lobby.length >= MIN_PLAYERS && hostOnline()) {
        countdown--;
        if (lobby.length >= MAX_PLAYERS && countdown > 5) countdown = 5;
        if (countdown <= 0) startMatch();
      } else {
        countdown = LOBBY_SECONDS;
      }
    } else if (state === "result") {
      countdown--;
      if (countdown <= 0) backToLobby();
    }
    broadcast();
  }
}, 33);

// The host must be online for a match to start
function hostOnline() {
  let on = false;
  wss.clients.forEach((c) => {
    if (c.authed && c.tgId && ADMINS.has(c.tgId)) on = true;
  });
  return on;
}

// ---------- Connections ----------
wss.on("connection", (ws) => {
  ws.wid = nextId++;
  ws.slot = -1;
  ws.authed = !BOT_TOKEN;
  ws.on("close", () => {
    leaveLobby(ws);
    if (state === "playing" && ws.slot >= 0) {
      const p = players[ws.slot];
      if (p && p.ws === ws) {
        p.ws = null;
        p.left = true;
        p.alive = false;
        p.inp = { l: 0, r: 0, u: 0, d: 0, f: 0, a: 0 };
      }
    }
  });
  ws.on("message", (m) => {
    let d;
    try { d = JSON.parse(m); } catch (e) { return; }
    if (d.type === "auth") return handleAuth(ws, d.initData);
    if (!ws.authed) return;

    if (d.type === "input") {
      if (state !== "playing" || ws.slot < 0) return;
      const p = players[ws.slot];
      if (!p || p.ws !== ws) return;
      p.inp = {
        l: d.l ? 1 : 0, r: d.r ? 1 : 0, u: d.u ? 1 : 0, d: d.d ? 1 : 0, f: d.f ? 1 : 0,
        a: Number.isFinite(Number(d.a)) ? Number(d.a) : 0,
      };
    } else if (d.type === "join") {
      if (state !== "lobby") { sendTo(ws, { type: "busy" }); return; }
      if (lobby.includes(ws)) return;
      if (lobby.length >= MAX_PLAYERS) { sendTo(ws, { type: "full" }); return; }
      if (balanceOf(ws) < STAKE) { sendTo(ws, { type: "nofunds" }); return; }
      lobby.push(ws);
      broadcast();
    } else if (d.type === "leave") {
      if (state === "lobby") { leaveLobby(ws); broadcast(); }
    } else if (d.type === "deposit") {
      if (!ws.tgId || !ADMINS.has(ws.tgId)) { sendTo(ws, { type: "notadmin" }); return; }
      const amt = Math.trunc(Number(d.amount));
      const target = String(d.target || "").trim();
      if (!/^\d{1,20}$/.test(target) || !Number.isFinite(amt) || amt === 0 || Math.abs(amt) > MAX_DEPOSIT) {
        sendTo(ws, { type: "badamount" });
        return;
      }
      addBalance(target, amt, "host");
      console.log("HOST ADD", ws.tgId, "->", target, amt);
      broadcast();
    } else if (d.type === "settime") {
      if (!ws.tgId || !ADMINS.has(ws.tgId)) { sendTo(ws, { type: "notadmin" }); return; }
      const sec = Math.trunc(Number(d.seconds));
      if (!Number.isFinite(sec) || sec < 30 || sec > 1800) { sendTo(ws, { type: "badtime" }); return; }
      matchSeconds = sec;
      save([["HSET", "m_settings", "match", String(sec)]]);
      sendTo(ws, { type: "timeset", seconds: sec });
      broadcast();
    }
  });
  if (ws.authed) broadcast();
});

const PORT = process.env.PORT || 3000;
async function start() {
  for (let i = 0; i < 5 && DB_ON && !dbOk; i++) {
    await loadDb();
    if (!dbOk) await new Promise((r) => setTimeout(r, 3000));
  }
  if (!DB_ON) console.log("No database set: data is lost when the server restarts.");
  server.listen(PORT, () => {
    console.log("HodMilitia running on " + PORT);
    setupBot();
  });
  if (DB_ON && !dbOk) setInterval(() => { if (!dbOk) loadDb(); }, 60000);
}
start();
