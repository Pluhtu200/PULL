const express = require('express');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const FILE = path.join(__dirname, 'data.json');
const PALETTE = ['#f5a623', '#5b9bd5', '#e85d75', '#58c47a', '#b07cff', '#2ec4b6', '#ff8c42', '#c9d1d9'];

// ---------- Новости CS2 ----------
let newsCache = { items: [], updatedAt: 0 };
const NEWS_TTL = 30 * 60 * 1000;

// ---------- Хранилище ----------
const defaults = () => ({
  tournament: {
    name: 'PULL', tagline: 'Собери команду и пройди сетку до финала', emoji: '', accent: '#f5a623',
    prize: '10 000 ₽', startsAt: '', status: 'registration', regOpen: true, maxTeams: 16, playersPerTeam: 5,
    seeding: 'random', steamRequired: true, bo: 1, semiBo: 1, finalBo: 3, rounds: 0, announcement: '', discord: '', twitch: '',
    rules: '1. Состав: 5 игроков и до 2 запасных.\n2. Опоздание больше 10 минут: техническое поражение.\n3. Читы, скрипты и намеренный слив ведут к дисквалификации.\n4. Спорные ситуации решает организатор.',
    maps: ['Mirage', 'Inferno', 'Nuke', 'Ancient', 'Anubis', 'Dust2', 'Overpass'],
    trap1: 'Здесь может быть любой текст: формат, расписание, призовой фонд.',
    trap2: 'Второй блок выезжает справа. Текст можно поменять в админке или прямо в HTML.',
    trap3: 'Discord, Twitch и другие ссылки — всё можно написать здесь.'
  },
  teams: [], matches: [], log: [], seq: 0, auth: null, users: {}, sessions: {}
});
let db = defaults();
try {
  const s = JSON.parse(fs.readFileSync(FILE, 'utf8'));
  db = { ...db, ...s, tournament: { ...db.tournament, ...s.tournament } };
} catch (e) {
  console.log('data.json read failed:', e.message);
}
if (db.tournament.name === 'CS2 Arena Cup') { db.tournament.name = 'PULL'; if (db.tournament.emoji === '🎯') db.tournament.emoji = ''; }

function save() {
  try { fs.writeFileSync(FILE + '.tmp', JSON.stringify(db, null, 2)); fs.renameSync(FILE + '.tmp', FILE); }
  catch (e) { console.log('local save failed:', e.message); }
  persist();
  broadcast();
}

// ---------- Постоянное хранилище ----------
// На бесплатном Render файлы удаляются при каждом перезапуске, поэтому вся база дополнительно
// хранится во внешнем бесплатном Redis (Upstash). Включается переменными UPSTASH_REDIS_REST_URL и UPSTASH_REDIS_REST_TOKEN.
const REMOTE_URL = process.env.UPSTASH_REDIS_REST_URL, REMOTE_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const REMOTE = !!(REMOTE_URL && REMOTE_TOKEN), REMOTE_KEY = process.env.DB_KEY || 'cs2arena:db';
let remoteReady = false, remoteTimer = null, remoteBusy = false;
async function remoteCmd(args) {
  const r = await fetch(REMOTE_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + REMOTE_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(args), signal: AbortSignal.timeout(8000) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || j.error) throw new Error(j.error || 'HTTP ' + r.status);
  return j.result;
}
function persist() {
  if (!REMOTE || !remoteReady) return;
  clearTimeout(remoteTimer); remoteTimer = setTimeout(flushRemote, 400);
}
async function flushRemote() {
  if (remoteBusy) { remoteTimer = setTimeout(flushRemote, 400); return; }
  remoteBusy = true;
  try { await remoteCmd(['SET', REMOTE_KEY, JSON.stringify(db)]); }
  catch (e) { console.log('remote save failed, retry in 5s:', e.message); remoteTimer = setTimeout(flushRemote, 5000); }
  finally { remoteBusy = false; }
}
async function loadRemote() {
  if (!REMOTE) return;
  for (let i = 1; i <= 5; i++) {
    try {
      const raw = await remoteCmd(['GET', REMOTE_KEY]);
      if (raw) { const j = JSON.parse(raw); db = { ...defaults(), ...j, tournament: { ...defaults().tournament, ...j.tournament } }; console.log('Данные загружены из Upstash. Команд:', db.teams.length); }
      else { db.sessions = {}; console.log('В Upstash пока пусто: сохраняю текущие данные (без сессий).'); await remoteCmd(['SET', REMOTE_KEY, JSON.stringify(db)]); }
      remoteReady = true; return;
    } catch (e) { console.log(`Upstash недоступен (попытка ${i}/5):`, e.message); await new Promise(r => setTimeout(r, 2000)); }
  }
  // Не стартуем с пустой базой, иначе можно затереть настоящие данные
  console.log('ОШИБКА: не удалось связаться с Upstash. Проверь переменные UPSTASH_REDIS_REST_URL и UPSTASH_REDIS_REST_TOKEN.');
  process.exit(1);
}
for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, async () => {
  try { if (REMOTE && remoteReady) await remoteCmd(['SET', REMOTE_KEY, JSON.stringify(db)]); } catch (e) {}
  process.exit(0);
});
function log(text) { db.log.push({ id: ++db.seq, t: Date.now(), text }); db.log = db.log.slice(-60); }

const clients = new Set();
function broadcast() { for (const r of clients) r.write(`data: ${Date.now()}\n\n`); }
setInterval(() => { for (const r of clients) r.write(': ping\n\n'); }, 25000);

const clean = (s, n) => String(s || '').replace(/\s+/g, ' ').trim().slice(0, n);
const url = s => /^https?:\/\/[^\s"'<>]{3,200}$/.test(String(s || '').trim()) ? String(s).trim() : '';
const isoOrEmpty = s => s && !isNaN(Date.parse(s)) ? new Date(s).toISOString() : '';
const hex = s => /^#[0-9a-f]{6}$/i.test(s) ? s : null;
const safeEq = (a, b) => { const x = Buffer.from(String(a)), y = Buffer.from(String(b)); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const hashPw = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const checkPw = pw => db.auth ? safeEq(hashPw(pw, db.auth.salt), db.auth.hash) : safeEq(pw, process.env.ADMIN_PASSWORD || 'admin123');
const tokens = new Set();
const hits = new Map();
function limited(key, max, ms) {
  const now = Date.now(), arr = (hits.get(key) || []).filter(t => now - t < ms);
  arr.push(now); hits.set(key, arr);
  return arr.length > max;
}
const clientIp = req => req.get('cf-connecting-ip') || req.ip;
const failHits = new Map();
const tooManyFails = (key, max, ms) => { const now = Date.now(), a = (failHits.get(key) || []).filter(t => now - t < ms); failHits.set(key, a); return a.length >= max; };
const addFail = key => { const a = failHits.get(key) || []; a.push(Date.now()); failHits.set(key, a); };
setInterval(() => { const now = Date.now(); for (const m of [hits, failHits]) for (const [k, a] of m) if (!a.some(t => now - t < 10 * 60 * 1000)) m.delete(k); }, 10 * 60 * 1000);
const admin = (req, res, next) => tokens.has(req.get('x-token')) ? next() : res.status(401).json({ error: 'Нужен вход администратора' });
const fail = (res, msg, code = 400) => res.status(code).json({ error: msg });
const T = () => db.tournament;
const team = id => db.teams.find(t => t.id === id);
const tname = id => (team(id) || {}).name || '?';
const strip = ({ contact, ...rest }) => rest;

// ---------- Вход через Steam ----------
const STEAM_OP = 'https://steamcommunity.com/openid/login';
const IDSEL = 'http://specs.openid.net/auth/2.0/identifier_select';
const SESSION_MS = 30 * 24 * 3600 * 1000;
const baseUrl = req => (process.env.PUBLIC_URL || `${/^(localhost|127\.0\.0\.1)(:|$)/.test(req.get('host') || '') ? 'http' : 'https'}://${req.get('host')}`).replace(/\/$/, '');
const avatarUrl = u => /^https:\/\/(?:[a-z0-9-]+\.)*(?:steamstatic\.com|akamaihd\.net)\/[\w\/.\-]+$/i.test(String(u || '')) ? String(u) : '';
const profileUrl = id => `https://steamcommunity.com/profiles/${id}`;
function parseCookies(req) {
  return Object.fromEntries((req.headers.cookie || '').split(';').map(x => x.trim().split(/=(.*)/s).slice(0, 2)).filter(a => a[0]));
}
function currentUser(req) {
  const sid = parseCookies(req).sid, ses = sid && db.sessions[sid];
  return ses && ses.exp > Date.now() ? db.users[ses.steamId] || null : null;
}
function meOf(u) {
  if (!u) return null;
  const mine = db.teams.find(t => t.ownerId === u.steamId);
  const inTeam = db.teams.find(t => (t.members || []).some(m => m.steamId === u.steamId));
  return {
    steamId: u.steamId, name: u.name, avatar: u.avatar, url: profileUrl(u.steamId),
    teamId: mine ? mine.id : null,
    memberTeamId: inTeam ? inTeam.id : null,
    isCaptain: !!mine
  };
}
async function verifySteam(q, base) {
  if (q['openid.mode'] !== 'id_res') return { why: q['openid.mode'] === 'cancel' ? 'cancel' : 'mode' };
  if (q['openid.op_endpoint'] !== STEAM_OP) return { why: 'endpoint' };
  if (!String(q['openid.return_to'] || '').startsWith(base + '/auth/steam/return')) return { why: 'return_to' };
  const m = /^https:\/\/steamcommunity\.com\/openid\/id\/(\d{17})$/.exec(String(q['openid.claimed_id'] || ''));
  if (!m) return { why: 'claimed_id' };
  const body = new URLSearchParams();
  for (const [k, v] of Object.entries(q)) if (k.startsWith('openid.')) body.set(k, String(v));
  body.set('openid.mode', 'check_authentication');
  let r, txt;
  try {
    r = await fetch(STEAM_OP, { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body, signal: AbortSignal.timeout(8000) });
    txt = await r.text();
  } catch (e) { return { why: 'network' }; }
  if (!r.ok) return { why: 'steam_http_' + r.status };
  return /is_valid\s*:\s*true/.test(txt) ? { id: m[1] } : { why: 'steam_invalid' };
}
async function steamProfile(id) {
  try {
    const r = await fetch(profileUrl(id) + '?xml=1', { signal: AbortSignal.timeout(5000) }), x = await r.text();
    const n = /<steamID><!\[CDATA\[([\s\S]*?)\]\]><\/steamID>/.exec(x), a = /<avatarFull><!\[CDATA\[([\s\S]*?)\]\]><\/avatarFull>/.exec(x);
    return { name: clean(n && n[1], 32), avatar: avatarUrl(a && a[1]) };
  } catch (e) { return { name: '', avatar: '' }; }
}

const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '300kb' }));
app.use(express.static(path.join(__dirname, 'public')));

// ---------- Публичное API ----------
app.get('/api/state', (req, res) => {
  const adm = tokens.has(req.get('x-token'));
  res.json({ tournament: db.tournament, teams: db.teams.map(t => adm ? t : strip(t)), matches: db.matches, log: db.log.slice(-30), admin: adm, me: meOf(currentUser(req)) });
});
app.get('/api/events', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  res.write('\n'); clients.add(res);
  req.on('close', () => clients.delete(res));
});

app.get('/api/news', async (req, res) => {
  if (Date.now() - newsCache.updatedAt < NEWS_TTL && newsCache.items.length) return res.json(newsCache);
  try {
    const r = await fetch('https://api.steampowered.com/ISteamNews/GetNewsForApp/v2/?appid=730&count=10&maxlength=0&format=json', { signal: AbortSignal.timeout(8000) });
    const j = await r.json();
    const items = (j.appnews && j.appnews.newsitems || []).map(n => {
      let img = '';
      if (n.contents) {
        const m = /<img[^>]+src=["']([^"']+)["']/i.exec(n.contents) || /!\[[^\]]*\]\(([^)]+)\)/.exec(n.contents);
        if (m) img = m[1];
      }
      return {
        title: n.title || '',
        link: n.url || '',
        date: n.date ? new Date(n.date * 1000).toLocaleString('ru', { day: 'numeric', month: 'long', hour: '2-digit', minute: '2-digit' }) : '',
        image: img
      };
    });
    newsCache = { items, updatedAt: Date.now() };
    res.json(newsCache);
  } catch (e) {
    res.json({ items: newsCache.items, updatedAt: newsCache.updatedAt, error: 'не удалось обновить' });
  }
});

function teamFields(b) {
  const players = (Array.isArray(b.players) ? b.players : String(b.players || '').split('\n')).map(p => clean(p, 24)).filter(Boolean).slice(0, 10);
  return { name: clean(b.name, 24), captain: clean(b.captain, 24), contact: clean(b.contact, 40), logo: clean(b.logo, 200), color: hex(b.color), players };
}
function addTeam(f) {
  const t = { id: crypto.randomUUID(), ...f, color: f.color || PALETTE[db.teams.length % PALETTE.length], dq: false, members: [] };
  db.teams.push(t); log(`Зарегистрирована команда ${t.name}`); save(); return t;
}
const dupName = (name, exceptId) => db.teams.some(x => x.id !== exceptId && x.name.toLowerCase() === name.toLowerCase());

app.post('/api/teams', (req, res) => {
  if (limited('reg:' + ((currentUser(req) || {}).steamId || clientIp(req)), 8, 10 * 60 * 1000)) return fail(res, 'Слишком много попыток, подожди немного', 429);
  const t = T(), u = currentUser(req);
  if (t.status !== 'registration' || !t.regOpen) return fail(res, 'Регистрация закрыта');
  if (db.teams.length >= t.maxTeams) return fail(res, 'Все слоты заняты');
  if (t.steamRequired && !u) return fail(res, 'Войди через Steam, чтобы записать команду', 401);
  if (u && db.teams.some(x => x.ownerId === u.steamId)) return fail(res, 'У тебя уже есть команда');
  if (u && db.teams.some(x => (x.members || []).some(m => m.steamId === u.steamId))) return fail(res, 'Ты уже состоишь в команде');
  const f = teamFields(req.body); f.color = null; f.logo = '';
  if (u) Object.assign(f, { captain: u.name, contact: '', ownerId: u.steamId, ownerAvatar: u.avatar, ownerUrl: profileUrl(u.steamId) });
  if (!f.name || !f.captain) return fail(res, 'Заполни название и капитана');
  if (dupName(f.name)) return fail(res, 'Команда с таким названием уже есть');
  const created = addTeam(f);
  if (u) { created.members.push({ steamId: u.steamId, name: u.name, avatar: u.avatar, role: 'captain' }); save(); }
  res.json(strip(created));
});

app.post('/api/teams/:id/join', (req, res) => {
  const u = currentUser(req), t = team(req.params.id);
  if (!u) return fail(res, 'Войди через Steam', 401);
  if (!t) return fail(res, 'Команда не найдена', 404);
  if (T().status !== 'registration') return fail(res, 'Регистрация закрыта');
  if (db.teams.some(x => x.ownerId === u.steamId)) return fail(res, 'Ты уже капитан другой команды');
  if (db.teams.some(x => (x.members || []).some(m => m.steamId === u.steamId))) return fail(res, 'Ты уже состоишь в команде');
  const limit = T().playersPerTeam + 2;
  if ((t.members || []).length >= limit) return fail(res, 'В команде уже максимум игроков');
  t.members = t.members || [];
  t.members.push({ steamId: u.steamId, name: u.name, avatar: u.avatar, role: 'player' });
  log(`${u.name} вступил в команду ${t.name}`);
  save(); res.json({ ok: true });
});

app.post('/api/teams/:id/leave', (req, res) => {
  const u = currentUser(req), t = team(req.params.id);
  if (!u) return fail(res, 'Войди через Steam', 401);
  if (!t) return fail(res, 'Команда не найдена', 404);
  if (t.ownerId === u.steamId) return fail(res, 'Капитан не может покинуть команду. Удалить команду может только капитан');
  t.members = (t.members || []).filter(m => m.steamId !== u.steamId);
  log(`${u.name} покинул команду ${t.name}`);
  save(); res.json({ ok: true });
});

function ownTeam(req, res) {
  const u = currentUser(req), t = team(req.params.id);
  if (!u || !t || t.ownerId !== u.steamId) { fail(res, 'Это не твоя команда', 403); return null; }
  if (T().status !== 'registration') { fail(res, 'После старта команду менять нельзя'); return null; }
  return t;
}
app.patch('/api/teams/:id', (req, res) => {
  const t = ownTeam(req, res); if (!t) return;
  const f = teamFields(req.body);
  if (!f.name) return fail(res, 'Введи название команды');
  if (dupName(f.name, t.id)) return fail(res, 'Команда с таким названием уже есть');
  if (f.players.length > T().playersPerTeam + 2) return fail(res, `Максимум ${T().playersPerTeam + 2} игроков`);
  if (f.logo && !/^https?:\/\/.+/i.test(f.logo) && f.logo.length > 4) return fail(res, 'Аватар должен быть ссылкой или эмодзи');
  Object.assign(t, { name: f.name, logo: f.logo, color: f.color || t.color });
  save(); res.json({ ok: true });
});
app.delete('/api/teams/:id', (req, res) => {
  const t = ownTeam(req, res); if (!t) return;
  db.teams = db.teams.filter(x => x.id !== t.id); log(`Команда ${t.name} отозвала заявку`);
  save(); res.json({ ok: true });
});

app.get('/auth/steam', (req, res) => {
  const base = baseUrl(req);
  res.redirect(STEAM_OP + '?' + new URLSearchParams({
    'openid.ns': 'http://specs.openid.net/auth/2.0', 'openid.mode': 'checkid_setup',
    'openid.return_to': base + '/auth/steam/return', 'openid.realm': base,
    'openid.identity': IDSEL, 'openid.claimed_id': IDSEL
  }));
});
app.get('/auth/steam/return', async (req, res) => {
  const failKey = 'steamfail:' + clientIp(req);
  if (tooManyFails(failKey, 30, 10 * 60 * 1000)) return res.redirect('/?login=failed&why=limit');
  let v; try { v = await verifySteam(req.query, baseUrl(req)); } catch (e) { v = { why: 'error' }; }
  if (!v.id) {
    addFail(failKey);
    console.log('Вход через Steam не удался:', v.why, '| ожидали адрес:', baseUrl(req), '| return_to от Steam:', req.query['openid.return_to']);
    return res.redirect('/?login=failed&why=' + encodeURIComponent(v.why || 'unknown'));
  }
  const id = v.id, prof = await steamProfile(id), old = db.users[id] || {};
  db.users[id] = { steamId: id, name: prof.name || old.name || 'Player' + id.slice(-4), avatar: prof.avatar || old.avatar || '', createdAt: old.createdAt || Date.now(), lastLogin: Date.now() };
  for (const k of Object.keys(db.sessions)) if (db.sessions[k].exp < Date.now()) delete db.sessions[k];
  const sid = crypto.randomBytes(24).toString('hex');
  db.sessions[sid] = { steamId: id, exp: Date.now() + SESSION_MS };
  res.setHeader('Set-Cookie', `sid=${sid}; HttpOnly; SameSite=Lax; Path=/; Max-Age=${SESSION_MS / 1000}${baseUrl(req).startsWith('https') ? '; Secure' : ''}`);
  save(); res.redirect('/?login=ok');
});
app.post('/api/logout', (req, res) => {
  const sid = parseCookies(req).sid;
  if (sid && db.sessions[sid]) { delete db.sessions[sid]; save(); }
  res.setHeader('Set-Cookie', 'sid=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0');
  res.json({ ok: true });
});

// ---------- Админ ----------
app.post('/api/login', (req, res) => {
  const failKey = 'adminfail:' + clientIp(req);
  if (tooManyFails(failKey, 10, 10 * 60 * 1000)) return fail(res, 'Слишком много неудачных попыток входа', 429);
  if (!checkPw(String(req.body.password || ''))) { addFail(failKey); return fail(res, 'Неверный пароль', 401); }
  const token = crypto.randomBytes(24).toString('hex'); tokens.add(token);
  res.json({ token });
});
app.post('/api/admin/password', admin, (req, res) => {
  const pw = String(req.body.password || '');
  if (pw.length < 6) return fail(res, 'Пароль должен быть не короче 6 символов');
  const salt = crypto.randomBytes(16).toString('hex');
  db.auth = { salt, hash: hashPw(pw, salt) };
  const mine = req.get('x-token'); tokens.clear(); tokens.add(mine);
  save(); res.json({ ok: true });
});
const BOS = [1, 3, 5];
function applyBo() {
  const t = T();
  db.matches.filter(m => m.status === 'pending' && !m.bye).forEach(m => {
    m.bo = m.round === t.rounds - 1 ? t.finalBo : m.round === t.rounds - 2 ? t.semiBo : t.bo;
  });
}
app.post('/api/admin/settings', admin, (req, res) => {
  const t = T(), b = req.body, before = t.announcement;
  if (b.name !== undefined) t.name = clean(b.name, 40) || t.name;
  if (b.tagline !== undefined) t.tagline = clean(b.tagline, 100);
  if (b.emoji !== undefined) t.emoji = clean(b.emoji, 4);
  if (b.accent !== undefined && hex(b.accent)) t.accent = b.accent;
  if (b.prize !== undefined) t.prize = clean(b.prize, 30);
  if (b.startsAt !== undefined) t.startsAt = isoOrEmpty(b.startsAt);
  if (b.announcement !== undefined) t.announcement = clean(b.announcement, 160);
  if (b.discord !== undefined) t.discord = url(b.discord);
  if (b.twitch !== undefined) t.twitch = url(b.twitch);
  if (b.rules !== undefined) t.rules = String(b.rules).slice(0, 3000);
  if (b.maps !== undefined) t.maps = (Array.isArray(b.maps) ? b.maps : String(b.maps).split(',')).map(m => clean(m, 20)).filter(Boolean).slice(0, 20);
  if (b.trap1 !== undefined) t.trap1 = clean(b.trap1, 300);
  if (b.trap2 !== undefined) t.trap2 = clean(b.trap2, 300);
  if (b.trap3 !== undefined) t.trap3 = clean(b.trap3, 300);
  if (b.regOpen !== undefined) t.regOpen = !!b.regOpen;
  if (b.steamRequired !== undefined) t.steamRequired = !!b.steamRequired;
  ['bo', 'semiBo', 'finalBo'].forEach(k => { if (b[k] !== undefined && BOS.includes(+b[k])) t[k] = +b[k]; });
  if (t.status === 'registration') {
    if (b.maxTeams !== undefined && [4, 8, 16, 32].includes(+b.maxTeams) && +b.maxTeams >= db.teams.length) t.maxTeams = +b.maxTeams;
    if (b.playersPerTeam !== undefined && +b.playersPerTeam >= 0 && +b.playersPerTeam <= 10) t.playersPerTeam = Math.floor(+b.playersPerTeam);
    if (['random', 'manual'].includes(b.seeding)) t.seeding = b.seeding;
  }
  applyBo();
  if (t.announcement && t.announcement !== before) log('Объявление: ' + t.announcement);
  save(); res.json({ ok: true });
});

app.post('/api/admin/teams', admin, (req, res) => {
  if (T().status !== 'registration') return fail(res, 'Добавлять команды можно только до старта');
  if (db.teams.length >= T().maxTeams) return fail(res, 'Все слоты заняты');
  const f = teamFields(req.body);
  if (!f.name || !f.captain) return fail(res, 'Заполни название и капитана');
  if (dupName(f.name)) return fail(res, 'Команда с таким названием уже есть');
  res.json(addTeam(f));
});
app.patch('/api/admin/teams/:id', admin, (req, res) => {
  const t = team(req.params.id); if (!t) return fail(res, 'Команда не найдена', 404);
  const f = teamFields(req.body);
  if (!f.name || !f.captain) return fail(res, 'Заполни название и капитана');
  if (dupName(f.name, t.id)) return fail(res, 'Команда с таким названием уже есть');
  Object.assign(t, f, { color: f.color || t.color });
  save(); res.json({ ok: true });
});
app.delete('/api/admin/teams/:id', admin, (req, res) => {
  if (T().status !== 'registration') return fail(res, 'После старта используй дисквалификацию');
  db.teams = db.teams.filter(t => t.id !== req.params.id);
  save(); res.json({ ok: true });
});
app.post('/api/admin/teams/:id/move', admin, (req, res) => {
  if (T().status !== 'registration') return fail(res, 'Порядок меняется только до старта');
  const i = db.teams.findIndex(t => t.id === req.params.id), j = i + (Number(req.body.dir) < 0 ? -1 : 1);
  if (i < 0 || j < 0 || j >= db.teams.length) return fail(res, 'Некуда двигать');
  [db.teams[i], db.teams[j]] = [db.teams[j], db.teams[i]];
  save(); res.json({ ok: true });
});
app.post('/api/admin/teams/:id/dq', admin, (req, res) => {
  const t = team(req.params.id); if (!t) return fail(res, 'Команда не найдена', 404);
  t.dq = !t.dq;
  log(t.dq ? `Команда ${t.name} дисквалифицирована` : `Команда ${t.name} возвращена в турнир`);
  if (t.dq) db.matches.filter(m => m.status !== 'done' && (m.a === t.id || m.b === t.id)).forEach(settle);
  refreshStatus(); save(); res.json({ ok: true });
});

// ---------- Турнир ----------
const seedOrder = n => { let a = [1]; while (a.length < n) { const s = a.length * 2 + 1; a = a.flatMap(x => [x, s - x]); } return a; };
app.post('/api/admin/start', admin, (req, res) => {
  const t = T();
  if (t.status !== 'registration') return fail(res, 'Турнир уже запущен');
  if (db.teams.length < 2) return fail(res, 'Нужно минимум 2 команды');
  const ids = db.teams.map(x => x.id);
  if (t.seeding === 'random') ids.sort(() => Math.random() - 0.5);
  let size = 2; while (size < ids.length) size *= 2;
  const rounds = Math.log2(size), order = seedOrder(size);
  t.rounds = rounds; db.matches = [];
  for (let r = 0; r < rounds; r++)
    for (let i = 0; i < size / 2 ** (r + 1); i++)
      db.matches.push({ id: `${r}-${i}`, round: r, index: i, a: null, b: null, scoreA: 0, scoreB: 0, winner: null, status: 'pending', bye: false, forfeit: false, bo: 1, note: '', scheduledAt: '', stream: '' });
  db.matches.filter(m => m.round === 0).forEach(m => { m.a = ids[order[2 * m.index] - 1] || null; m.b = ids[order[2 * m.index + 1] - 1] || null; });
  t.status = 'live'; applyBo();
  db.matches.filter(m => m.round === 0 && (!m.a || !m.b)).forEach(m => { m.bye = true; setWinner(m, m.a || m.b); });
  log(`Турнир стартовал! Команд: ${db.teams.length}`);
  refreshStatus(); save(); res.json({ ok: true });
});
app.post('/api/admin/reset', admin, (req, res) => {
  db.matches = []; const t = T(); t.status = 'registration'; t.rounds = 0;
  db.teams.forEach(x => x.dq = false); log('Сетка сброшена, снова идёт регистрация');
  save(); res.json({ ok: true });
});
app.post('/api/admin/wipe', admin, (req, res) => {
  db.matches = []; db.teams = []; db.log = []; const t = T(); t.status = 'registration'; t.rounds = 0;
  save(); res.json({ ok: true });
});
app.get('/api/admin/export', admin, (req, res) => {
  const { auth, sessions, ...rest } = db;
  res.set('Content-Disposition', 'attachment; filename="cs2-arena-backup.json"').json(rest);
});
app.post('/api/admin/import', admin, (req, res) => {
  const j = req.body;
  if (!j || !j.tournament || !Array.isArray(j.teams) || !Array.isArray(j.matches)) return fail(res, 'Это не файл резервной копии');
  db = { ...defaults(), ...j, tournament: { ...defaults().tournament, ...j.tournament }, auth: db.auth, sessions: db.sessions };
  save(); res.json({ ok: true });
});

const nextOf = m => db.matches.find(x => x.round === m.round + 1 && x.index === m.index >> 1);
const slot = m => m.index % 2 ? 'b' : 'a';
const need = m => Math.ceil(m.bo / 2);
function setWinner(m, winner, forfeit = false) {
  m.winner = winner; m.status = 'done'; m.forfeit = forfeit;
  const n = nextOf(m);
  if (n) { n[slot(m)] = winner; settle(n); }
}
function settle(m) {
  if (m.status === 'done' || !m.a || !m.b) return;
  const A = team(m.a), B = team(m.b);
  const w = A && A.dq ? m.b : B && B.dq ? m.a : null;
  if (!w) return;
  m.scoreA = w === m.a ? need(m) : 0; m.scoreB = w === m.b ? need(m) : 0;
  setWinner(m, w, true);
  log(`Техническая победа: ${tname(w)}`);
}
function refreshStatus() {
  const t = T(); if (t.status === 'registration') return;
  const final = db.matches.find(x => x.round === t.rounds - 1);
  const was = t.status;
  t.status = final && final.winner ? 'finished' : 'live';
  if (t.status === 'finished' && was !== 'finished') log(`🏆 Чемпион турнира: ${tname(final.winner)}`);
}
function getMatch(req, res) {
  const m = db.matches.find(x => x.id === req.params.id);
  if (!m) { fail(res, 'Матч не найден', 404); return null; }
  return m;
}
function playable(m, res) {
  if (m.bye || !m.a || !m.b) { fail(res, 'Матч недоступен: ещё не известны обе команды'); return false; }
  return true;
}
app.post('/api/admin/matches/:id/info', admin, (req, res) => {
  const m = getMatch(req, res); if (!m) return;
  m.note = clean(req.body.note, 80); m.scheduledAt = isoOrEmpty(req.body.scheduledAt); m.stream = url(req.body.stream);
  save(); res.json({ ok: true });
});
app.post('/api/admin/matches/:id/live', admin, (req, res) => {
  const m = getMatch(req, res); if (!m || !playable(m, res)) return;
  if (m.status === 'done') return fail(res, 'Матч уже завершён');
  if (m.status !== 'live') log(`Начался матч: ${tname(m.a)} vs ${tname(m.b)}`);
  m.status = 'live'; save(); res.json({ ok: true });
});
app.post('/api/admin/matches/:id/score', admin, (req, res) => {
  const m = getMatch(req, res); if (!m || !playable(m, res)) return;
  const a = Number(req.body.scoreA), b = Number(req.body.scoreB), n = need(m);
  if (![a, b].every(x => Number.isInteger(x) && x >= 0 && x <= n) || (a === n && b === n))
    return fail(res, `Некорректный счёт для BO${m.bo}: победитель берёт ${n}`);
  const next = nextOf(m);
  if (next && next.status === 'done') return fail(res, 'Следующий матч уже сыгран. Сначала сбрось его');
  const winner = a === n ? m.a : b === n ? m.b : null, changed = m.winner !== winner;
  m.scoreA = a; m.scoreB = b; m.winner = winner; m.forfeit = false;
  m.status = winner ? 'done' : (a || b || m.status === 'live') ? 'live' : 'pending';
  if (next) {
    next[slot(m)] = winner;
    if (changed) { next.scoreA = next.scoreB = 0; next.status = 'pending'; }
    if (winner) settle(next);
  }
  log(winner ? `Итог: ${tname(m.a)} ${a}:${b} ${tname(m.b)}` : `Счёт: ${tname(m.a)} ${a}:${b} ${tname(m.b)}`);
  refreshStatus(); save(); res.json({ ok: true });
});
 app.post('/api/admin/matches/:id/reset', admin, (req, res) => {
  const m = getMatch(req, res); if (!m || !playable(m, res)) return;
  const next = nextOf(m);
  if (next && next.status === 'done') return fail(res, 'Следующий матч уже сыгран. Сначала сбрось его');
  if (next) { next[slot(m)] = null; next.scoreA = next.scoreB = 0; next.status = 'pending'; }
  m.scoreA = m.scoreB = 0; m.winner = null; m.status = 'pending'; m.forfeit = false;
  log(`Матч ${tname(m.a)} vs ${tname(m.b)} сброшен`);
  refreshStatus(); save(); res.json({ ok: true });
});

app.get('/healthz', (req, res) => res.json({ ok: true, storage: REMOTE ? 'upstash' : 'local-file (на Render пропадает при перезапуске)', teams: db.teams.length, status: db.tournament.status }));

(async () => {
  await loadRemote();
  app.listen(PORT, '0.0.0.0', () => {
    console.log(`CS2 Arena запущен: http://localhost:${PORT} | хранилище: ${REMOTE ? 'Upstash (постоянное)' : 'локальный файл'}`);
    if (!REMOTE) console.log('ВНИМАНИЕ: нет UPSTASH_REDIS_REST_URL/TOKEN. На бесплатном Render данные будут пропадать при перезапуске.');
    if (!db.auth && !process.env.ADMIN_PASSWORD) console.log('ВНИМАНИЕ: пароль админа по умолчанию (admin123). Задай ADMIN_PASSWORD в настройках Render или смени пароль в админке');
  });
})();
