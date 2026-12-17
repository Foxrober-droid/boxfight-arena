// Boxfight Arena – kleiner Mehrspieler-Server ohne Zusatzpakete.
// Liefert das Spiel aus, verwaltet Räume (4-stelliger Code) und leitet Spieldaten
// zwischen Host und Freunden weiter. Startet auf Wunsch einen Cloudflare-Tunnel,
// damit Freunde über das Internet beitreten können.
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), os = require('os'), zlib = require('zlib');
const { spawn } = require('child_process');

const PORT = +process.env.PORT || 8080;
const DIR = __dirname;
const GAME = path.join(DIR, process.env.BFA_FILE || 'Boxfight-Arena.html');
const log = s => console.log(new Date().toLocaleTimeString('de-DE') + '  ' + s);
const MAX_PLAYERS = 10, MAX_ROOMS = 300, MAX_MSGS = 900; // Nachrichten pro Sekunde und Verbindung
// Im Internet (z. B. Render) läuft der Server dauerhaft: kein Tunnel, kein Browser-Fenster.
const CLOUD = !!process.env.RENDER || process.argv.includes('--cloud');
const PUBLIC_URL = (process.env.RENDER_EXTERNAL_URL || '').replace(/\/$/, '');
let tunnelUrl = null, tunnelState = 'off';

const lanUrls = () => {
  const out = [];
  for (const list of Object.values(os.networkInterfaces()))
    for (const a of list || []) if (a.family === 'IPv4' && !a.internal) out.push(`http://${a.address}:${PORT}`);
  return out;
};

/* ---------- HTTP: nur das Spiel und eine Info-Adresse ---------- */
const server = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0];
  if (u === '/' || u === '/index.html') {
    gameFile((err, f) => {
      if (err) { res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('Boxfight-Arena.html fehlt neben server.js'); return; }
      if (req.headers['if-none-match'] === f.etag) { res.writeHead(304, { ETag: f.etag }); res.end(); return; }
      const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
      const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ETag: f.etag, Vary: 'Accept-Encoding' };
      if (gz) h['Content-Encoding'] = 'gzip';
      res.writeHead(200, h); res.end(gz ? f.gz : f.raw);
    });
  } else if (u === '/info') {
    // kurz auf die Datenbank warten, damit die Reset-Kennung dabei ist
    Promise.race([resetP, new Promise(r => setTimeout(r, 6000))]).then(() => {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify({ tunnel: tunnelUrl, tunnelState: CLOUD ? 'cloud' : tunnelState, lan: CLOUD ? [] : lanUrls(), port: PORT, cloud: CLOUD, url: PUBLIC_URL, saves: !!store, reset: resetDone }));
    });
  } else if (u === '/api/save' || u.startsWith('/api/save/')) {
    saveApi(req, res, u);
  } else if (u === '/api/account' || u === '/api/login' || u === '/api/rename') {
    accountApi(req, res, u);
  } else if (u === '/api/players' || u.startsWith('/api/player/')) {
    playersApi(req, res, u);
  } else if (u === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok');
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('Nicht gefunden');
  }
});

/* ---------- Online-Spielstand (Speichercode) ---------- */
// Datenbank: Umgebungsvariable DATABASE_URL (z. B. Neon). Zum Testen ohne Datenbank: BFA_MEMSAVE=1.
const SAVE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789', SAVE_MAX = 60000;
let store = null;
// Einmaliges Löschen aller Konten. Jede Kennung läuft genau einmal; vorher wandert alles in Sicherungstabellen (bfa_backup_<Kennung>_…).
const RESET = 'r20261217';
let resetDone = '', resetP = Promise.resolve();
const RESET_SQL = `CREATE TABLE IF NOT EXISTS bfa_meta (k text PRIMARY KEY, v text NOT NULL, at timestamptz NOT NULL DEFAULT now());
DO $do$ BEGIN
  PERFORM pg_advisory_xact_lock(712171);
  IF NOT EXISTS (SELECT 1 FROM bfa_meta WHERE k = 'reset_${RESET}') THEN
    LOCK TABLE bfa_saves, bfa_users, bfa_friends IN EXCLUSIVE MODE;
    CREATE TABLE bfa_backup_${RESET}_saves AS SELECT * FROM bfa_saves;
    CREATE TABLE bfa_backup_${RESET}_users AS SELECT * FROM bfa_users;
    CREATE TABLE bfa_backup_${RESET}_friends AS SELECT * FROM bfa_friends;
    DELETE FROM bfa_friends;
    DELETE FROM bfa_users;
    DELETE FROM bfa_saves;
    INSERT INTO bfa_meta (k, v) VALUES ('reset_${RESET}', 'ok');
  END IF;
END $do$`;
if (process.env.DATABASE_URL) {
  let Pool = null; try { ({ Pool } = require('pg')); } catch (e) { log('Modul "pg" fehlt – Online-Speichern ist aus.'); }
  if (Pool) {
    const url = process.env.DATABASE_URL, pool = new Pool({ connectionString: url, max: 3, idleTimeoutMillis: 20000, connectionTimeoutMillis: 15000, ...(/sslmode=/.test(url) ? {} : { ssl: true }) });
    pool.on('error', e => log('Datenbank-Fehler: ' + e.message));
    // Tabelle anlegen; schlägt das fehl (Datenbank wacht gerade auf, Netz-Aussetzer),
    // wird es bei der nächsten Anfrage erneut versucht statt bis zum Neustart kaputt zu bleiben.
    let readyP = null;
    const ensure = () => readyP || (readyP = pool.query(`CREATE TABLE IF NOT EXISTS bfa_saves (code text PRIMARY KEY, data jsonb NOT NULL, created timestamptz NOT NULL DEFAULT now(), updated timestamptz NOT NULL DEFAULT now());
      CREATE TABLE IF NOT EXISTS bfa_users (uid text PRIMARY KEY, name text NOT NULL, key text NOT NULL UNIQUE, code text NOT NULL UNIQUE, created timestamptz NOT NULL DEFAULT now());
      CREATE TABLE IF NOT EXISTS bfa_friends (a text NOT NULL, b text NOT NULL, st smallint NOT NULL DEFAULT 0, PRIMARY KEY (a, b));
      CREATE INDEX IF NOT EXISTS bfa_friends_b ON bfa_friends (b)`)
      .then(() => pool.query(RESET_SQL).then(() => { resetDone = RESET; log('Konten-Reset ' + RESET + ' ist erledigt.'); }, e => log('Konten-Reset fehlgeschlagen, nichts gelöscht: ' + e.message)))
      .then(() => log('Datenbank bereit – Online-Speichern ist an.'))
      .catch(e => { readyP = null; log('Datenbank nicht erreichbar: ' + e.message); throw e; }));
    resetP = ensure().catch(() => { });
    // Kurze Verbindungsabbrüche bis zu zweimal wiederholen (alle Abfragen sind wiederholbar).
    const transient = e => /ECONNRESET|ETIMEDOUT|EPIPE|ECONNREFUSED|EAI_AGAIN|terminat|Connection|timeout/i.test(String(e && (e.code || '') + ' ' + e.message));
    const q = async (sql, args) => {
      for (let i = 0; ; i++) {
        try { await ensure(); return await pool.query(sql, args); }
        catch (e) { if (i >= 2 || !transient(e)) throw e; await new Promise(r => setTimeout(r, 400 * (i + 1))); }
      }
    };
    store = {
      async create(code, data) { const r = await q('INSERT INTO bfa_saves (code, data) VALUES ($1, $2) ON CONFLICT DO NOTHING', [code, data]); return r.rowCount === 1; },
      async get(code) { const r = await q('SELECT data, updated FROM bfa_saves WHERE code = $1', [code]); return r.rows[0] ? { data: r.rows[0].data, updated: +new Date(r.rows[0].updated) } : null; },
      async put(code, data) { const r = await q('UPDATE bfa_saves SET data = $2, updated = now() WHERE code = $1', [code, data]); return r.rowCount === 1; },
      async userBy(col, v) { if (!['uid', 'key', 'code'].includes(col)) return null; const r = await q(`SELECT uid, name, key, code FROM bfa_users WHERE ${col} = $1`, [v]); return r.rows[0] || null; },
      // false = Name oder Code ist schon vergeben
      async userAdd(u) { const r = await q('INSERT INTO bfa_users (uid, name, key, code) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [u.uid, u.name, u.key, u.code]); if (r.rowCount === 1) return true; const x = await this.userBy('key', u.key); return !!x && x.uid === u.uid; },
      async userDel(uid) { await q('DELETE FROM bfa_users WHERE uid = $1', [uid]); },
      async userRename(uid, name, key) { try { const r = await q('UPDATE bfa_users SET name = $2, key = $3 WHERE uid = $1', [uid, name, key]); return r.rowCount === 1; } catch (e) { if (e.code === '23505') return false; throw e; } },
      async friends(uid) { const r = await q(`SELECT f.a, f.st, u.uid, u.name, s.data->'prof'->'trBR' AS br, s.data->'prof'->'trBF' AS bf, s.data->'prof'->'trZW' AS zw FROM bfa_friends f JOIN bfa_users u ON u.uid = CASE WHEN f.a = $1 THEN f.b ELSE f.a END LEFT JOIN bfa_saves s ON s.code = u.code WHERE f.a = $1 OR f.b = $1`, [uid]); return r.rows.map(x => ({ uid: x.uid, name: x.name, st: +x.st, mine: x.a === uid, tr: [x.br, x.bf, x.zw] })); },
      // Alle Konten mit den Zahlen für die Spielerliste (der Sicherheitscode bleibt hier)
      async players() { const r = await q(`SELECT u.uid, u.name, s.updated, ${['tr', 'trBR', 'trBF', 'trZW', 'games', 'wins', 'elims'].map(k => `s.data->'prof'->'${k}' AS "${k}"`).join(', ')} FROM bfa_users u LEFT JOIN bfa_saves s ON s.code = u.code ORDER BY u.created LIMIT 5000`); return r.rows.map(x => ({ uid: x.uid, name: x.name, prof: x, updated: +new Date(x.updated) || 0 })); },
      async player(uid) { const r = await q(`SELECT u.uid, u.name, s.updated, s.data->'prof' AS prof, s.data->'pg'->'eqT' AS title FROM bfa_users u LEFT JOIN bfa_saves s ON s.code = u.code WHERE u.uid = $1`, [uid]); const x = r.rows[0]; return x ? { uid: x.uid, name: x.name, prof: x.prof, title: x.title, updated: +new Date(x.updated) || 0 } : null; },
      async frPut(a, b, st) { await q('INSERT INTO bfa_friends (a, b, st) VALUES ($1, $2, $3) ON CONFLICT (a, b) DO UPDATE SET st = $3', [a, b, st]); },
      async frDel(a, b) { await q('DELETE FROM bfa_friends WHERE (a = $1 AND b = $2) OR (a = $2 AND b = $1)', [a, b]); }
    };
  }
} else if (process.env.BFA_MEMSAVE) {
  const mem = new Map(), us = new Map(), fr = new Map();
  resetDone = process.env.BFA_NORESET ? '' : RESET;
  store = {
    async userBy(col, v) { for (const u of us.values()) if (u[col] === v) return { ...u }; return null; },
    async userAdd(u) { for (const x of us.values()) if (x.key === u.key || x.code === u.code) return false; us.set(u.uid, { ...u }); return true; },
    async userDel(uid) { us.delete(uid); },
    async userRename(uid, name, key) { for (const x of us.values()) if (x.key === key && x.uid !== uid) return false; const u = us.get(uid); if (!u) return false; u.name = name; u.key = key; return true; },
    async friends(uid) { const o = []; for (const f of fr.values()) if (f.a === uid || f.b === uid) { const u = us.get(f.a === uid ? f.b : f.a); const p = u && mem.get(u.code)?.data.prof || {}; if (u) o.push({ uid: u.uid, name: u.name, st: f.st, mine: f.a === uid, tr: [p.trBR, p.trBF, p.trZW] }); } return o; },
    async players() { return [...us.values()].map(u => { const s = mem.get(u.code); return { uid: u.uid, name: u.name, prof: s && s.data.prof, updated: s ? s.updated : 0 }; }); },
    async player(uid) { const u = us.get(uid), s = u && mem.get(u.code); return u ? { uid, name: u.name, prof: s && s.data.prof, title: s && s.data.pg && s.data.pg.eqT, updated: s ? s.updated : 0 } : null; },
    async frPut(a, b, st) { fr.set(a + '|' + b, { a, b, st }); },
    async frDel(a, b) { fr.delete(a + '|' + b); fr.delete(b + '|' + a); },
    async create(code, data) { if (mem.has(code)) return false; mem.set(code, { data: JSON.parse(data), updated: Date.now() }); return true; },
    async get(code) { return mem.get(code) || null; },
    async put(code, data) { if (!mem.has(code)) return false; mem.set(code, { data: JSON.parse(data), updated: Date.now() }); return true; }
  };
}
// Schutz: höchstens 40 Anfragen und 12 falsche Codes pro Minute und Adresse
const hits = new Map();
setInterval(() => { const t = Date.now(); for (const [k, v] of hits) if (t - v.t > 60000) hits.delete(k); }, 60000).unref();
const ipOf = req => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
function limited(ip, bad) { const t = Date.now(); let h = hits.get(ip); if (!h || t - h.t > 60000) { h = { t, n: 0, bad: 0 }; hits.set(ip, h); } if (bad) h.bad++; else h.n++; return h.n > 40 || h.bad > 12; }
const json = (res, code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };
function readBody(req, cb) { let n = 0; const parts = []; req.on('data', d => { n += d.length; if (n > SAVE_MAX + 2000) { req.destroy(); return; } parts.push(d); }); req.on('end', () => { try { cb(JSON.parse(Buffer.concat(parts).toString('utf8') || '{}')); } catch (e) { cb(null); } }); req.on('error', () => cb(null)); }
const saveCode = () => { let c = ''; for (let i = 0; i < 8; i++) c += SAVE_CHARS[crypto.randomInt(SAVE_CHARS.length)]; return c; };
const normCode = s => String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
/* ---------- Konten: Benutzername + Sicherheitscode (= Speichercode) ---------- */
// Anzeigename säubern: 3–14 Zeichen, Buchstaben, Ziffern, Leerzeichen, Punkt, Strich, Unterstrich. null = ungültig
function userName(s) { const n = String(s || '').normalize('NFKC').replace(/\s+/g, ' ').trim(); return /^[\p{L}\p{N}_.\- ]{3,14}$/u.test(n) && /[\p{L}\p{N}]/u.test(n) ? n : null; }
const userKey = n => n.toLowerCase().replace(/[\s_.\-]/g, '');
const RESERVED = new Set(['spieler', 'gast', 'admin', 'host', 'bot', 'server', 'system']);
const NAME_ERR = 'Der Benutzername braucht 3 bis 14 Zeichen: Buchstaben, Ziffern, Leerzeichen, Punkt oder Strich.', TAKEN = 'Dieser Benutzername ist schon vergeben.';
const newUid = () => crypto.randomBytes(6).toString('hex');
const made = new Map(); // neue Konten je Adresse: höchstens 15 pro Stunde
setInterval(() => { const t = Date.now(); for (const [k, v] of made) if (t - v.t > 3600000) made.delete(k); }, 600000).unref();
function accountApi(req, res, u) {
  const ip = ipOf(req);
  if (req.method !== 'POST') return json(res, 405, { err: 'Nicht erlaubt.' });
  if (limited(ip)) return json(res, 429, { err: 'Zu viele Anfragen – bitte kurz warten.' });
  if (!store) return json(res, 503, { err: 'Konten sind auf diesem Server nicht eingerichtet.' });
  readBody(req, async b => {
    try {
      if (!b) return json(res, 400, { err: 'Ungültige Anfrage.' });
      const name = userName(b.name), key = name && userKey(name);
      if (!name || key.length < 2) return json(res, 400, { err: NAME_ERR });
      if (u !== '/api/login' && RESERVED.has(key)) return json(res, 409, { err: 'Diesen Namen kannst du nicht nehmen.' });
      if (u === '/api/account') {
        // Seite noch von vor dem Reset offen: sonst käme der alte Fortschritt zurück
        if (resetDone && b.rs !== resetDone) return json(res, 409, { err: 'Alle Konten wurden zurückgesetzt. Bitte lade die Seite einmal neu.' });
        const d = b.data && typeof b.data === 'object' ? JSON.stringify(b.data) : null;
        if (!d || d.length > SAVE_MAX) return json(res, 400, { err: 'Ungültiger Spielstand.' });
        const m = made.get(ip) || { t: Date.now(), n: 0 }; if (m.n >= 15) return json(res, 429, { err: 'Zu viele neue Konten – versuch es später nochmal.' });
        if (await store.userBy('key', key)) return json(res, 409, { err: TAKEN });
        const uid = newUid(); let code = '';
        for (let i = 0; i < 5 && !code; i++) { const c = saveCode(); if (await store.create(c, d)) code = c; }
        if (!code) return json(res, 500, { err: 'Kein Code frei.' });
        if (!(await store.userAdd({ uid, name, key, code }))) return json(res, 409, { err: TAKEN });
        m.n++; made.set(ip, m); log('Neues Konto angelegt');
        return json(res, 200, { code, uid, name, updated: Date.now() });
      }
      const code = normCode(b.code), bad = () => { limited(ip, true); json(res, 403, { err: 'Benutzername und Sicherheitscode passen nicht zusammen.' }); };
      if (code.length !== 8) return bad();
      const sv = await store.get(code); if (!sv) return bad();
      let me = await store.userBy('code', code);
      if (u === '/api/login') {
        if (me && me.key !== key) return bad();
        // Alter Speichercode ohne Konto: der eingegebene Name wird jetzt sein Benutzername
        if (!me) { if (RESERVED.has(key)) return json(res, 409, { err: 'Diesen Namen kannst du nicht nehmen.' }); me = { uid: newUid(), name, key, code }; if (!(await store.userAdd(me))) return json(res, 409, { err: TAKEN + ' Zu deinem Code gehört noch kein Name – such dir einen anderen aus.' }); }
        return json(res, 200, { code, uid: me.uid, name: me.name, data: sv.data, updated: sv.updated });
      }
      // /api/rename: Namen ändern oder einem alten Code erstmals einen Namen geben
      if (me) { if (!(await store.userRename(me.uid, name, key))) return json(res, 409, { err: TAKEN }); }
      else { me = { uid: newUid(), name, key, code }; if (!(await store.userAdd(me))) return json(res, 409, { err: TAKEN }); }
      for (const c of conns) if (c.user && c.user.uid === me.uid) c.user.name = name;
      presence();
      json(res, 200, { uid: me.uid, name });
      store.friends(me.uid).then(l => Promise.all(l.map(f => pushFriends(f.uid)))).catch(() => { });
    } catch (e) { log('Konto-Fehler: ' + (e && e.message)); json(res, 500, { err: 'Die Datenbank antwortet gerade nicht. Versuch es gleich nochmal.' }); }
  });
}

/* ---------- Wer ist online, Freunde, Einladungen ---------- */
// Jede Seite hält dafür eine eigene Verbindung offen; angemeldet wird sie mit dem Sicherheitscode.
let presT = null;
function onlineList() {
  const m = new Map();
  for (const c of conns) if (c.user && !c.closed) { const o = m.get(c.user.uid); if (!o || c.user.at > o.at) m.set(c.user.uid, c.user); }
  return [...m.values()].slice(0, 300).map(u => ({ u: u.uid, n: u.name, t: u.tr, s: u.st }));
}
function presence() { if (presT) return; presT = setTimeout(() => { presT = null; const l = onlineList(), s = JSON.stringify({ t: 'on', l }); for (const c of conns) if (c.user) sendRaw(c, s); }, 500); }
const connsOf = uid => [...conns].filter(c => c.user && c.user.uid === uid && !c.closed);
async function pushFriends(uid) {
  const cs = connsOf(uid); if (!cs.length) return;
  const f = await store.friends(uid), p = x => ({ u: x.uid, n: x.name, t: trOf(x.tr) }), s = JSON.stringify({ t: 'fr', f: f.filter(x => x.st === 1).map(p), i: f.filter(x => !x.st && !x.mine).map(p), o: f.filter(x => !x.st && x.mine).map(p) });
  for (const c of cs) sendRaw(c, s);
}
const trOf = a => [0, 1, 2].map(i => Math.max(0, Math.min(99999, Math.floor(+(Array.isArray(a) ? a[i] : 0)) || 0)));
const stOf = s => ['m', 'g', 'p'].includes(s) ? s : 'm';
async function social(c, m) {
  const say = msg => send(c, { t: 'smsg', msg });
  if (m.t === 'hi') {
    if (!store) return;
    if (limited(c.ip)) return send(c, { t: 'hierr', retry: 1 });
    const code = normCode(m.code), me = code.length === 8 ? await store.userBy('code', code) : null;
    if (!me) { limited(c.ip, true); return send(c, { t: 'hierr' }); }
    if (c.closed) return;
    c.user = { uid: me.uid, name: me.name, tr: trOf(m.tr), st: stOf(m.st), at: Date.now() };
    send(c, { t: 'me', uid: me.uid, name: me.name }); presence(); await pushFriends(me.uid).catch(e => log('Freundesliste: ' + e.message)); return;
  }
  const u = c.user; if (!u) return;
  if (m.t === 'st') { u.tr = trOf(m.tr); u.st = stOf(m.st); u.at = Date.now(); presence(); return; }
  if (m.t === 'fr') {
    const t = Date.now(); if (t - (c.frT || 0) > 60000) { c.frT = t; c.frN = 0; } if (++c.frN > 30) return say('Etwas langsamer bitte.');
    let o = null;
    if (m.a === 'add' && m.name != null) { const n = userName(m.name); o = n && await store.userBy('key', userKey(n)); if (!o) return say('Diesen Benutzernamen gibt es nicht.'); }
    else o = typeof m.u === 'string' && m.u.length < 40 ? await store.userBy('uid', m.u) : null;
    if (!o) return; if (o.uid === u.uid) return say('Das bist du selbst.');
    const all = await store.friends(u.uid), cur = all.find(x => x.uid === o.uid);
    if (m.a === 'add' || m.a === 'ok') {
      if (cur && cur.st === 1) return say('Ihr seid schon befreundet.');
      if (cur && !cur.mine) { await store.frPut(o.uid, u.uid, 1); say('Du bist jetzt mit ' + o.name + ' befreundet.'); for (const x of connsOf(o.uid)) send(x, { t: 'smsg', msg: u.name + ' hat deine Anfrage angenommen.' }); }
      else if (m.a === 'ok') return;
      else if (cur) return say('Deine Anfrage an ' + o.name + ' läuft schon.');
      else { if (all.length >= 150) return say('Deine Freundesliste ist voll.'); await store.frPut(u.uid, o.uid, 0); say('Anfrage an ' + o.name + ' geschickt.'); for (const x of connsOf(o.uid)) send(x, { t: 'smsg', msg: u.name + ' möchte mit dir befreundet sein.' }); }
    } else if (m.a === 'rm') { if (!cur) return; await store.frDel(u.uid, o.uid); }
    else return;
    await Promise.all([pushFriends(u.uid), pushFriends(o.uid)]); return;
  }
  if (m.t === 'inv') {
    const room = rooms.get(String(m.room || '').toUpperCase()); if (!room || typeof m.u !== 'string' || m.u === u.uid) return;
    const t = Date.now(); c.inv = c.inv || new Map(); if (t - (c.inv.get(m.u) || 0) < 8000) return say('Du hast gerade erst eingeladen – warte kurz.');
    const to = connsOf(m.u); if (!to.length) return say('Dieser Spieler ist nicht mehr online.');
    c.inv.set(m.u, t); for (const x of to) send(x, { t: 'inv', u: u.uid, n: u.name, tr: u.tr, room: room.code }); say('Einladung an ' + to[0].user.name + ' geschickt.');
  }
}

/* ---------- Spielerliste und Statistik anderer Spieler ---------- */
// Nur Zahlen und der Titel gehen raus – nie der Sicherheitscode oder der ganze Spielstand.
const pos = v => Math.max(0, Math.min(1e9, Math.round((+v || 0) * 10) / 10)), pick = (o, ks) => { const r = {}; o = o && typeof o === 'object' ? o : {}; for (const k of ks) r[k] = pos(o[k]); return r; };
const trs = p => p && p.trBR == null ? [pos(p.tr), 0, 0] : [pos(p && p.trBR), pos(p && p.trBF), pos(p && p.trZW)];
let plList = null, plAt = 0, plRun = null;
function playersApi(req, res, u) {
  if (req.method !== 'GET') return json(res, 405, { err: 'Nicht erlaubt.' });
  if (limited('p|' + ipOf(req))) return json(res, 429, { err: 'Zu viele Anfragen – bitte kurz warten.' });
  if (!store) return json(res, 503, { err: 'Die Spielerliste gibt es nur auf der Online-Seite.' });
  (async () => {
    if (u === '/api/players') {
      // höchstens alle 30 Sekunden neu aus der Datenbank lesen
      if (!plList || Date.now() - plAt > 30000) {
        plRun = plRun || store.players().then(l => { plList = l.map(x => { const p = x.prof || {}; return { u: x.uid, n: x.name, t: trs(p), g: pos(p.games), w: pos(p.wins), e: pos(p.elims), s: x.updated }; }); plAt = Date.now(); }).finally(() => { plRun = null; });
        await plRun;
      }
      return json(res, 200, { l: plList });
    }
    const uid = u.slice('/api/player/'.length), x = /^[0-9a-f]{6,40}$/.test(uid) ? await store.player(uid) : null;
    if (!x) return json(res, 404, { err: 'Diesen Spieler gibt es nicht.' });
    const p = x.prof && typeof x.prof === 'object' ? x.prof : {}, t = trs(p), st = {};
    for (const m of ['BR', 'BF', 'ZW', 'WR']) st[m] = pick(p.st && p.st[m], ['g', 'w', 'e', 'mx', 'bp']);
    json(res, 200, { u: x.uid, n: x.name, s: x.updated, title: typeof x.title === 'string' ? x.title.slice(0, 40) : '', prof: { ...pick(p, ['best', 'bestBR', 'bestBF', 'bestZW', 'games', 'wins', 'elims']), trBR: t[0], trBF: t[1], trZW: t[2], tr: t[0] + t[1] + t[2], st, tot: pick(p.tot, ['hits', 'shots', 'hs', 'dmg', 'build', 'chest', 'time']) } });
  })().catch(e => { log('Spielerliste: ' + (e && e.message)); json(res, 500, { err: 'Die Datenbank antwortet gerade nicht. Versuch es gleich nochmal.' }); });
}

function saveApi(req, res, u) {
  const ip = ipOf(req);
  if (limited(ip)) return json(res, 429, { err: 'Zu viele Anfragen – bitte kurz warten.' });
  if (!store) return json(res, 503, { err: 'Online-Speichern ist auf diesem Server nicht eingerichtet.' });
  const code = normCode(u.slice('/api/save/'.length)), m = req.method;
  const fail = e => { log('Speicher-Fehler: ' + (e && e.message)); json(res, 500, { err: 'Die Datenbank antwortet gerade nicht. Versuch es gleich nochmal.' }); };
  if (u === '/api/save' && m === 'POST') return readBody(req, async b => {
    const d = b && b.data && typeof b.data === 'object' ? JSON.stringify(b.data) : null;
    if (!d || d.length > SAVE_MAX) return json(res, 400, { err: 'Ungültiger Spielstand.' });
    try { for (let i = 0; i < 5; i++) { const c = saveCode(); if (await store.create(c, d)) { log('Neuer Speichercode angelegt'); return json(res, 200, { code: c, updated: Date.now() }); } } json(res, 500, { err: 'Kein Code frei.' }); } catch (e) { fail(e); }
  });
  if (code.length !== 8) { limited(ip, true); return json(res, 404, { err: 'Diesen Code gibt es nicht.' }); }
  if (m === 'GET') return (async () => { try { const r = await store.get(code); if (!r) { limited(ip, true); return json(res, 404, { err: 'Diesen Code gibt es nicht.' }); } const me = await store.userBy('code', code); json(res, 200, { ...r, name: me ? me.name : '', uid: me ? me.uid : '' }); } catch (e) { fail(e); } })();
  if (m === 'PUT' || m === 'POST') return readBody(req, async b => {
    const d = b && b.data && typeof b.data === 'object' ? JSON.stringify(b.data) : null;
    if (!d || d.length > SAVE_MAX) return json(res, 400, { err: 'Ungültiger Spielstand.' });
    try { if (!(await store.put(code, d))) { limited(ip, true); return json(res, 404, { err: 'Diesen Code gibt es nicht.' }); } json(res, 200, { ok: 1, updated: Date.now() }); } catch (e) { fail(e); }
  });
  json(res, 405, { err: 'Nicht erlaubt.' });
}

// Spieldatei nur neu lesen und packen, wenn sie sich geändert hat
let cache = null;
function gameFile(cb) {
  fs.stat(GAME, (err, st) => {
    if (err) return cb(err);
    const key = st.mtimeMs + ':' + st.size;
    if (cache && cache.key === key) return cb(null, cache);
    fs.readFile(GAME, (e2, raw) => {
      if (e2) return cb(e2);
      zlib.gzip(raw, { level: 9 }, (e3, gz) => {
        if (e3) return cb(e3);
        cache = { key, raw, gz, etag: '"' + crypto.createHash('sha1').update(raw).digest('hex').slice(0, 16) + '"' };
        cb(null, cache);
      });
    });
  });
}

/* ---------- Minimaler WebSocket-Server ---------- */
let nextId = 1;
const conns = new Set();
// Regelmäßig "anpingen", damit Proxys im Internet ruhige Verbindungen nicht schließen
setInterval(() => { for (const c of conns) if (!c.closed) { try { c.sock.write(Buffer.from([0x89, 0])); } catch (e) { } } }, 25000).unref();
const rooms = new Map();
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';

function wsFrame(str) {
  const p = Buffer.from(str, 'utf8'); let h;
  if (p.length < 126) h = Buffer.from([0x81, p.length]);
  else if (p.length < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(p.length, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(p.length), 2); }
  return Buffer.concat([h, p]);
}
function sendRaw(c, str) { if (!c.closed) { try { c.sock.write(wsFrame(str)); } catch (e) { } } }
const send = (c, obj) => sendRaw(c, JSON.stringify(obj));

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if ((req.url || '').split('?')[0] !== '/ws' || !key) { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { sock, id: nextId++, buf: Buffer.alloc(0), frag: [], room: null, isHost: false, name: '', closed: false, n: 0, t: Date.now(), ip: ipOf(req), user: null };
  conns.add(c); sock.on('close', () => conns.delete(c));
  sock.on('data', d => { c.buf = Buffer.concat([c.buf, d]); parse(c); });
  const bye = () => { if (!c.closed) { c.closed = true; leave(c); if (c.user) { c.user = null; presence(); } } };
  sock.on('close', bye); sock.on('end', bye); sock.on('error', bye);
});

function parse(c) {
  for (;;) {
    const b = c.buf; if (b.length < 2) return;
    const fin = b[0] & 0x80, op = b[0] & 0x0f, masked = b[1] & 0x80;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > 2e6) { c.sock.destroy(); return; }
    const mo = off; if (masked) off += 4;
    if (b.length < off + len) return;
    let data = Buffer.from(b.subarray(off, off + len));
    if (masked) for (let i = 0; i < data.length; i++) data[i] ^= b[mo + (i & 3)];
    c.buf = b.subarray(off + len);
    if (op === 8) { c.sock.end(); return; }
    if (op === 9) { try { c.sock.write(Buffer.concat([Buffer.from([0x8a, data.length]), data])); } catch (e) { } continue; }
    if (op === 10) continue;
    c.frag.push(data);
    if (fin) { const s = Buffer.concat(c.frag).toString('utf8'); c.frag = []; onMsg(c, s); }
  }
}

const clean = s => String(s || '').replace(/[<>&"'`]/g, '').trim().slice(0, 14) || 'Spieler';
function newCode() { let c; do { c = ''; for (let i = 0; i < 4; i++) c += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)]; } while (rooms.has(c)); return c; }

function onMsg(c, s) {
  const t = Date.now(); if (t - c.t > 1000) { c.t = t; c.n = 0; } if (++c.n > MAX_MSGS) return;
  let m; try { m = JSON.parse(s); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'ping') { send(c, { t: 'pong', ts: +m.ts || 0 }); return; }
  if (m.t === 'hi' || m.t === 'st' || m.t === 'fr' || m.t === 'inv') {
    // nacheinander abarbeiten, damit schnelle Klicks sich nicht überholen
    if (store) c.q = (c.q || Promise.resolve()).then(() => social(c, m)).catch(e => { log('Online-Fehler: ' + (e && e.message)); send(c, m.t === 'hi' ? { t: 'hierr', retry: 1 } : { t: 'smsg', msg: 'Das hat gerade nicht geklappt. Versuch es nochmal.' }); });
    return;
  }
  if (m.t === 'host') {
    if (rooms.size >= MAX_ROOMS) { send(c, { t: 'err', msg: 'Der Server ist gerade voll. Versuch es gleich nochmal.' }); return; }
    leave(c); const code = newCode();
    rooms.set(code, { code, host: c, clients: new Map() });
    Object.assign(c, { room: code, isHost: true, name: clean(m.name) });
    send(c, { t: 'hosted', code });
    log(`Raum ${code} erstellt von ${c.name}`);
    return;
  }
  if (m.t === 'join') {
    const r = rooms.get(String(m.code || '').toUpperCase().trim());
    if (!r) { send(c, { t: 'err', msg: 'Raum nicht gefunden. Stimmt der Code?' }); return; }
    if (r.clients.size >= MAX_PLAYERS - 1) { send(c, { t: 'err', msg: 'Der Raum ist voll (10 Spieler).' }); return; }
    leave(c);
    Object.assign(c, { room: r.code, isHost: false, name: clean(m.name) });
    r.clients.set(c.id, c);
    send(c, { t: 'joined', code: r.code, id: c.id });
    send(r.host, { t: 'cjoin', id: c.id, name: c.name });
    log(`${c.name} ist Raum ${r.code} beigetreten (${r.clients.size + 1} Spieler)`);
    return;
  }
  if (m.t === 'leave') { leave(c); return; }
  const r = c.room && rooms.get(c.room); if (!r) return;
  if (c.isHost) {
    // Host -> ein Client (to) oder alle Clients
    if (m.t !== 'r') return;
    const out = JSON.stringify(m.d);
    if (m.to != null) { const t = r.clients.get(m.to); if (t) sendRaw(t, out); }
    else for (const t of r.clients.values()) sendRaw(t, out);
  } else {
    // Client -> Host
    sendRaw(r.host, JSON.stringify({ t: 'c', from: c.id, d: m }));
  }
}

function leave(c) {
  const r = c.room && rooms.get(c.room);
  c.room = null;
  if (!r) return;
  if (r.host === c) {
    for (const t of r.clients.values()) { t.room = null; send(t, { t: 'hostleft' }); }
    rooms.delete(r.code); log(`Raum ${r.code} geschlossen`);
  } else if (r.clients.delete(c.id)) {
    send(r.host, { t: 'cleave', id: c.id }); log(`${c.name} hat Raum ${r.code} verlassen`);
  }
}


/* ---------- Cloudflare-Tunnel für Freunde über das Internet ---------- */
let cf = null, cfTries = 0, cfLast = [], cfStop = false, cfHad = false;
function startTunnel() {
  const local = path.join(DIR, 'cloudflared.exe');
  const bin = fs.existsSync(local) ? local : 'cloudflared';
  tunnelState = 'starting'; cfLast = [];
  try { cf = spawn(bin, ['tunnel', '--no-autoupdate', '--protocol', 'http2', '--url', `http://localhost:${PORT}`], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true }); }
  catch (e) { cf = null; noTunnel(); return; }
  const me = cf, t0 = Date.now(); let gotUrl = false;
  cf.on('error', () => { if (cf === me) cf = null; noTunnel(); });
  const scan = d => {
    for (const l of String(d).split(/\r?\n/)) if (/ERR|error|failed/i.test(l)) { cfLast.push(l.replace(/^\S+\s+/, '').slice(0, 160)); if (cfLast.length > 4) cfLast.shift(); }
    const m = String(d).match(/https:\/\/[a-z0-9-]+\.trycloudflare\.com/);
    if (m && !gotUrl) { gotUrl = true; tunnelUrl = m[0]; tunnelState = 'ready'; banner(cfHad); cfHad = true; }
  };
  cf.stdout.on('data', scan); cf.stderr.on('data', scan);
  cf.on('exit', code => {
    if (cf === me) cf = null; tunnelUrl = null; tunnelState = 'failed';
    if (cfStop) return;
    if (Date.now() - t0 > 120000) cfTries = 0;
    console.log('');
    log((gotUrl ? '[GETRENNT] Der Freundes-Link geht gerade NICHT mehr.' : '[FEHLER] Freundes-Link konnte nicht erstellt werden.') + (cfLast.length ? '  (Grund: ' + cfLast[cfLast.length - 1] + ')' : ''));
    console.log('           Du selbst kannst weiterspielen: http://localhost:' + PORT);
    if (cfTries < 6) { const w = [3, 5, 10, 20, 30, 60][cfTries++]; console.log('           Neuer Versuch in ' + w + ' Sekunden … danach gibt es einen NEUEN Link.\n'); tunnelState = 'starting'; setTimeout(startTunnel, w * 1000); }
    else { console.log('           Klappt gerade nicht. Prüfe dein Internet und starte Starten.bat neu.'); console.log('           Freunde im selben WLAN können trotzdem beitreten:'); for (const u of lanUrls()) console.log('             ' + u); console.log(''); }
  });
}
function noTunnel() {
  tunnelState = 'failed';
  console.log('\n  Hinweis: cloudflared wurde nicht gefunden. Freunde im selben WLAN können trotzdem beitreten:');
  for (const u of lanUrls()) console.log('    ' + u);
  console.log('  Für einen Internet-Link starte das Spiel über Starten.bat.\n');
}
function banner(isNew) {
  const line = '='.repeat(Math.max(64, tunnelUrl.length + 10));
  console.log('\n' + line);
  console.log(isNew ? '  [NEUER LINK]  Der alte Link geht nicht mehr – schick deinen Freunden diesen:' : '  [BEREIT]  Freundes-Link (schon in der Zwischenablage):');
  console.log('');
  console.log('      ' + tunnelUrl);
  console.log('');
  console.log('  Am einfachsten: Im Spiel auf "Mehrspieler" > "Spiel hosten" klicken und dort');
  console.log('  "Kopieren" drücken – dieser Link enthält schon den Raum-Code.');
  console.log('  Der Link gilt nur, solange dieses Fenster offen ist.');
  console.log(line + '\n');
  try { const p = spawn('clip', [], { stdio: ['pipe', 'ignore', 'ignore'] }); p.on('error', () => { }); p.stdin.end(tunnelUrl); } catch (e) { }
}

server.listen(PORT, () => {
  if (CLOUD) { log('Boxfight Arena läuft dauerhaft auf Port ' + PORT + (PUBLIC_URL ? ' – ' + PUBLIC_URL : '')); return; }
  console.log('\n  ================================================================');
  console.log('    BOXFIGHT ARENA – Server läuft');
  console.log('  ================================================================');
  console.log(`    Du spielst hier:        http://localhost:${PORT}`);
  for (const u of lanUrls()) console.log(`    Freunde im selben WLAN: ${u}`);
  console.log('    Dieses Fenster OFFEN LASSEN, solange ihr spielt (Beenden: Strg+C).');
  console.log('  ================================================================');
  if (!process.argv.includes('--no-tunnel')) console.log('\n  Freundes-Link fürs Internet wird erstellt … (dauert ein paar Sekunden)');
  if (!process.argv.includes('--no-tunnel')) startTunnel();
  if (!process.argv.includes('--no-browser')) {
    try { spawn('cmd', ['/c', 'start', '', `http://localhost:${PORT}`], { detached: true, stdio: 'ignore', windowsHide: true }).unref(); } catch (e) { }
  }
});
server.on('error', e => {
  if (e.code === 'EADDRINUSE') console.log(`\n  Port ${PORT} ist schon belegt – läuft der Server bereits in einem anderen Fenster?\n`);
  else console.log(e);
  process.exit(1);
});
const stop = () => { cfStop = true; if (cf) try { cf.kill(); } catch (e) { } process.exit(0); };
process.on('SIGINT', stop); process.on('SIGTERM', stop);
process.on('exit', () => { cfStop = true; if (cf) try { cf.kill(); } catch (e) { } });
