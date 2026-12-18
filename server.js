/**
 * AFM — Afrique Football Management
 * Serveur de l'application de gestion du club.
 *
 * Rôles :
 *   admin     → tout, y compris finances, comptes d'accès et paramètres
 *   dirigeant → gère joueurs, matchs, entraînements, annonces, absences, bibliothèque (pas finances / comptes / paramètres)
 *   joueur    → son espace : annonces, calendrier, ses absences, bibliothèque
 *   fan       → vitrine : annonces publiques, calendrier et résultats, effectif, bibliothèque (inscription libre par téléphone)
 *
 * - Sans framework : modules intégrés de Node.js (+ "pg" pour PostgreSQL).
 * - Base de données : PostgreSQL si DATABASE_URL est défini, sinon des fichiers locaux (développement uniquement).
 */
"use strict";
const http = require("node:http");
const fs = require("node:fs");
const fsp = require("node:fs/promises");
const path = require("node:path");
const crypto = require("node:crypto");
const zlib = require("node:zlib");

const PORT = Number(process.env.PORT) || 3000;
const SECRET = process.env.SESSION_SECRET || "";
const ADMIN_USERNAME = (process.env.ADMIN_USERNAME || "admin").trim().toLowerCase();
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || "";
const PUBLIC_DIR = path.join(__dirname, "public");
const SESSION_DAYS = 30;
const MAX_IMAGE_BYTES = 1.5 * 1024 * 1024;

if (!SECRET || SECRET.length < 16) {
  console.warn("⚠  SESSION_SECRET absent ou trop court (16 caractères minimum). Une clé temporaire est utilisée : les sessions seront perdues à chaque redémarrage.");
}
const KEY = SECRET && SECRET.length >= 16 ? SECRET : crypto.randomBytes(32).toString("hex");

/* ------------------------------------------------------------------ */
/* Collections                                                         */
/* ------------------------------------------------------------------ */
const LIBRARY_COLS = ["histoire", "trophees", "membres", "galerie"];
// Gérées par l'administration ET les dirigeants
const STAFF_COLS = ["players", "matches", "trainings", "annonces", "decisions", "evaluations", "boutique", "qcm", "qcmrep", ...LIBRARY_COLS];
// Gérées uniquement par l'administrateur
const ADMIN_ONLY_COLS = ["finances"];
const DATA_COLS = [...STAFF_COLS, ...ADMIN_ONLY_COLS];
const ROLES = ["admin", "dirigeant", "joueur", "fan"];
const isStaff = u => u.role === "admin" || u.role === "dirigeant";

/* ------------------------------------------------------------------ */
/* Stockage : documents JSON (collection, id, data) + images           */
/* ------------------------------------------------------------------ */
function makeStore() {
  if (process.env.DATABASE_URL) {
    const { Pool } = require("pg");
    const ssl = /localhost|127\.0\.0\.1/.test(process.env.DATABASE_URL) || process.env.PGSSLMODE === "disable" ? false : { rejectUnauthorized: false };
    const pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl, max: 5, idleTimeoutMillis: 10000 }); // connexions fermées vite : Neon peut se mettre en veille
    pool.on("error", e => console.error("Base de données :", e.message));
    return {
      kind: "postgres",
      async init() {
        await pool.query(`CREATE TABLE IF NOT EXISTS docs (
          col TEXT NOT NULL, id TEXT NOT NULL, data JSONB NOT NULL,
          updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (col, id))`);
        await pool.query(`CREATE TABLE IF NOT EXISTS media (
          id TEXT PRIMARY KEY, mime TEXT NOT NULL, data BYTEA NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now())`);
      },
      async all(col) { const r = await pool.query("SELECT id, data FROM docs WHERE col = $1", [col]); return r.rows.map(x => ({ ...x.data, id: x.id })); },
      // Toutes les données en UNE requête (au lieu d'une vingtaine) pour charger l'application plus vite
      async snapshot() { const r = await pool.query("SELECT col, id, data FROM docs"); const o = {}; for (const x of r.rows) (o[x.col] = o[x.col] || []).push({ ...x.data, id: x.id }); return o; },
      async get(col, id) { const r = await pool.query("SELECT data FROM docs WHERE col = $1 AND id = $2", [col, id]); return r.rows[0] ? { ...r.rows[0].data, id } : null; },
      async put(col, id, data) {
        await pool.query(`INSERT INTO docs (col, id, data, updated_at) VALUES ($1, $2, $3, now())
          ON CONFLICT (col, id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()`, [col, id, JSON.stringify(data)]);
      },
      async del(col, id) { await pool.query("DELETE FROM docs WHERE col = $1 AND id = $2", [col, id]); },
      async version() { const r = await pool.query("SELECT COALESCE(MAX(updated_at), 'epoch') AS v, COUNT(*) AS n FROM docs"); return r.rows[0].v.toISOString() + ":" + r.rows[0].n; },
      async putMedia(id, mime, buf) { await pool.query("INSERT INTO media (id, mime, data) VALUES ($1, $2, $3)", [id, mime, buf]); },
      async getMedia(id) { const r = await pool.query("SELECT mime, data FROM media WHERE id = $1", [id]); return r.rows[0] || null; },
      async delMedia(id) { await pool.query("DELETE FROM media WHERE id = $1", [id]); },
    };
  }
  // Fichiers locaux (développement)
  const dir = process.env.DATA_DIR || path.join(__dirname, "data");
  const file = path.join(dir, "afm-data.json");
  const mediaDir = path.join(dir, "media");
  let db = {}; let ver = 0; let writing = Promise.resolve();
  const flush = () => { writing = writing.then(async () => { await fsp.mkdir(dir, { recursive: true }); const tmp = file + ".tmp"; await fsp.writeFile(tmp, JSON.stringify(db)); await fsp.rename(tmp, file); }); return writing; };
  return {
    kind: "fichier local",
    async init() { try { db = JSON.parse(await fsp.readFile(file, "utf8")); } catch { db = {}; } await fsp.mkdir(mediaDir, { recursive: true }); },
    async all(col) { return Object.entries(db[col] || {}).map(([id, d]) => ({ ...d, id })); },
    async snapshot() { const o = {}; for (const col of Object.keys(db)) o[col] = Object.entries(db[col] || {}).map(([id, d]) => ({ ...JSON.parse(JSON.stringify(d)), id })); return o; },
    async get(col, id) { const d = (db[col] || {})[id]; return d ? { ...d, id } : null; },
    async put(col, id, data) { (db[col] = db[col] || {})[id] = data; ver++; await flush(); },
    async del(col, id) { if (db[col]) delete db[col][id]; ver++; await flush(); },
    async version() { return String(ver); },
    async putMedia(id, mime, buf) { await fsp.writeFile(path.join(mediaDir, id), buf); await fsp.writeFile(path.join(mediaDir, id + ".type"), mime); },
    async getMedia(id) { try { return { data: await fsp.readFile(path.join(mediaDir, id)), mime: await fsp.readFile(path.join(mediaDir, id + ".type"), "utf8") }; } catch { return null; } },
    async delMedia(id) { await fsp.rm(path.join(mediaDir, id), { force: true }); await fsp.rm(path.join(mediaDir, id + ".type"), { force: true }); },
  };
}
/**
 * Mémoire du serveur : toutes les données (sauf les images) sont gardées en mémoire après le premier chargement.
 * Les lectures ne touchent plus la base Neon ; seules les écritures y vont. La base peut ainsi se mettre en
 * veille (au bout de 5 min sans requête) et le quota gratuit de Neon n'est plus consommé 24 h/24.
 */
function withMemory(base) {
  let mem = null, loading = null, ver = 0; const t0 = Date.now().toString(36);
  const clone = d => JSON.parse(JSON.stringify(d));
  async function load() {
    if (mem) return mem;
    if (!loading) loading = base.snapshot().then(snap => { const m = new Map(); for (const [col, docs] of Object.entries(snap)) { const c = new Map(); for (const d of docs) { const { id, ...rest } = d; c.set(id, rest); } m.set(col, c); } mem = m; return m; }).catch(e => { loading = null; throw e; });
    return loading;
  }
  const colOf = (m, col) => { let c = m.get(col); if (!c) { c = new Map(); m.set(col, c); } return c; };
  const mediaCache = new Map(); let mediaBytes = 0; const MEDIA_MAX = 40 * 1024 * 1024;
  return {
    kind: base.kind,
    async init() { await base.init(); await load(); },
    async all(col) { const m = await load(); return [...colOf(m, col)].map(([id, d]) => ({ ...clone(d), id })); },
    async snapshot() { const m = await load(); const o = {}; for (const [col, c] of m) o[col] = [...c].map(([id, d]) => ({ ...clone(d), id })); return o; },
    async get(col, id) { const m = await load(); const d = colOf(m, col).get(id); return d ? { ...clone(d), id } : null; },
    async put(col, id, data) { const { id: _x, ...rest } = data || {}; const d = clone(rest); await base.put(col, id, d); colOf(await load(), col).set(id, d); ver++; },
    async del(col, id) { await base.del(col, id); colOf(await load(), col).delete(id); ver++; },
    async version() { return t0 + ":" + ver; },
    async putMedia(id, mime, buf) { await base.putMedia(id, mime, buf); },
    async getMedia(id) {
      const hit = mediaCache.get(id); if (hit) { mediaCache.delete(id); mediaCache.set(id, hit); return hit; }
      const r = await base.getMedia(id); if (!r) return null;
      const size = (r.data && r.data.length) || 0;
      if (size < 2 * 1024 * 1024) { mediaCache.set(id, r); mediaBytes += size; while (mediaBytes > MEDIA_MAX && mediaCache.size) { const [k, v] = mediaCache.entries().next().value; mediaCache.delete(k); mediaBytes -= (v.data && v.data.length) || 0; } }
      return r;
    },
    async delMedia(id) { const r = mediaCache.get(id); if (r) { mediaBytes -= (r.data && r.data.length) || 0; mediaCache.delete(id); } await base.delMedia(id); },
  };
}
const store = withMemory(makeStore());

/* ------------------------------------------------------------------ */
/* Mots de passe, sessions, téléphones                                 */
/* ------------------------------------------------------------------ */
function hashPassword(pw) {
  const salt = crypto.randomBytes(16);
  return "scrypt$" + salt.toString("hex") + "$" + crypto.scryptSync(pw, salt, 64).toString("hex");
}
function checkPassword(pw, stored) {
  if (!stored || !stored.startsWith("scrypt$")) return false;
  const [, saltHex, hashHex] = stored.split("$");
  const hash = crypto.scryptSync(pw, Buffer.from(saltHex, "hex"), 64);
  const ref = Buffer.from(hashHex, "hex");
  return ref.length === hash.length && crypto.timingSafeEqual(ref, hash);
}
const sign = s => crypto.createHmac("sha256", KEY).update(s).digest("base64url");
function makeToken(user) {
  const body = `${user.id}.${Date.now() + SESSION_DAYS * 864e5}.${user.tokenVersion || 0}`;
  return body + "." + sign(body);
}
function readToken(tok) {
  if (!tok) return null;
  const parts = tok.split(".");
  if (parts.length !== 4) return null;
  const body = parts.slice(0, 3).join(".");
  const expected = sign(body);
  if (expected.length !== parts[3].length || !crypto.timingSafeEqual(Buffer.from(expected), Buffer.from(parts[3]))) return null;
  if (Number(parts[1]) < Date.now()) return null;
  return { uid: parts[0], tv: Number(parts[2]) };
}
const parseCookies = h => Object.fromEntries((h || "").split(";").map(c => c.trim().split("=")).filter(p => p[0]).map(([k, ...v]) => [k, decodeURIComponent(v.join("="))]));
function sessionCookie(req, value, maxAge) {
  const secure = req.headers["x-forwarded-proto"] === "https" || req.socket.encrypted;
  return `afm_session=${value}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAge}${secure ? "; Secure" : ""}`;
}
async function currentUser(req) {
  const t = readToken(parseCookies(req.headers.cookie).afm_session);
  if (!t) return null;
  const u = await store.get("users", t.uid);
  if (!u || u.disabled || (u.tokenVersion || 0) !== t.tv) return null;
  return u;
}
/** Exécute les mises à jour d'un même document l'une après l'autre (évite de perdre un message). */
const locks = new Map();
function withLock(key, fn) {
  const prev = locks.get(key) || Promise.resolve();
  const next = prev.then(fn);
  // « done » ne rejette jamais : une erreur dans fn() ne doit ni bloquer la file ni arrêter le serveur
  const done = next.then(() => {}, () => {}).finally(() => { if (locks.get(key) === done) locks.delete(key); });
  locks.set(key, done);
  return next;
}
const MAX_MESSAGES = 500;
const fil = async uid => (await store.get("fils", uid)) || { messages: [], readStaff: "", readJoueur: "" };

/* IA (Claude) pour les textes d'affiches — facultatif : nécessite ANTHROPIC_API_KEY */
const CLAUDE_KEY = (process.env.ANTHROPIC_API_KEY || "").trim();
const GEMINI_KEY = (process.env.GEMINI_API_KEY || "").trim();
const GEMINI_MODEL = process.env.GEMINI_MODEL || "gemini-flash-latest";
const AI_KEY = CLAUDE_KEY || GEMINI_KEY;
const AI_MODEL = process.env.ANTHROPIC_MODEL || "claude-haiku-5-5";
let geminiModels = null;
async function geminiCandidates() {
  const fixed = [process.env.GEMINI_MODEL, "gemini-flash-lite-latest", "gemini-flash-latest"].filter(Boolean);
  if (geminiModels) return [...new Set([...fixed.filter(m => geminiModels.includes(m)), ...geminiModels])];
  try {
    const r = await fetch((process.env.GEMINI_BASE_URL || "https://generativelanguage.googleapis.com") + "/v1beta/models?pageSize=200", { headers: { "x-goog-api-key": GEMINI_KEY }, signal: AbortSignal.timeout(15000) });
    const d = await r.json().catch(() => ({}));
    if (r.ok && Array.isArray(d.models)) {
      const ok = d.models.filter(m => (m.supportedGenerationMethods || []).includes("generateContent")).map(m => String(m.name).replace(/^models\//, ""))
        .filter(n => /gemini/.test(n) && /flash/.test(n) && !/(image|tts|audio|live|embedding|vision|exp|preview|thinking|robotics|computer|nano|pro)/.test(n));
      // Flash-Lite d'abord : c'est le modèle qui a le plus gros quota gratuit (environ 500 demandes par jour)
      const score = n => (/lite/.test(n) ? 0 : 3) + (/latest/.test(n) ? 0 : 1);
      geminiModels = ok.sort((a, b) => score(a) - score(b) || b.localeCompare(a, "en", { numeric: true }));
      console.log("IA Gemini : modèles disponibles →", geminiModels.slice(0, 6).join(", "));
    } else console.error("IA Gemini : liste des modèles impossible :", r.status, d && d.error && d.error.message);
  } catch (e) { console.error("IA Gemini : liste des modèles impossible :", e.message); }
  return geminiModels && geminiModels.length ? [...new Set([...fixed.filter(m => geminiModels.includes(m)), ...geminiModels])] : fixed;
}
async function askGemini(prompt, maxTokens, timeoutMs) {
  const base = (process.env.GEMINI_BASE_URL || "https://generativelanguage.googleapis.com") + "/v1beta/models/";
  const models = (await geminiCandidates()).slice(0, 5); const t0 = Date.now(); let last = null;
  for (const model of models) {
    const left = timeoutMs - (Date.now() - t0); if (left < 8000) break;
    let r, d;
    try {
      r = await fetch(base + encodeURIComponent(model) + ":generateContent", {
        method: "POST", headers: { "content-type": "application/json", "x-goog-api-key": GEMINI_KEY },
        body: JSON.stringify({ contents: [{ role: "user", parts: [{ text: prompt }] }], generationConfig: { maxOutputTokens: Math.min(maxTokens * 3, 60000), temperature: 0.8 } }),
        signal: AbortSignal.timeout(left),
      });
      d = await r.json().catch(() => ({}));
    } catch (e) { console.error("IA Gemini (" + model + ") :", e.message); last = { status: 0, msg: e.name === "TimeoutError" ? "délai dépassé" : e.message }; continue; }
    if (r.ok) {
      const txt = ((d.candidates && d.candidates[0] && d.candidates[0].content && d.candidates[0].content.parts) || []).filter(p => p.text && !p.thought).map(p => p.text).join("\n");
      if (txt.trim()) { if (process.env.GEMINI_MODEL !== model) console.log("IA Gemini : réponse du modèle", model); return txt; }
      last = { status: 200, msg: "réponse vide (" + ((d.candidates && d.candidates[0] && d.candidates[0].finishReason) || (d.promptFeedback && d.promptFeedback.blockReason) || "?") + ")" };
      console.error("IA Gemini (" + model + ") :", last.msg); continue;
    }
    last = { status: r.status, msg: (d && d.error && d.error.message) || "" };
    console.error("IA Gemini (" + model + ") :", r.status, last.msg);
    if (r.status === 400 && /api key|API_KEY/i.test(last.msg)) break;
    if (r.status === 401 || r.status === 403) break;
    if (r.status === 404 && geminiModels) geminiModels = geminiModels.filter(m => m !== model);
  }
  const st = last ? last.status : 0;
  const msg = st === 400 && /api key/i.test(last.msg) || st === 401 || st === 403 ? "Clé Gemini refusée : vérifiez GEMINI_API_KEY sur Render (sans espace avant ou après)."
    : st === 429 ? "Quota gratuit de Google atteint (limite par minute ou par jour). Réessayez dans 1 à 2 minutes ; si ça continue, le quota du jour se recharge vers 8 h (heure de Bamako)."
    : st === 503 || st === 500 ? "Les serveurs de Google sont surchargés, réessayez dans une minute."
    : st === 0 ? "L'IA a mis trop de temps à répondre, réessayez (ou demandez une séance plus courte)."
    : "Le service d'IA ne répond pas (code " + st + "), réessayez.";
  throw Object.assign(new Error(msg), { status: 502 });
}
async function askClaude(prompt, maxTokens = 1200, timeoutMs = 45000) {
  if (!CLAUDE_KEY) return askGemini(prompt, maxTokens, timeoutMs);
  const r = await fetch((process.env.ANTHROPIC_BASE_URL || "https://api.anthropic.com") + "/v1/messages", {
    method: "POST",
    headers: { "content-type": "application/json", "x-api-key": CLAUDE_KEY, "anthropic-version": "2023-06-01" },
    body: JSON.stringify({ model: AI_MODEL, max_tokens: maxTokens, messages: [{ role: "user", content: prompt }] }),
    signal: AbortSignal.timeout(timeoutMs),
  });
  const d = await r.json().catch(() => ({}));
  if (!r.ok) { console.error("IA :", r.status, d && d.error && d.error.message); throw Object.assign(new Error(r.status === 401 ? "Clé IA invalide : vérifiez ANTHROPIC_API_KEY sur Render." : r.status === 429 ? "L'IA est momentanément saturée, réessayez dans une minute." : "Le service d'IA ne répond pas, réessayez."), { status: 502 }); }
  return (d.content || []).filter(b => b.type === "text").map(b => b.text).join("\n");
}

const publicUser = u => ({ id: u.id, username: u.username, nom: u.nom || "", role: u.role, playerId: u.playerId || "", telephone: u.telephone || "", photo: u.photo || "" });

/** Normalise un numéro : chiffres seulement, indicatif 223 (Mali) ajouté aux numéros à 8 chiffres. */
function normalizePhone(input) {
  let s = String(input || "").replace(/[\s.\-()/]/g, "");
  if (s.startsWith("+")) s = s.slice(1); else if (s.startsWith("00")) s = s.slice(2);
  if (!/^\d+$/.test(s)) return null;
  if (s.length === 8) s = "223" + s;
  return s.length >= 9 && s.length <= 15 ? s : null;
}

// Limitation des tentatives (par adresse IP)
const buckets = new Map();
function limited(key, max, windowMs) {
  const now = Date.now(); const a = (buckets.get(key) || []).filter(t => now - t < windowMs);
  buckets.set(key, a); return a.length >= max;
}
const hit = key => buckets.set(key, [...(buckets.get(key) || []), Date.now()]);
const clientIp = req => (req.headers["x-forwarded-for"] || "").split(",")[0].trim() || req.socket.remoteAddress;

/* ------------------------------------------------------------------ */
/* Utilitaires HTTP                                                    */
/* ------------------------------------------------------------------ */
// Compression gzip : les réponses sont 3 à 4 fois plus légères sur le réseau mobile
const acceptsGzip = res => /\bgzip\b/.test(String((res.req && res.req.headers["accept-encoding"]) || ""));
function send(res, status, obj, headers = {}) {
  const body = Buffer.from(JSON.stringify(obj));
  if (body.length > 1024 && acceptsGzip(res)) {
    res.writeHead(status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store", "Content-Encoding": "gzip", "Vary": "Accept-Encoding", ...headers });
    return res.end(zlib.gzipSync(body, { level: 6 }));
  }
  res.writeHead(status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store", ...headers });
  res.end(body);
}
const GZ_CACHE = new Map(); // fichier -> { mtime, buf }
const fail = (res, status, message) => send(res, status, { error: message });
function readBody(req, limit = 1e6) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on("data", c => { size += c.length; if (size > limit) { reject(Object.assign(new Error("Requête trop volumineuse"), { status: 413 })); req.destroy(); } else chunks.push(c); });
    req.on("end", () => { try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks).toString("utf8")) : {}); } catch { reject(Object.assign(new Error("JSON invalide"), { status: 400 })); } });
    req.on("error", reject);
  });
}
const isObj = v => v && typeof v === "object" && !Array.isArray(v);
const validId = id => typeof id === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(id);
const newId = () => Date.now().toString(36) + crypto.randomBytes(4).toString("hex");
const clean = s => String(s ?? "").trim().slice(0, 2000);
const QCM_THEMES = ["Règles du jeu", "Tactique", "Technique", "Physique et santé", "Mental et comportement", "Postes", "Autre"];
function cleanQcm(d) {
  const qs = (Array.isArray(d.questions) ? d.questions : []).slice(0, 40).map(x => {
    const choix = (Array.isArray(x && x.choix) ? x.choix : []).map(c => clean(c).slice(0, 200)).filter(Boolean).slice(0, 5);
    const bonne = Math.floor(+(x && x.bonne)); 
    return { q: clean(x && x.q).slice(0, 400), choix, bonne: bonne >= 0 && bonne < choix.length ? bonne : 0, expl: clean(x && x.expl).slice(0, 500) };
  }).filter(x => x.q && x.choix.length >= 2);
  return { titre: clean(d.titre).slice(0, 120), theme: QCM_THEMES.includes(d.theme) ? d.theme : "Autre", questions: qs, publie: !!d.publie, limite: /^\d{4}-\d{2}-\d{2}$/.test(String(d.limite || "")) ? d.limite : "", date: clean(d.date).slice(0, 40) };
}

const MIME = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".png": "image/png", ".jpg": "image/jpeg", ".svg": "image/svg+xml", ".ico": "image/x-icon", ".webmanifest": "application/manifest+json", ".json": "application/json" };
async function serveStatic(req, res, pathname) {
  let rel = decodeURIComponent(pathname);
  if (rel === "/") rel = "/index.html";
  const file = path.normalize(path.join(PUBLIC_DIR, rel));
  if (!file.startsWith(PUBLIC_DIR + path.sep)) return fail(res, 403, "Interdit");
  try {
    const st = await fsp.stat(file);
    if (!st.isFile()) throw new Error();
    const ext = path.extname(file).toLowerCase();
    const noCache = ext === ".html" || ext === ".webmanifest" || path.basename(file) === "sw.js";
    const head = { "Content-Type": MIME[ext] || "application/octet-stream", "Cache-Control": noCache ? "no-cache" : "public, max-age=86400", "X-Content-Type-Options": "nosniff" };
    if ([".html", ".js", ".css", ".json", ".svg", ".webmanifest", ".txt"].includes(ext) && acceptsGzip(res)) {
      let c = GZ_CACHE.get(file);
      if (!c || c.mtime !== st.mtimeMs) { c = { mtime: st.mtimeMs, buf: zlib.gzipSync(await fsp.readFile(file), { level: 9 }) }; GZ_CACHE.set(file, c); }
      res.writeHead(200, { ...head, "Content-Encoding": "gzip", "Vary": "Accept-Encoding", "Content-Length": c.buf.length });
      return res.end(c.buf);
    }
    res.writeHead(200, head);
    fs.createReadStream(file).pipe(res);
  } catch {
    if (!path.extname(rel)) return serveStatic(req, res, "/index.html");
    fail(res, 404, "Introuvable");
  }
}

/* ------------------------------------------------------------------ */
/* Données renvoyées selon le rôle                                     */
/* ------------------------------------------------------------------ */
const stripPrivatePlayer = p => (({ telephone, notes, naissance, cotisation, ...rest }) => rest)(p);
async function stateFor(user) {
  const SNAP = await store.snapshot();
  const A = c => (SNAP[c] || []).map(d => ({ ...d }));
  const G = (c, id) => { const d = (SNAP[c] || []).find(x => x.id === id); return d ? { ...d } : null; };

  const out = {};
  try { out.jeu = jeuFor(user, A); } catch (e) { console.error("jeu des supporters :", e); out.jeu = { pronos: {}, votes: {}, top: [], moi: null, motm: {} }; }
  const settings = G("settings", "club");
  out.settings = settings ? (({ id, ...s }) => s)(settings) : null;
  for (const c of LIBRARY_COLS) out[c] = A(c);
  out.presentation = await getPresentation();
  out.matches = A("matches");
  out.players = A("players");
  const annonces = A("annonces");
  const articles = A("boutique");
  out.boutique = isStaff(user) ? articles : articles.filter(a => a.actif !== false);
  out.boutiqueInfos = (G("settings", "boutique")) || {};
  delete out.boutiqueInfos.id;
  const commandes = A("commandes");
  out.commandes = isStaff(user) ? commandes : commandes.filter(c => c.userId === user.id);

  out.adhesionInfos = (G("settings", "adhesion")) || {}; delete out.adhesionInfos.id;
  if (user.role === "fan") out.maCarte = carteOut(await ensureCarte(user));
  if (isStaff(user)) { const fans = (A("users")).filter(u => u.role === "fan"); out.cartes = []; for (const u of fans) out.cartes.push(carteOut(u.carteNo ? u : await ensureCarte(u))); }

  if (user.role === "fan") {
    out.matches = out.matches.map(({ convoques, reponses, ...m }) => (m.compo && m.compo.public === false ? { ...m, compo: null } : m));
    out.suggestions = (A("suggestions")).filter(s => s.userId === user.id).map(s => ({ id: s.id, categorie: s.categorie, texte: s.texte, date: s.date }));
    out.fils = [];
    out.annonces = annonces.filter(a => a.public === true);
    const PROFIL = ["nationalite", "taille", "poids", "piedFort", "postesSec", "bio", "bioEn", "pointsForts", "parcours", "videos", "videosR2"];
    out.players = out.players.filter(p => p.statut !== "Inactif").map(p => { const r = (({ telephone, notes, naissance, cotisation, statut, blessure, retourPrevu, ...rest }) => rest)(p); if (p.profilPublic) r.age = ageOf(p.naissance); else PROFIL.forEach(k => delete r[k]); return r; });
    const pubEval = new Set(out.players.filter(p => p.profilPublic && p.evalPublique).map(p => p.id)), lastEv = {};
    (A("evaluations")).filter(e => pubEval.has(e.playerId)).forEach(e => { if (!lastEv[e.playerId] || String(e.date) > String(lastEv[e.playerId].date)) lastEv[e.playerId] = { id: e.id, playerId: e.playerId, date: e.date, notes: e.notes }; });
    out.trainings = []; out.decisions = []; out.comptes = []; out.evaluations = Object.values(lastEv);
    out.qcm = []; out.qcmrep = [];
    return out;
  }
  out.annonces = annonces;
  out.trainings = A("trainings");
  out.decisions = A("decisions");
  const users = A("users");

  if (isStaff(user)) {
    const comptes = A("comptes");
    out.comptes = users.filter(u => u.role === "joueur").map(u => ({ id: u.id, playerId: u.playerId || "", demandes: (comptes.find(c => c.id === u.id) || {}).demandes || [] }));
    comptes.filter(c => !users.some(u => u.id === c.id)).forEach(c => out.comptes.push({ id: c.id, playerId: c.playerId || "", demandes: c.demandes || [] }));
    if (user.role === "admin") {
      out.finances = A("finances");
      out.users = users.map(publicUser);
    } else {
      // Les dirigeants voient qui a un accès joueur, sans gérer les comptes
      out.users = users.filter(u => u.role === "joueur").map(u => ({ id: u.id, username: u.username, role: u.role, playerId: u.playerId || "" }));
    }
    out.fansCount = users.filter(u => u.role === "fan").length;
    out.fils = A("fils");
    out.suggestions = (A("suggestions")).map(s => user.role === "admin" ? s : (({ telephone, ...rest }) => rest)(s));
    out.iaDisponible = !!AI_KEY;
    out.videosDisponible = R2.ok;
    out.evaluations = A("evaluations");
    out.qcm = A("qcm"); out.qcmrep = A("qcmrep");
    out.stockage = store.kind;
    return out;
  }
  // joueur
  out.suggestions = [];
  { // QCM : les bonnes réponses ne partent qu'une fois le QCM rendu
    const reps = user.playerId ? A("qcmrep").filter(r => r.playerId === user.playerId) : [];
    const fait = new Set(reps.map(r => r.qcmId));
    out.qcmrep = reps;
    out.qcm = A("qcm").filter(q => q.publie).map(q => fait.has(q.id) ? q : { ...q, questions: (q.questions || []).map(({ bonne, expl, ...r }) => r) });
  }
  out.evaluations = (A("evaluations")).filter(e => e.playerId === user.playerId);
  out.matches = out.matches.map(m => { const r = m.reponses && m.reponses[user.playerId]; const o = { ...m, reponses: r ? { [user.playerId]: r } : {} }; if (m.compo && m.compo.public === false) o.compo = null; return o; });
  out.players = out.players.map(p => p.id === user.playerId ? p : (({ blessure, retourPrevu, notes, ...rest }) => rest)(p));
  out.trainings = out.trainings.map(({ pointage, ...t }) => ({ ...t, pointe: !!((pointage && Object.keys(pointage).length) || (t.presents || []).length), pointage: pointage && pointage[user.playerId] ? { [user.playerId]: pointage[user.playerId] } : {}, presents: (t.presents || []).filter(id => id === user.playerId), seance: t.seance && t.seance.visibleJoueurs !== false ? t.seance : null }));
  const monFil = G("fils", user.id);
  out.fils = monFil ? [monFil] : [];
  const mine = G("comptes", user.id);
  const demandes = (mine && mine.demandes) || [];
  out.comptes = [{ id: user.id, playerId: user.playerId || "", demandes }];
  const ids = new Set(demandes.map(d => d.id));
  out.decisions = out.decisions.filter(d => ids.has(d.id));
  out.players = out.players.map(p => p.id === user.playerId ? p : stripPrivatePlayer(p));
  return out;
}

/* ------------------------------------------------------------------ */
/* Présentation du club (publique)                                     */
/* ------------------------------------------------------------------ */
const PRES_TEXT = { slogan: 120, accroche: 600, presentation: 6000, motPresident: 4000, presidentNom: 80, presidentTitre: 80, mission: 3000, valeurs: 1500, fondation: 10, couleurs: 120, siege: 300, stade: 200, telephone: 40, email: 120, whatsapp: 40 };
const PRES_URLS = ["facebook", "instagram", "tiktok", "youtube", "x", "site"];
const PRES_PHOTOS = ["couverture", "presidentPhoto"];
function cleanPresentation(b) {
  const p = {};
  for (const [k, max] of Object.entries(PRES_TEXT)) p[k] = String(b[k] ?? "").trim().slice(0, max);
  for (const k of PRES_URLS) { const u = String(b[k] ?? "").trim().slice(0, 300); p[k] = /^https?:\/\/[^\s<>"']+$/i.test(u) ? u : ""; }
  for (const k of PRES_PHOTOS) p[k] = validId(b[k]) ? b[k] : "";
  p.chiffres = (Array.isArray(b.chiffres) ? b.chiffres : []).slice(0, 6).map(c => ({ valeur: String((c && c.valeur) ?? "").trim().slice(0, 20), libelle: String((c && c.libelle) ?? "").trim().slice(0, 60) })).filter(c => c.valeur && c.libelle);
  p.updatedAt = new Date().toISOString();
  return p;
}
async function getPresentation() { const p = await store.get("presentation", "club"); if (!p) return {}; const { id, ...rest } = p; return rest; }

/* ------------------------------------------------------------------ */
/* Application Android (Play Store) : liaison site ↔ application        */
/* ------------------------------------------------------------------ */
// ANDROID_PACKAGE : identifiant du paquet (ex. com.onrender.afm_club.twa)
// ANDROID_SHA256  : empreinte(s) SHA-256 de la clé de signature, séparées par des virgules
function assetLinksCheck() {
  if (!process.env.ANDROID_PACKAGE && !process.env.ANDROID_SHA256) return;
  const n = assetLinks().length;
  console.log(n ? "Play Store : liaison Android OK (" + assetLinks()[0].target.package_name + ")" : "Play Store : liaison Android INCOMPLÈTE — vérifiez ANDROID_PACKAGE et ANDROID_SHA256 (64 caractères hexadécimaux) sur Render");
}
function assetLinks() {
  // Tolérant aux erreurs de copier-coller : guillemets, crochets, espaces, « SHA256: » devant, minuscules, sans les « : »
  const pkg = (process.env.ANDROID_PACKAGE || "").replace(/["'\s\[\]]/g, "");
  const fps = (process.env.ANDROID_SHA256 || "").split(/[,;\n]+/).map(s => {
    const hex = s.toUpperCase().replace(/^\s*["'\[]*\s*(SHA-?256[^:]*:)?/, "").replace(/[^0-9A-F]/g, "");
    return hex.length === 64 ? hex.match(/../g).join(":") : "";
  }).filter(Boolean);
  if (!pkg || !fps.length) return [];
  return [{ relation: ["delegate_permission/common.handle_all_urls"], target: { namespace: "android_app", package_name: pkg, sha256_cert_fingerprints: fps } }];
}

/* ------------------------------------------------------------------ */
/* Politique de confidentialité et suppression de compte (publiques)   */
/* ------------------------------------------------------------------ */
const escHtml = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
async function privacyPage(req, res) {
  const p = await getPresentation();
  const s = (await store.get("settings", "club")) || {};
  const nom = escHtml(s.nom || "AFM");
  const contacts = [p.email && `par e-mail : <b>${escHtml(p.email)}</b>`, p.telephone && `par téléphone : <b>${escHtml(p.telephone)}</b>`, p.whatsapp && `sur WhatsApp : <b>${escHtml(p.whatsapp)}</b>`, p.siege && `ou au siège du club : ${escHtml(p.siege)}`].filter(Boolean);
  const contact = contacts.length ? contacts.join(", ") : "auprès de la direction du club";
  const html = `<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Confidentialité — ${nom}</title><link rel="icon" href="/icon-192.png">
<style>body{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;max-width:760px;margin:0 auto;padding:24px 18px 60px;color:#151632;line-height:1.6}h1{color:#1e1882;line-height:1.2}h2{color:#1e1882;margin-top:28px;border-bottom:2px solid #c9a40e;padding-bottom:4px}header{display:flex;align-items:center;gap:12px}header img{width:64px}a{color:#1e1882}.box{background:#f4f5f9;border-radius:10px;padding:14px 16px}</style></head><body>
<header><img src="/logo.png" alt=""><div><b>${nom} — Afrique Football Management</b><br><small>Application de gestion du club</small></div></header>
<h1>Politique de confidentialité</h1>
<p>Cette politique explique quelles données l'application ${nom} collecte, pourquoi, et comment vous pouvez les faire supprimer. Elle s'applique au site et à l'application Android.</p>
<h2>Données collectées</h2>
<ul>
<li><b>Supporters (espace fans)</b> : nom, numéro de téléphone et mot de passe, fournis lors de l'inscription.</li>
<li><b>Joueurs</b> : nom, prénom, numéro de maillot, poste, date de naissance, téléphone, photo, statistiques sportives, présences aux entraînements et déclarations d'absence avec leur motif.</li>
<li><b>Dirigeants et administrateurs</b> : identifiant, nom, téléphone éventuel.</li>
<li><b>Photos</b> publiées par la direction du club (joueurs, membres, galerie, trophées).</li>
<li><b>Fiches « talents » publiques</b> : uniquement pour les joueurs dont le club active le profil public (avec l'accord du joueur, ou de ses parents s'il est mineur) : prénom, nom, poste, âge, mensurations, statistiques, vidéos et présentation. L'adresse, le téléphone et la date de naissance complète ne sont jamais publiés. Les vidéos sont hébergées chez Cloudflare (R2).</li>
</ul>
<p>Les mots de passe sont chiffrés de manière irréversible (scrypt) : personne, pas même le club, ne peut les lire. L'application n'utilise ni publicité, ni outil de mesure d'audience, ni géolocalisation, et n'accède ni à vos contacts ni à votre appareil photo (les photos sont choisies volontairement par la direction).</p>
<h2>Utilisation des données</h2>
<p>Les données servent uniquement au fonctionnement du club : connexion à votre compte, organisation des matchs et des entraînements, communication des annonces, présentation de l'effectif et de l'histoire du club. Elles ne sont <b>jamais vendues</b> ni cédées à des tiers à des fins commerciales.</p>
<h2>Qui voit quoi</h2>
<ul>
<li>Le numéro de téléphone d'un supporter n'est visible que par l'administrateur du club.</li>
<li>Les supporters voient l'effectif (nom, poste, numéro, photo) mais jamais les coordonnées, dates de naissance ou cotisations des joueurs.</li>
<li>Un joueur ne voit que ses propres demandes d'absence.</li>
<li>Les finances ne sont visibles que par l'administrateur.</li>
</ul>
<h2>Hébergement et sécurité</h2>
<p>Les données sont transmises de façon chiffrée (HTTPS) et hébergées par des prestataires techniques (Render pour l'application, Neon pour la base de données), qui les stockent pour le compte du club. Les données sont conservées tant que le compte existe.</p>
<h2 id="suppression">Supprimer votre compte et vos données</h2>
<div class="box">
<p><b>Supporters :</b> dans l'application, touchez votre nom en haut de l'écran, puis <b>« Supprimer mon compte fan »</b>. Votre compte, votre nom et votre numéro sont effacés immédiatement.</p>
<p><b>Joueurs, dirigeants, ou si vous n'avez plus accès à l'application :</b> demandez la suppression ${contact}, en indiquant votre nom et votre numéro de téléphone ou identifiant. La demande est traitée sous 30 jours ; le compte et les données personnelles associées sont supprimés. Les résultats sportifs anonymes du club peuvent être conservés.</p>
</div>
<h2>Vos droits</h2>
<p>Vous pouvez à tout moment demander l'accès, la correction ou la suppression de vos données ${contact}.</p>
<h2>Mineurs</h2>
<p>Les comptes des joueurs mineurs sont créés par la direction du club, avec l'accord de leurs parents ou tuteurs.</p>
<p style="margin-top:32px"><small>Dernière mise à jour : ${new Date().toLocaleDateString("fr-FR", { year: "numeric", month: "long", day: "numeric" })}</small></p>
<p><a href="/">← Retour à l'application</a></p>
</body></html>`;
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache" });
  res.end(html);
}

/* ------------------------------------------------------------------ */
/* Images (photos des joueurs, membres, trophées, galerie)             */
/* ------------------------------------------------------------------ */
function decodeImage(dataUrl) {
  const m = /^data:(image\/(?:jpeg|png|webp));base64,([A-Za-z0-9+/=]+)$/.exec(String(dataUrl || ""));
  if (!m) return null;
  const buf = Buffer.from(m[2], "base64");
  if (!buf.length || buf.length > MAX_IMAGE_BYTES) return null;
  // Vérifie la signature réelle du fichier
  const sig = buf.subarray(0, 12);
  const ok = (m[1] === "image/jpeg" && sig[0] === 0xff && sig[1] === 0xd8) ||
    (m[1] === "image/png" && sig[0] === 0x89 && sig[1] === 0x50) ||
    (m[1] === "image/webp" && sig.toString("ascii", 0, 4) === "RIFF" && sig.toString("ascii", 8, 12) === "WEBP");
  return ok ? { mime: m[1], buf } : null;
}
async function serveMedia(req, res, id) {
  if (!validId(id)) return fail(res, 404, "Introuvable");
  const user = await currentUser(req);
  let isPublic = false;
  if (!user) {
    // Seules les photos de la présentation publique sont visibles sans compte
    const p = await getPresentation();
    if (!PRES_PHOTOS.some(k => p[k] === id) && !(await store.all("players")).some(j => j.profilPublic && j.photo === id)) return fail(res, 401, "Connexion requise");
    isPublic = true;
  }
  const m = await store.getMedia(id);
  if (!m) return fail(res, 404, "Introuvable");
  res.writeHead(200, { "Content-Type": m.mime, "Cache-Control": (isPublic ? "public" : "private") + ", max-age=31536000, immutable", "X-Content-Type-Options": "nosniff" });
  res.end(m.data);
}

/* ------------------------------------------------------------------ */
/* Vidéos : stockage Cloudflare R2 (compatible S3, liens présignés)     */
/* ------------------------------------------------------------------ */
const R2 = {
  account: (process.env.R2_ACCOUNT_ID || "").trim(), bucket: (process.env.R2_BUCKET || "").trim(),
  keyId: (process.env.R2_ACCESS_KEY_ID || "").trim(), secret: (process.env.R2_SECRET_ACCESS_KEY || "").trim(),
  pub: (process.env.R2_PUBLIC_URL || "").trim().replace(/\/+$/, ""),
};
R2.ok = !!(R2.account && R2.bucket && R2.keyId && R2.secret && /^https:\/\//.test(R2.pub));
const VIDEO_MAX = 300 * 1024 * 1024;
const SHOP_PHOTOS = ["photo", "photo2", "photo3", "photo4"];
// Cartes de supporter : numéro, signature du QR code, statut de membre
const NIVEAUX = { fan: "Fan", superfan: "Super Fan", vip: "VIP", vvip: "VVIP" };
const carteSig = id => sign("carte:" + id).replace(/[^A-Za-z0-9]/g, "").slice(0, 12);
const carteOut = u => ({ userId: u.id, nom: u.nom || u.username, username: u.username, telephone: u.telephone || "", photo: u.photo || "", no: u.carteNo || "", depuis: u.createdAt || "", membre: u.membre || null, demande: u.demande || null, code: u.id + "." + carteSig(u.id) });
async function ensureCarte(user) {
  if (user.carteNo) return user;
  return withLock("cartes", async () => {
    const fresh = await store.get("users", user.id); if (!fresh) return user;
    if (fresh.carteNo) return { ...fresh, id: user.id };
    const max = (await store.all("users")).reduce((m, u) => Math.max(m, +(String(u.carteNo || "").replace(/\D/g, "")) || 0), 0);
    const { id, ...body } = fresh; body.carteNo = "AFM-S-" + String(max + 1).padStart(4, "0");
    await store.put("users", user.id, body); return { ...body, id: user.id };
  });
}
const LIVE_RE = /^https:\/\/((www\.|m\.|web\.)?facebook\.com\/|fb\.watch\/|(www\.|m\.)?youtube\.com\/|youtu\.be\/)[^\s<>"']+$/i;
const YT_RE = /^https:\/\/(www\.|m\.)?(youtube\.com\/(watch\?|shorts\/|live\/)|youtu\.be\/)[^\s<>"']+$/i;
async function rendreStock(c) {
  if (c.stockRendu) return;
  for (const l of c.lignes || []) {
    const a = await store.get("boutique", l.articleId);
    if (a && a.stock !== "" && a.stock != null && !isNaN(+a.stock)) { const { id, ...body } = a; body.stock = +a.stock + (+l.qte || 0); await store.put("boutique", l.articleId, body); }
  }
}
function r2Presign(method, key, expires = 3600) {
  const host = `${R2.account}.r2.cloudflarestorage.com`, now = new Date();
  const amzDate = now.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}/, ""), day = amzDate.slice(0, 8);
  const scope = `${day}/auto/s3/aws4_request`, enc = x => encodeURIComponent(x).replace(/[!'()*]/g, c => "%" + c.charCodeAt(0).toString(16).toUpperCase());
  const path = "/" + enc(R2.bucket) + "/" + key.split("/").map(enc).join("/");
  const q = { "X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Credential": `${R2.keyId}/${scope}`, "X-Amz-Date": amzDate, "X-Amz-Expires": String(expires), "X-Amz-SignedHeaders": "host" };
  const qs = Object.keys(q).sort().map(k => enc(k) + "=" + enc(q[k])).join("&");
  const creq = [method, path, qs, `host:${host}\n`, "host", "UNSIGNED-PAYLOAD"].join("\n");
  const sts = ["AWS4-HMAC-SHA256", amzDate, scope, crypto.createHash("sha256").update(creq).digest("hex")].join("\n");
  const h = (k, d) => crypto.createHmac("sha256", k).update(d).digest();
  const sig = crypto.createHmac("sha256", h(h(h(h("AWS4" + R2.secret, day), "auto"), "s3"), "aws4_request")).update(sts).digest("hex");
  return `https://${host}${path}?${qs}&X-Amz-Signature=${sig}`;
}
async function r2Delete(key) { if (!R2.ok || !/^(joueurs|galerie|live)\//.test(key)) return; const r = await fetch(r2Presign("DELETE", key, 300), { method: "DELETE", signal: AbortSignal.timeout(15000) }); if (!r.ok && r.status !== 404) throw new Error("R2 " + r.status); }

/* Direct vidéo filmé dans l'application : le téléphone envoie des morceaux de 5 s sur R2,
   le serveur ne garde que le numéro du dernier morceau (aucune vidéo ne passe par Render). */
/* Jeu des supporters : pronostics, homme du match, classement */
const VOTE_JOURS = 3; // le vote pour l'homme du match reste ouvert 3 jours après la fin
const pronoFerme = m => !!(m.debut || m.fin || ["Reporté", "Annulé"].includes(m.statut) || (kickoffUtc(m) && Date.now() >= kickoffUtc(m)));
const scoreOk = m => m.butsPour !== "" && m.butsPour != null && m.butsContre !== "" && m.butsContre != null && !isNaN(+m.butsPour) && !isNaN(+m.butsContre);
const finTs = m => { const t = Date.parse(m.fin || ""); if (!isNaN(t)) return t; if (kickoffUtc(m)) return kickoffUtc(m) + 2 * 3600e3; const d = Date.parse(String(m.date || "") + "T23:00:00Z"); return isNaN(d) ? 0 : d; };
// Match terminé : bouton « Fin du match » appuyé, OU score saisi et heure du match passée de 2 h
const fini = m => !!m.fin || (scoreOk(m) && !["Reporté", "Annulé"].includes(m.statut) && (kickoffUtc(m) ? Date.now() > kickoffUtc(m) + 2 * 3600e3 : String(m.date || "9") < new Date().toISOString().slice(0, 10)));
const notifySafe = async (ids, msg) => { try { await notify(await ids, msg); } catch (e) { console.error("notification :", e.message); } };
const voteOuvert = m => fini(m) && !m.voteClos && Date.now() - finTs(m) < VOTE_JOURS * 864e5;
// Annonce automatique de l'homme du match quand le vote se termine (vérifiée toutes les 10 minutes)
async function annoncerMotm() {
  try {
    const matches = await store.all("matches"); let votes = null;
    for (const m of matches) {
      if (!fini(m) || voteOuvert(m)) continue;
      const closAt = (m.voteClos && Date.parse(m.voteClos)) || finTs(m) + VOTE_JOURS * 864e5;
      if (Date.now() - closAt > 2 * 864e5) continue; // pas d'annonce pour les anciens matchs
      if (await store.get("motmnotif", m.id)) continue;
      if (!votes) votes = await store.all("votes");
      const vo = votes.filter(x => x.matchId === m.id);
      await store.put("motmnotif", m.id, { date: new Date().toISOString(), total: vo.length });
      if (!vo.length) continue;
      const cnt = {}; vo.forEach(x => cnt[x.playerId] = (cnt[x.playerId] || 0) + 1);
      const [pid, n] = Object.entries(cnt).sort((a, b) => b[1] - a[1])[0];
      const p = await store.get("players", pid); if (!p) continue;
      const club = ((await store.get("settings", "club")) || {}).nom || "AFM";
      notify(await usersWhere(u => ["fan", "joueur"].includes(u.role) || isStaff(u)), { title: `⭐ Homme du match : ${p.prenom} ${p.nom}`, body: `${club} ${m.butsPour} - ${m.butsContre} ${m.adversaire} · élu par les supporters avec ${Math.round(n * 100 / vo.length)} % des ${vo.length} votes`, url: "/#matchs", tag: "motm-" + m.id });
    }
  } catch (e) { console.error("annonce homme du match", e.message); }
}
setInterval(annoncerMotm, 10 * 60e3); setTimeout(annoncerMotm, 60e3);
const issue = (a, b) => (a > b ? "V" : a < b ? "D" : "N");
function eligibles(m) {
  const c = m.compo || {}; const set = new Set((c.titulaires || []).map(t => t.playerId).filter(Boolean));
  for (const e of m.events || []) if (e.type === "sub" && e.in) set.add(e.in);
  return [...set];
}
const nomCourt = u => { const n = String(u.nom || u.username || "Supporter").trim().split(/\s+/); return n.length > 1 ? `${n[0]} ${n[n.length - 1][0]}.` : n[0]; };
function jeuFor(user, A) {
  const matches = A("matches"), pronos = A("pronos"), votes = A("votes"), fans = A("users").filter(u => u.role === "fan");
  const out = { pronos: {}, votes: {}, top: [], moi: null, motm: {} };
  const pts = {}; const add = (uid, n) => { pts[uid] = (pts[uid] || 0) + n; };
  const byMatch = (arr) => { const o = {}; for (const x of arr) (o[x.matchId] = o[x.matchId] || []).push(x); return o; };
  const PM = byMatch(pronos), VM = byMatch(votes);
  for (const m of matches) {
    const pr = PM[m.id] || [], vo = VM[m.id] || [];
    if (pr.length || !fini(m)) {
      const rep = { V: 0, N: 0, D: 0 }; pr.forEach(x => rep[issue(+x.pour, +x.contre)]++);
      const mine = pr.find(x => x.userId === user.id);
      out.pronos[m.id] = { n: pr.length, ...rep, mine: mine ? { pour: mine.pour, contre: mine.contre, pts: mine.pts } : null, ferme: pronoFerme(m) };
    }
    if (fini(m) && scoreOk(m)) for (const x of pr) { const ex = +x.pour === +m.butsPour && +x.contre === +m.butsContre; const g = ex ? 3 : issue(+x.pour, +x.contre) === issue(+m.butsPour, +m.butsContre) ? 1 : 0; add(x.userId, g); if (out.pronos[m.id] && out.pronos[m.id].mine && x.userId === user.id) out.pronos[m.id].mine.pts = g; }
    if (fini(m)) {
      const cnt = {}; vo.forEach(x => { cnt[x.playerId] = (cnt[x.playerId] || 0) + 1; add(x.userId, 1); });
      const res = Object.entries(cnt).sort((a, b) => b[1] - a[1]);
      const mine = vo.find(x => x.userId === user.id);
      out.votes[m.id] = { total: vo.length, res, mine: mine ? mine.playerId : null, ouvert: voteOuvert(m), eligibles: eligibles(m) };
      if (res.length && !voteOuvert(m)) out.motm[m.id] = { playerId: res[0][0], n: res[0][1], total: vo.length };
    }
  }
  const classement = fans.map(u => ({ id: u.id, nom: nomCourt(u), pts: pts[u.id] || 0 })).filter(x => x.pts > 0).sort((a, b) => b.pts - a.pts || a.nom.localeCompare(b.nom));
  let rank = 0, prev = null; classement.forEach((x, i) => { if (x.pts !== prev) { rank = i + 1; prev = x.pts; } x.rank = rank; });
  out.top = classement.slice(0, 20).map(x => ({ nom: x.nom, pts: x.pts, rank: x.rank, me: x.id === user.id }));
  const me = classement.find(x => x.id === user.id); out.moi = { pts: me ? me.pts : 0, rank: me ? me.rank : null, total: classement.length };
  return out;
}
const STREAMS_FINIS = new Set(); // diffusions arrêtées : on ignore les derniers accusés de réception
const STREAMS = new Map(); // matchId -> { id, ext, mime, last, at, viewers: Map(userId -> ts) }
const streamKey = (mid, id, n, ext) => `live/${mid}/${id}/${n}.${ext}`;
const streamUrls = (mid, id, ext, from, count) => { const o = {}; for (let n = from; n < from + count; n++) o[n] = r2Presign("PUT", streamKey(mid, id, n, ext), 3 * 3600); return o; };
function streamViewers(st) { const t = Date.now() - 25000; let n = 0; for (const [k, v] of st.viewers) { if (v < t) st.viewers.delete(k); else n++; } return n; }
async function streamDeleteAll(mid, s) {
  for (let n = 0; n <= (+s.last || 0) + 2; n += 5) await Promise.all([0, 1, 2, 3, 4].map(i => r2Delete(streamKey(mid, s.id, n + i, s.ext)).catch(() => {})));
}

/* ------------------------------------------------------------------ */
/* Pages publiques des joueurs (recruteurs)                             */
/* ------------------------------------------------------------------ */
const EVAL_CRIT = [["technique", "Technique"], ["physique", "Physique"], ["vitesse", "Vitesse"], ["tactique", "Intelligence de jeu"], ["mental", "Mental"]];
function srvPlayed(m) {
  const sc = m.butsPour !== "" && m.butsPour != null && m.butsContre !== "" && m.butsContre != null;
  if (!sc || ["Reporté", "Annulé"].includes(m.statut)) return false;
  const k = kickoffUtc(m); return !!(m.fin || m.statut === "Terminé" || (k ? k + 120 * 60000 < Date.now() : m.date < new Date().toISOString().slice(0, 10)));
}
function srvGoals(m) { if (Array.isArray(m.buts)) return m.buts; const o = []; (m.buteurs || []).forEach(b => { for (let i = 0; i < (+b.buts || 1); i++) o.push({ playerId: b.playerId }); }); return o; }
function srvMinutes(m) {
  const c = m.compo; if (!c || !(c.titulaires || []).length) return null;
  const D = Math.max(20, Math.min(130, +m.duree || 90)), on = {}, tot = {};
  c.titulaires.forEach(t => on[t.playerId] = 0);
  (m.events || []).filter(e => e.type === "sub" || e.type === "rouge").sort((a, b) => (+a.minute || 999) - (+b.minute || 999)).forEach(e => {
    const mn = e.minute === "" || e.minute == null ? D : Math.max(0, Math.min(D, +e.minute || 0)); const out = e.type === "sub" ? e.out : e.playerId;
    if (out in on) { tot[out] = (tot[out] || 0) + Math.max(0, mn - on[out]); delete on[out]; }
    if (e.type === "sub" && e.in && !(e.in in on) && !(e.in in tot)) on[e.in] = mn;
  });
  Object.entries(on).forEach(([id, st]) => tot[id] = (tot[id] || 0) + Math.max(0, D - st)); return tot;
}
function playerStats(pid, matches) {
  const st = { matchs: 0, titulaire: 0, minutes: 0, buts: 0, passes: 0, jaunes: 0, rouges: 0 };
  matches.filter(srvPlayed).forEach(m => {
    const mi = srvMinutes(m), g = srvGoals(m);
    const played = mi ? (mi[pid] || 0) > 0 : (m.convoques || []).includes(pid) || g.some(x => x.playerId === pid || x.passeurId === pid);
    if (played) st.matchs++; if (mi && mi[pid]) st.minutes += mi[pid];
    if (m.compo && (m.compo.titulaires || []).some(t => t.playerId === pid)) st.titulaire++;
    g.forEach(x => { if (x.playerId === pid) st.buts++; if (x.passeurId === pid) st.passes++; });
    (m.events || []).forEach(e => { if (e.playerId === pid && e.type === "jaune") st.jaunes++; if (e.playerId === pid && e.type === "rouge") st.rouges++; });
  });
  return st;
}
const ageOf = d => { if (!/^\d{4}-\d{2}-\d{2}$/.test(d || "")) return null; const b = new Date(d), n = new Date(); let a = n.getFullYear() - b.getFullYear(); if (n.getMonth() < b.getMonth() || (n.getMonth() === b.getMonth() && n.getDate() < b.getDate())) a--; return a > 0 && a < 60 ? a : null; };
function videoEmbed(url) {
  const u = String(url || "").trim(); let m;
  if ((m = u.match(/(?:youtube\.com\/(?:watch\?(?:.*&)?v=|shorts\/|embed\/|live\/)|youtu\.be\/)([A-Za-z0-9_-]{11})/))) return `<div class="vid"><iframe src="https://www.youtube-nocookie.com/embed/${m[1]}" title="Vidéo" loading="lazy" allow="accelerometer; encrypted-media; gyroscope; picture-in-picture; fullscreen" allowfullscreen></iframe></div>`;
  if (/^https:\/\/(www\.|m\.|web\.)?(facebook\.com|fb\.watch|tiktok\.com|instagram\.com)\//.test(u)) return `<a class="vlink" href="${escHtml(u)}" target="_blank" rel="noopener">▶ Voir la vidéo (${escHtml(new URL(u).hostname.replace(/^www\./, ""))})</a>`;
  return "";
}
function publicShell(title, body, og = {}) {
  return `<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>${escHtml(title)}</title><link rel="icon" href="/icon-192.png"><meta name="theme-color" content="#1e1882">
<meta property="og:title" content="${escHtml(og.title || title)}"><meta property="og:description" content="${escHtml(og.desc || "")}">${og.image ? `<meta property="og:image" content="${escHtml(og.image)}">` : ""}<meta property="og:type" content="profile">
<style>
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#f2f2f8;color:#151632;line-height:1.5}
a{color:#1e1882}.top{background:linear-gradient(135deg,#1e1882,#0d0b40);color:#fff;border-bottom:4px solid #e0a526}
.top .in{max-width:1080px;margin:0 auto;padding:16px 18px;display:flex;align-items:center;gap:14px}.top img{width:56px;height:56px}
.top b{font-size:20px;letter-spacing:.5px}.top small{display:block;color:#e0a526;font-weight:700;letter-spacing:1px;text-transform:uppercase;font-size:12px}
.wrap{max-width:1080px;margin:0 auto;padding:22px 18px 60px}h1{color:#1e1882;margin:4px 0 6px;line-height:1.15}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:16px;margin-top:18px}
.card{background:#fff;border-radius:16px;box-shadow:0 6px 20px rgba(20,20,80,.08);overflow:hidden;text-decoration:none;color:inherit;display:block;transition:transform .15s}
a.card:hover{transform:translateY(-3px)}.ph{aspect-ratio:4/5;background:#1e1882 center/cover;display:grid;place-items:center;color:#fff;font-size:56px;font-weight:800;position:relative}
.ph .num{position:absolute;top:10px;left:10px;background:#e0a526;color:#13105a;font-weight:800;border-radius:10px;padding:2px 10px;font-size:18px}
.ci{padding:12px 14px}.ci b{font-size:18px;display:block}.ci small{color:#666}.chips{display:flex;gap:6px;flex-wrap:wrap;margin-top:8px}
.chip{background:#eeeefa;color:#1e1882;border-radius:999px;padding:2px 10px;font-size:12.5px;font-weight:600}
.hero{display:grid;grid-template-columns:300px 1fr;gap:24px;align-items:start}.hero .ph{border-radius:18px;box-shadow:0 10px 30px rgba(20,20,80,.2)}
.info{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:10px;margin:14px 0}.info div{background:#fff;border-radius:12px;padding:10px 12px}
.info span{display:block;font-size:12px;color:#777;text-transform:uppercase;letter-spacing:.5px}.info b{font-size:17px}
.stats{display:grid;grid-template-columns:repeat(auto-fill,minmax(110px,1fr));gap:10px}.stats div{background:#1e1882;color:#fff;border-radius:12px;padding:12px;text-align:center}
.stats b{display:block;font-size:28px;line-height:1}.stats span{font-size:12px;color:#d6d6f5}
section{background:#fff;border-radius:16px;padding:18px;margin-top:18px;box-shadow:0 6px 20px rgba(20,20,80,.06)}section h2{margin:0 0 10px;color:#1e1882;font-size:20px}
.bar{display:grid;grid-template-columns:150px 1fr 34px;gap:10px;align-items:center;margin:6px 0}.bar i{display:block;height:10px;border-radius:6px;background:#eeeefa;overflow:hidden}.bar i em{display:block;height:100%;background:linear-gradient(90deg,#1e1882,#e0a526)}
.vgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:0 16px}.vid{position:relative;aspect-ratio:16/9;border-radius:12px;overflow:hidden;background:#000;margin:10px 0}.vid iframe,.vid video{position:absolute;inset:0;width:100%;height:100%;border:0}
.vlink{display:inline-block;margin:6px 0;background:#eeeefa;padding:8px 12px;border-radius:10px;font-weight:600;text-decoration:none}
.contact{background:linear-gradient(135deg,#1e1882,#0d0b40);color:#fff}.contact h2{color:#e0a526}.contact a{color:#fff;font-weight:700}
.btns{display:flex;gap:10px;flex-wrap:wrap;margin-top:12px}.btn{background:#e0a526;color:#13105a;border:0;border-radius:10px;padding:10px 16px;font-weight:700;text-decoration:none;cursor:pointer;font-size:15px}
.btn.w{background:#fff;color:#1e1882}.muted{color:#777}.foot{text-align:center;color:#888;font-size:13px;margin-top:30px}
@media(max-width:720px){.hero{grid-template-columns:1fr}.hero .ph{max-width:320px}.bar{grid-template-columns:110px 1fr 30px}}
</style></head><body><div class="top"><div class="in"><img src="/logo.png" alt=""><div><small>Talents du club</small><b>${escHtml(og.club || "AFM")} · Afrique Football Management</b></div></div></div><div class="wrap">${body}
<p class="foot">© ${new Date().getFullYear()} ${escHtml(og.club || "AFM")} · <a href="/joueurs">Tous nos talents</a> · <a href="/">Application du club</a></p></div></body></html>`;
}
async function cartePage(req, res, code) {
  const s = (await store.get("settings", "club")) || {}, nom = s.nom || "AFM";
  const html = (c, body) => { res.writeHead(c, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store", "X-Robots-Tag": "noindex" }); res.end(body); };
  const [uid, sig] = String(code).split(".");
  const u = validId(uid) && sig && crypto.timingSafeEqual(Buffer.from(carteSig(uid).padEnd(12)), Buffer.from(String(sig).padEnd(12).slice(0, 12))) ? await store.get("users", uid) : null;
  if (!u || u.role !== "fan") return html(404, publicShell(`Carte invalide — ${nom}`, `<section style="text-align:center"><h2 style="color:#b91c1c">❌ Carte non valide</h2><p>Cette carte de supporter n'existe pas ou a été supprimée.</p></section>`, { club: nom }));
  const viewer = await currentUser(req); const staff = viewer && isStaff(viewer);
  const CARTE_VIP = false; // carte unique SUPPORTER pour le moment
  const mb = CARTE_VIP && u.membre && (!s.saison || u.membre.saison === s.saison) ? u.membre : null;
  const body = `<section style="text-align:center;max-width:520px;margin:0 auto"><h2 style="color:#15803d;margin-bottom:4px">✅ Carte valide</h2><p style="margin-top:0;color:#555">Carte de supporter officielle · ${escHtml(nom)}</p>
  ${staff && u.photo ? `<img src="/media/${escHtml(u.photo)}" alt="" style="width:120px;height:120px;border-radius:50%;object-fit:cover;border:4px solid #e0a526">` : ""}
  <h1 style="margin:10px 0 4px">${escHtml(u.nom || u.username)}</h1><p style="font-size:20px;margin:0;font-weight:700;letter-spacing:1px">${escHtml(u.carteNo || "")}</p>
  <p style="margin:14px 0"><span style="display:inline-block;padding:6px 14px;border-radius:20px;font-weight:700;${mb ? ({ fan: "background:#1e1882;color:#fff", superfan: "background:linear-gradient(135deg,#e9edf2,#9aa5b1);color:#1f2937", vip: "background:#e0a526;color:#1e1882", vvip: "background:#111;color:#e0a526;border:2px solid #e0a526" }[mb.niveau] || "background:#1e1882;color:#fff") : "background:#e5e7f5;color:#1e1882"}">${mb ? "⭐ " + escHtml(NIVEAUX[mb.niveau] || "Fan") + " · saison " + escHtml(mb.saison) : "SUPPORTER"}</span></p>
  ${CARTE_VIP && u.membre && !mb ? `<p style="color:#b45309">Carte ${escHtml(NIVEAUX[u.membre.niveau] || "Fan")} de la saison ${escHtml(u.membre.saison)} (pas encore renouvelée pour ${escHtml(s.saison || "cette saison")}).</p>` : ""}
  <p style="color:#555">Supporter depuis ${u.createdAt ? new Date(u.createdAt).toLocaleDateString("fr-FR", { month: "long", year: "numeric" }) : "—"}</p>
  ${staff ? `<p style="margin:4px 0">Identifiant : <b>${escHtml(u.username || "")}</b></p>` : ""}${staff && u.telephone ? `<p>📞 <a href="tel:+${escHtml(u.telephone)}">${escHtml(String(u.telephone).replace(/^223(\d{2})(\d{2})(\d{2})(\d{2})$/, "+223 $1 $2 $3 $4"))}</a></p>` : ""}<p style="font-size:12px;color:#888">Vérifié le ${new Date().toLocaleString("fr-FR", { timeZone: "Africa/Bamako" })}</p></section>`;
  return html(200, publicShell(`Carte de supporter — ${nom}`, body, { club: nom }));
}
async function talentsPage(req, res, id) {
  const s = (await store.get("settings", "club")) || {}, nom = s.nom || "AFM", pres = await getPresentation();
  const players = (await store.all("players")).filter(p => p.profilPublic && p.statut !== "Inactif");
  const matches = await store.all("matches");
  const origin = "https://" + (req.headers["x-forwarded-host"] || req.headers.host || "");
  const photo = p => p.photo ? `/media/${p.photo}` : "";
  const html = (code, body) => { res.writeHead(code, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache" }); res.end(body); };
  if (!id) {
    const POS = ["Gardien", "Défenseur", "Milieu", "Attaquant"];
    const sorted = players.sort((a, b) => (POS.indexOf(a.poste) - POS.indexOf(b.poste)) || String(a.nom).localeCompare(b.nom));
    const body = `<h1>Nos talents</h1><p class="muted">Joueurs formés à ${escHtml(nom)}, Bamako (Mali). Cliquez sur un joueur pour voir son profil, ses statistiques et ses vidéos.</p>
    ${sorted.length ? `<div class="grid">${sorted.map(p => { const st = playerStats(p.id, matches), a = ageOf(p.naissance);
      return `<a class="card" href="/joueurs/${p.id}"><div class="ph" style="${p.photo ? `background-image:url('${photo(p)}')` : ""}">${p.photo ? "" : escHtml((p.prenom || "?")[0] + (p.nom || "")[0])}${p.numero ? `<span class="num">${escHtml(p.numero)}</span>` : ""}</div>
      <div class="ci"><b>${escHtml(p.prenom)} ${escHtml(p.nom)}</b><small>${escHtml(p.poste || "")}${a ? ` · ${a} ans` : ""}${p.nationalite ? ` · ${escHtml(p.nationalite)}` : ""}</small>
      <div class="chips"><span class="chip">${st.matchs} match${st.matchs > 1 ? "s" : ""}</span><span class="chip">⚽ ${st.buts}</span><span class="chip">🅰 ${st.passes}</span>${p.piedFort ? `<span class="chip">Pied ${escHtml(p.piedFort.toLowerCase())}</span>` : ""}</div></div></a>`; }).join("")}</div>` : `<section><p>Aucun profil public pour le moment.</p></section>`}`;
    return html(200, publicShell(`Nos talents — ${nom}`, body, { club: nom, desc: `Les joueurs de ${nom}, club de formation à Bamako (Mali).`, image: origin + "/icon-512.png" }));
  }
  const p = players.find(x => x.id === id);
  if (!p) return html(404, publicShell(`Joueur introuvable — ${nom}`, `<section><h2>Profil introuvable</h2><p>Ce profil n'existe pas ou n'est plus public.</p><p><a href="/joueurs">← Voir tous nos talents</a></p></section>`, { club: nom }));
  const st = playerStats(p.id, matches), a = ageOf(p.naissance), full = `${p.prenom} ${p.nom}`;
  const evals = p.evalPublique ? (await store.all("evaluations")).filter(e => e.playerId === p.id).sort((x, y) => String(y.date).localeCompare(String(x.date))) : [];
  const ev = evals[0];
  const vids = [...(Array.isArray(p.videosR2) ? p.videosR2 : []).filter(v => v && v.url && R2.pub && String(v.url).startsWith(R2.pub)).map(v => `<div class="vid"><video src="${escHtml(v.url)}" controls preload="metadata" playsinline></video></div>${v.titre ? `<p class="muted" style="margin:-4px 0 10px">${escHtml(v.titre)}</p>` : ""}`),
    ...String(p.videos || "").split(/\s+/).filter(Boolean).slice(0, 12).map(videoEmbed).filter(Boolean)];
  const info = [["Poste", p.poste], ["Autres postes", p.postesSec], ["Âge", a ? a + " ans" : ""], ["Né en", /^\d{4}/.test(p.naissance || "") ? p.naissance.slice(0, 4) : ""], ["Nationalité", p.nationalite], ["Taille", p.taille ? p.taille + " cm" : ""], ["Poids", p.poids ? p.poids + " kg" : ""], ["Pied fort", p.piedFort], ["Numéro", p.numero]].filter(x => x[1]);
  const contacts = [pres.telephone && `📞 <a href="tel:${escHtml(pres.telephone.replace(/\s/g, ""))}">${escHtml(pres.telephone)}</a>`, pres.whatsapp && `💬 <a href="https://wa.me/${escHtml(pres.whatsapp.replace(/\D/g, ""))}?text=${encodeURIComponent("Bonjour, je suis intéressé par le joueur " + full + " (" + nom + ").")}" target="_blank" rel="noopener">WhatsApp ${escHtml(pres.whatsapp)}</a>`, pres.email && `✉ <a href="mailto:${escHtml(pres.email)}?subject=${encodeURIComponent("Joueur " + full)}">${escHtml(pres.email)}</a>`].filter(Boolean);
  const body = `<p><a href="/joueurs">← Tous nos talents</a></p><div class="hero"><div class="ph" style="${p.photo ? `background-image:url('${photo(p)}')` : ""}">${p.photo ? "" : escHtml((p.prenom || "?")[0] + (p.nom || "")[0])}${p.numero ? `<span class="num">${escHtml(p.numero)}</span>` : ""}</div>
  <div><h1>${escHtml(full)}</h1><p class="muted" style="margin:0">${escHtml(p.poste || "Joueur")} · ${escHtml(nom)}${s.saison ? " · saison " + escHtml(s.saison) : ""}</p>
  <div class="info">${info.map(([k, v]) => `<div><span>${escHtml(k)}</span><b>${escHtml(v)}</b></div>`).join("")}</div>
  <div class="stats"><div><b>${st.matchs}</b><span>Matchs</span></div>${st.minutes ? `<div><b>${st.minutes}'</b><span>Minutes</span></div>` : ""}<div><b>${st.buts}</b><span>Buts</span></div><div><b>${st.passes}</b><span>Passes déc.</span></div>${st.titulaire ? `<div><b>${st.titulaire}</b><span>Titularisations</span></div>` : ""}<div><b>${st.jaunes}/${st.rouges}</b><span>🟨 / 🟥</span></div></div>
  <div class="btns"><button class="btn" onclick="if(navigator.share){navigator.share({title:document.title,url:location.href}).catch(()=>{})}else{navigator.clipboard.writeText(location.href);this.textContent='Lien copié ✓'}">📤 Partager ce profil</button></div></div></div>
  ${p.bio || p.pointsForts ? `<section><h2>Présentation</h2>${p.bio ? `<p style="white-space:pre-line;margin:0">${escHtml(p.bio)}</p>` : ""}${p.pointsForts ? `<div class="chips" style="margin-top:10px">${String(p.pointsForts).split(",").map(x => x.trim()).filter(Boolean).slice(0, 6).map(x => `<span class="chip">✓ ${escHtml(x)}</span>`).join("")}</div>` : ""}</section>` : ""}
  ${p.bioEn ? `<section><h2>Profile 🇬🇧</h2><p style="white-space:pre-line;margin:0">${escHtml(p.bioEn)}</p></section>` : ""}
  ${ev ? `<section><h2>Évaluation du staff <small class="muted" style="font-size:13px;font-weight:400">(${escHtml(ev.date)})</small></h2>${EVAL_CRIT.filter(([k]) => ev.notes && ev.notes[k]).map(([k, l]) => `<div class="bar"><span>${l}</span><i><em style="width:${Math.max(0, Math.min(10, +ev.notes[k])) * 10}%"></em></i><b>${+ev.notes[k]}</b></div>`).join("")}</section>` : ""}
  ${vids.length ? `<section><h2>Vidéos</h2><div class="vgrid">${vids.map(v => `<div>${v}</div>`).join("")}</div></section>` : ""}
  ${p.parcours ? `<section><h2>Parcours</h2><p style="white-space:pre-line;margin:0">${escHtml(p.parcours)}</p></section>` : ""}
  <section class="contact"><h2>Intéressé par ce joueur ?</h2><p style="margin:0 0 8px">Contactez la direction de ${escHtml(nom)} :</p>${contacts.length ? contacts.map(c => `<p style="margin:4px 0">${c}</p>`).join("") : `<p>Contact via l'application du club.</p>`}${pres.siege ? `<p class="muted" style="color:#c9c9ef;margin-top:10px">Siège : ${escHtml(pres.siege)}</p>` : ""}</section>`;
  return html(200, publicShell(`${full} — ${p.poste || "Joueur"} · ${nom}`, body, { club: nom, title: `${full} · ${p.poste || "Joueur"} · ${nom}`, desc: `${a ? a + " ans · " : ""}${st.matchs} matchs, ${st.buts} buts, ${st.passes} passes décisives. Profil joueur ${nom} (Bamako, Mali).`, image: p.photo ? origin + photo(p) : origin + "/icon-512.png" }));
}

async function pushHooks(col, old, d, user) {
  const s = (await store.get("settings", "club")) || {}; const nom = s.nom || "AFM";
  if (col === "matches" && d.date && d.date >= new Date(Date.now() - 864e5).toISOString().slice(0, 10) && !["Reporté", "Annulé"].includes(d.statut)) {
    const before = new Set((old && old.convoques) || []); const nouveaux = (d.convoques || []).filter(pid => !before.has(pid));
    if (nouveaux.length) {
      const ids = await usersWhere(u => u.role === "joueur" && nouveaux.includes(u.playerId));
      notify(ids, { title: `📋 Convocation : ${nom} – ${d.adversaire}`, body: `${d.date}${d.heure ? " à " + d.heure : ""}${d.stade ? " · " + d.stade : ""}. Confirmez votre présence dans l'application.`, url: "/#accueil", tag: "convoc-" + d.id });
    }
  }
  if (col === "matches" && !old && d.adversaire && !pronoFerme(d) && d.date && d.date >= new Date().toISOString().slice(0, 10))
    notify(await usersWhere(u => u.role === "fan"), { title: `🔮 Nouveau match : ${nom} – ${d.adversaire}`, body: "Faites votre pronostic dans l'application et gagnez des points au classement des supporters !", url: "/#accueil", tag: "prono-" + d.id });
  if (col === "qcm" && d.publie && !(old && old.publie)) {
    notify(await usersWhere(u => u.role === "joueur"), { title: `📝 Nouveau QCM : ${d.titre || "Quiz"}`, body: `${(d.questions || []).length} questions · ${d.theme || ""}${d.limite ? " · à rendre avant le " + d.limite.split("-").reverse().join("/") : ""}`, url: "/#qcm" });
  }
  if (col === "annonces" && !old) {
    const ids = await usersWhere(u => u.id !== user.id && (d.public === true || u.role !== "fan"));
    notify(ids, { title: `${d.priorite === "Urgent" ? "🚨" : "📢"} ${d.titre || "Nouvelle annonce"}`, body: String(d.message || "").slice(0, 140), url: "/#annonces" });
  }
  if (col === "decisions" && d.compteId && (!old || old.statut !== d.statut)) {
    notify([d.compteId], { title: d.statut === "Acceptée" ? "✅ Absence acceptée" : "❌ Absence refusée", body: d.commentaire ? `« ${d.commentaire} »` : "La direction a répondu à votre demande.", url: "/#absences" });
  }
  if (col === "matches" && old) {
    const pour = +d.butsPour || 0, contre = +d.butsContre || 0, oPour = +old.butsPour || 0, oContre = +old.butsContre || 0;
    const k = kickoffUtc(d), live = ((d.debut && !d.fin) || (k && Date.now() >= k - 10 * 60000 && Date.now() - k < 150 * 60000)) && !old.fin;
    if (!d.fin) {
      const tag = "match-" + d.id + "-phase";
      if (d.debut && !old.debut) notify(await usersWhere(() => true), { title: `⏱️ Coup d'envoi : ${nom} – ${d.adversaire}`, body: "Le match commence ! Suivez-le en direct dans l'application.", url: "/#accueil", tag });
      else if (d.mt && !old.mt && !d.reprise) notify(await usersWhere(() => true), { title: `⏸️ Mi-temps : ${nom} ${pour} - ${contre} ${d.adversaire}`, body: pour > contre ? "On mène à la pause, allez l'AFM !" : pour < contre ? "Il reste 45 minutes pour revenir !" : "Tout reste à faire en 2e mi-temps.", url: "/#accueil", tag });
      else if (d.reprise && !old.reprise) notify(await usersWhere(() => true), { title: `▶️ Reprise : ${nom} ${pour} - ${contre} ${d.adversaire}`, body: "La 2e mi-temps commence.", url: "/#accueil", tag });
    }
    if (live && (pour > oPour || contre > oContre)) {
      const g = (d.buts || [])[(d.buts || []).length - 1];
      const p = pour > oPour && g && g.playerId && g.playerId !== "csc" ? await store.get("players", g.playerId) : null;
      notify(await usersWhere(() => true), { title: pour > oPour ? `⚽ BUUUT ${nom} ! ${pour} - ${contre}` : `⚽ But de ${d.adversaire} : ${nom} ${pour} - ${contre}`, body: pour > oPour ? (p ? `${p.prenom} ${p.nom}${g.minute ? " (" + g.minute + "')" : ""}` : "Allez l'AFM !") : "Courage les gars !", url: "/#calendrier", tag: "match-" + d.id });
    }
    if (d.direct && d.direct !== old.direct && !d.fin) notify(await usersWhere(() => true), { title: `🔴 ${nom} – ${d.adversaire} en vidéo !`, body: "Le match est diffusé en direct : ouvrez l'application pour le regarder.", url: "/#accueil", tag: "match-" + d.id + "-direct" });
    const ev = d.events || [], oev = old.events || [];
    if (live && ev.length > oev.length) {
      const known = new Set(oev.map(e => e.id)); const pn = async id => { const p = id && await store.get("players", id); return p ? p.prenom + " " + p.nom : "?"; };
      for (const e of ev.filter(x => !known.has(x.id))) {
        if (e.type === "sub") notify(await usersWhere(() => true), { title: `🔁 Changement ${nom}${e.minute ? " (" + e.minute + "')" : ""}`, body: `⬆ ${await pn(e.in)}  ⬇ ${await pn(e.out)}`, url: "/#calendrier", tag: "match-" + d.id + "-ev" });
        if (e.type === "rouge") notify(await usersWhere(() => true), { title: `🟥 Carton rouge${e.minute ? " (" + e.minute + "')" : ""}`, body: `${await pn(e.playerId)}${e.auto ? " (2e jaune)" : ""}`, url: "/#calendrier", tag: "match-" + d.id + "-ev" });
      }
    }
    if (!d.fin && scoreOk(d) && !scoreOk(old) && fini(d) && voteOuvert(d)) {
      setTimeout(async () => notifySafe(usersWhere(u => u.role === "fan"), { title: "⭐ Qui est l'homme du match ?", body: `${nom} ${d.butsPour} - ${d.butsContre} ${d.adversaire} : votez pour le meilleur joueur et gagnez 1 point !`, url: "/#accueil", tag: "motm-vote-" + d.id }), 60e3);
    }
    if (d.fin && !old.fin) {
      setTimeout(async () => notifySafe(usersWhere(u => u.role === "fan"), { title: "⭐ Qui est l'homme du match ?", body: `${nom} ${pour} - ${contre} ${d.adversaire} : votez pour le meilleur joueur et gagnez 1 point !`, url: "/#accueil", tag: "motm-" + d.id }), 60000);
      const flags = (await store.get("config", "pushflags")) || {}; flags["f:" + d.id] = 1; await store.put("config", "pushflags", flags);
      notify(await usersWhere(() => true), { title: `🏁 Fin du match : ${nom} ${pour} - ${contre} ${d.adversaire}`, body: pour > contre ? "Victoire ! Merci pour votre soutien 💙" : "Merci pour votre soutien !", url: "/#calendrier", tag: "match-" + d.id });
    }
  }
}

/* ------------------------------------------------------------------ */
/* Routes de l'API                                                     */
/* ------------------------------------------------------------------ */
async function api(req, res, pathname) {
  const m = req.method;
  const seg = pathname.split("/").filter(Boolean).slice(1); // sans "api"

  if (m === "GET" && seg[0] === "health") return send(res, 200, { ok: true, stockage: store.kind });

  if (m === "GET" && seg[0] === "public") {
    const s = (await store.get("settings", "club")) || {};
    return send(res, 200, { nom: s.nom || "AFM", fansOuverts: s.fansOuverts !== false });
  }
  if (m === "GET" && seg[0] === "presentation") {
    const s = (await store.get("settings", "club")) || {};
    return send(res, 200, { presentation: await getPresentation(), nom: s.nom || "AFM", saison: s.saison || "", fansOuverts: s.fansOuverts !== false });
  }

  if (m === "POST" && seg[0] === "login") {
    const ip = clientIp(req);
    if (limited("login:" + ip, 10, 15 * 60e3)) return fail(res, 429, "Trop de tentatives. Réessayez dans 15 minutes.");
    const b = await readBody(req);
    const ident = clean(b.username).toLowerCase();
    const phone = normalizePhone(ident);
    const users = await store.all("users");
    const u = users.find(x => x.username === ident) || (phone && users.find(x => x.telephone === phone));
    if (!u || u.disabled || !checkPassword(String(b.password || ""), u.passHash)) { hit("login:" + ip); return fail(res, 401, "Identifiant, téléphone ou mot de passe incorrect"); }
    return send(res, 200, { user: publicUser(u) }, { "Set-Cookie": sessionCookie(req, makeToken(u), SESSION_DAYS * 86400) });
  }
  if (m === "POST" && seg[0] === "logout") return send(res, 200, { ok: true }, { "Set-Cookie": sessionCookie(req, "", 0) });

  // Inscription libre des fans (numéro de téléphone + mot de passe)
  if (m === "POST" && seg[0] === "register") {
    const s = (await store.get("settings", "club")) || {};
    if (s.fansOuverts === false) return fail(res, 403, "Les inscriptions des fans sont fermées pour le moment.");
    const ip = clientIp(req);
    if (limited("register:" + ip, 5, 60 * 60e3)) return fail(res, 429, "Trop d'inscriptions depuis cet appareil. Réessayez plus tard.");
    const b = await readBody(req);
    const nom = clean(b.nom).slice(0, 80);
    const phone = normalizePhone(b.telephone);
    const pw = String(b.password || "");
    if (nom.length < 2) return fail(res, 400, "Indiquez votre nom");
    if (!phone) return fail(res, 400, "Numéro de téléphone invalide (ex. 76 12 34 56)");
    if (pw.length < 6) return fail(res, 400, "Le mot de passe doit contenir au moins 6 caractères");
    const users = await store.all("users");
    if (users.some(u => u.telephone === phone || u.username === phone)) return fail(res, 400, "Ce numéro est déjà inscrit. Connectez-vous avec votre mot de passe.");
    hit("register:" + ip);
    const id = newId();
    const u = { username: phone, telephone: phone, nom, role: "fan", playerId: "", passHash: hashPassword(pw), tokenVersion: 0, createdAt: new Date().toISOString() };
    await store.put("users", id, u);
    return send(res, 200, { user: publicUser({ ...u, id }) }, { "Set-Cookie": sessionCookie(req, makeToken({ ...u, id }), SESSION_DAYS * 86400) });
  }

  const user = await currentUser(req);
  if (!user) return fail(res, 401, "Connexion requise");
  const staff = isStaff(user), admin = user.role === "admin";

  if (m === "GET" && seg[0] === "me") return send(res, 200, { user: publicUser(user) });
  if (m === "GET" && seg[0] === "version") return send(res, 200, { v: await store.version() });
  if (seg[0] === "push") {
    if (m === "GET" && seg[1] === "key") return send(res, 200, { key: VAPID.publicKey });
    if (m === "POST" && seg[1] === "subscribe") {
      const b = await readBody(req, 1e4); const ep = String(b.endpoint || "");
      if (!pushHostOk(ep)) return fail(res, 400, "Service de notification non reconnu par ce téléphone");
      const id = crypto.createHash("sha256").update(ep).digest("hex").slice(0, 40);
      await store.put("push", id, { userId: user.id, endpoint: ep, createdAt: new Date().toISOString() });
      return send(res, 200, { ok: true });
    }
    if (m === "POST" && seg[1] === "unsubscribe") {
      const b = await readBody(req, 1e4); const id = crypto.createHash("sha256").update(String(b.endpoint || "")).digest("hex").slice(0, 40);
      const sub = await store.get("push", id); if (sub && sub.userId === user.id) await store.del("push", id);
      return send(res, 200, { ok: true });
    }
    if (m === "GET" && seg[1] === "inbox") {
      const items = await withLock("pushq:" + user.id, async () => { const q = await store.get("pushq", user.id); if (!q || !(q.items || []).length) return []; await store.put("pushq", user.id, { items: [] }); return q.items; });
      return send(res, 200, { items });
    }
    if (m === "POST" && seg[1] === "test") { notify([user.id], { title: "✅ Notifications activées", body: "Vous recevrez ici les nouvelles de l'AFM.", url: "/" }); return send(res, 200, { ok: true }); }
  }
  if (m === "GET" && seg[0] === "state") return send(res, 200, { user: publicUser(user), ...(await stateFor(user)) });

  if (m === "POST" && seg[0] === "password") {
    const b = await readBody(req);
    if (!checkPassword(String(b.ancien || ""), user.passHash)) return fail(res, 400, "Mot de passe actuel incorrect");
    if (String(b.nouveau || "").length < 6) return fail(res, 400, "Le nouveau mot de passe doit contenir au moins 6 caractères");
    const u = { ...user, passHash: hashPassword(String(b.nouveau)), tokenVersion: (user.tokenVersion || 0) + 1 }; delete u.id;
    await store.put("users", user.id, u);
    return send(res, 200, { ok: true }, { "Set-Cookie": sessionCookie(req, makeToken({ ...u, id: user.id }), SESSION_DAYS * 86400) });
  }

  // Messagerie : le joueur écrit à la direction / marque comme lu
  if (seg[0] === "messages" && seg[1] === "moi" && user.role === "joueur") {
    if (m === "POST" && !seg[2]) {
      const b = await readBody(req, 2e4);
      const text = String(b.texte || "").trim().slice(0, 2000);
      if (!text) return fail(res, 400, "Message vide");
      if (limited("msg:" + user.id, 60, 60 * 60e3)) return fail(res, 429, "Trop de messages, patientez un peu");
      hit("msg:" + user.id);
      const f = await withLock("fil:" + user.id, async () => {
        const f = await fil(user.id); const now = new Date().toISOString();
        f.messages = [...(f.messages || []), { id: newId(), de: "joueur", auteur: user.nom || user.username, texte: text, date: now }].slice(-MAX_MESSAGES);
        f.dernier = now; f.readJoueur = now; f.playerId = user.playerId || "";
        const { id, ...body } = f; await store.put("fils", user.id, body); return { ...body, id: user.id };
      });
      notify(await staffIds(), { title: `💬 Message de ${user.nom || user.username}`, body: text.slice(0, 140), url: "/#messages", tag: "msg-" + user.id });
      return send(res, 200, { fil: f });
    }
    if (m === "POST" && seg[2] === "lu") {
      await withLock("fil:" + user.id, async () => { const f = await store.get("fils", user.id); if (!f) return; const { id, ...body } = f; body.readJoueur = new Date().toISOString(); await store.put("fils", user.id, body); });
      return send(res, 200, { ok: true });
    }
  }

  // Boîte à idées : un fan envoie une suggestion
  if (m === "POST" && seg[0] === "suggestions" && !seg[1] && user.role === "fan") {
    if (limited("sugg:" + user.id, 10, 24 * 3600e3)) return fail(res, 429, "Vous avez déjà envoyé beaucoup de suggestions aujourd'hui. Merci, réessayez demain !");
    const b = await readBody(req, 2e4);
    const texte = String(b.texte || "").trim().slice(0, 2000);
    const cats = ["Matchs et ambiance", "Communication", "Maillots et boutique", "Événements", "Club et formation", "Autre"];
    if (texte.length < 5) return fail(res, 400, "Écrivez votre suggestion (5 caractères minimum)");
    hit("sugg:" + user.id);
    const id = newId();
    const s = { userId: user.id, nom: user.nom || "Supporter", telephone: user.telephone || "", categorie: cats.includes(b.categorie) ? b.categorie : "Autre", texte, date: new Date().toISOString(), statut: "Nouvelle" };
    await store.put("suggestions", id, s);
    notify(await staffIds(), { title: `💡 Nouvelle idée de ${s.nom}`, body: texte.slice(0, 140), url: "/#idees" });
    return send(res, 200, { ok: true, suggestion: { id, categorie: s.categorie, texte, date: s.date } });
  }

  // Un fan peut supprimer son propre compte
  if (m === "DELETE" && seg[0] === "mon-compte" && user.role === "fan") {
    await store.del("users", user.id);
    return send(res, 200, { ok: true }, { "Set-Cookie": sessionCookie(req, "", 0) });
  }

  // Convocation : le joueur confirme sa présence ou signale qu'il est indisponible
  if (m === "POST" && seg[0] === "convocation" && validId(seg[1])) {
    if (user.role !== "joueur" || !user.playerId) return fail(res, 400, "Réservé aux comptes joueurs");
    const b = await readBody(req, 4e3);
    const r = b.reponse === "oui" ? "oui" : b.reponse === "non" ? "non" : null;
    if (!r) return fail(res, 400, "Réponse invalide");
    let match = null;
    const err = await withLock("matches:" + seg[1], async () => {
      const mt = await store.get("matches", seg[1]);
      if (!mt) return "Match introuvable";
      if (!(mt.convoques || []).includes(user.playerId)) return "Vous n'êtes pas convoqué pour ce match";
      const { id, ...body } = mt;
      body.reponses = { ...(body.reponses || {}), [user.playerId]: { r, motif: String(b.motif || "").trim().slice(0, 200), date: new Date().toISOString() } };
      await store.put("matches", seg[1], body); match = mt;
    });
    if (err) return fail(res, 400, err);
    if (r === "non") {
      const p = await store.get("players", user.playerId);
      notify(await staffIds(), { title: `❌ ${p ? p.prenom + " " + p.nom : "Un joueur"} indisponible`, body: `${match.adversaire} (${match.date})${b.motif ? " : " + String(b.motif).slice(0, 100) : ""}`, url: "/#matchs" });
    }
    return send(res, 200, { ok: true });
  }

  if (m === "PUT" && seg[0] === "mes-demandes") {
    if (user.role !== "joueur") return fail(res, 400, "Réservé aux comptes joueurs");
    const b = await readBody(req, 2e5);
    if (!Array.isArray(b.demandes) || b.demandes.length > 500) return fail(res, 400, "Format invalide");
    const decisions = new Set((await store.all("decisions")).map(d => d.id));
    const before = ((await store.get("comptes", user.id)) || {}).demandes || [];
    const locked = before.filter(d => decisions.has(d.id));
    const editable = b.demandes.filter(d => isObj(d) && validId(d.id) && !decisions.has(d.id)).map(d => ({
      id: d.id, type: clean(d.type).slice(0, 40), eventId: validId(d.eventId) ? d.eventId : "",
      date: clean(d.date).slice(0, 10), dateFin: clean(d.dateFin).slice(0, 10), motif: clean(d.motif).slice(0, 60),
      details: clean(d.details), createdAt: clean(d.createdAt).slice(0, 30) || new Date().toISOString(),
    }));
    const demandes = [...locked, ...editable.filter(d => !locked.some(l => l.id === d.id))];
    await store.put("comptes", user.id, { playerId: user.playerId || "", demandes });
    const nouvelles = demandes.filter(d => !before.some(x => x.id === d.id));
    if (nouvelles.length) notify(await staffIds(), { title: `📋 Absence déclarée : ${user.nom || user.username}`, body: `${nouvelles[0].type} · ${nouvelles[0].date} · ${nouvelles[0].motif}`, url: "/#demandes" });
    return send(res, 200, { ok: true, demandes });
  }

  // ---- Administration et dirigeants ----

  // ---- Photo de profil (carte de supporter) ----
  if (m === "POST" && seg[0] === "me" && seg[1] === "photo") {
    if (limited("media:" + user.id, 120, 60 * 60e3)) return fail(res, 429, "Trop d'images envoyées, réessayez plus tard");
    const b = await readBody(req, 2.2e6);
    let mediaId = "";
    if (b.data) { const img = decodeImage(b.data); if (!img) return fail(res, 400, "Image invalide ou trop lourde (1,5 Mo maximum)"); hit("media:" + user.id); mediaId = newId(); await store.putMedia(mediaId, img.mime, img.buf); }
    const u = await store.get("users", user.id); const { id, ...body } = u; const old = body.photo;
    body.photo = mediaId; await store.put("users", user.id, body);
    if (old && old !== mediaId) await store.delMedia(old).catch(() => {});
    return send(res, 200, { ok: true, photo: mediaId });
  }

  // ---- Direct vidéo : état de la diffusion (tous les comptes) ----
  if (m === "GET" && seg[0] === "stream" && validId(seg[1]) && !seg[2]) {
    const live = STREAMS.get(seg[1]);
    if (live && Date.now() - live.at < 60000) { live.viewers.set(user.id, Date.now()); return send(res, 200, { actif: true, id: live.id, ext: live.ext, mime: live.mime, last: live.last, base: `${R2.pub}/live/${seg[1]}/${live.id}/`, viewers: streamViewers(live) }); }
    const mt = await store.get("matches", seg[1]); const st = mt && mt.stream;
    if (!st || !st.id) return send(res, 200, { actif: false, id: "" });
    return send(res, 200, { actif: !!st.actif && !!live, coupe: !!st.actif, id: st.id, ext: st.ext, mime: st.mime, last: live ? live.last : (+st.last >= 0 ? +st.last : -1), base: `${R2.pub}/live/${seg[1]}/${st.id}/` });
  }

  // ---- QCM des joueurs : rendre ses réponses (correction faite par le serveur) ----
  if (m === "POST" && seg[0] === "qcm" && validId(seg[1]) && seg[2] === "repondre") {
    if (user.role !== "joueur") return fail(res, 403, "Les QCM sont réservés aux joueurs.");
    if (!user.playerId) return fail(res, 400, "Votre compte n'est pas encore relié à votre fiche joueur : demandez au staff.");
    const q = await store.get("qcm", seg[1]); if (!q || !q.publie) return fail(res, 404, "QCM introuvable");
    if (q.limite && String(q.limite) < new Date().toISOString().slice(0, 10)) return fail(res, 400, "La date limite de ce QCM est passée.");
    if (limited("qcm:" + user.id, 30, 60 * 60e3)) return fail(res, 429, "Trop d'envois, réessayez plus tard");
    hit("qcm:" + user.id);
    const b = await readBody(req, 8e3); const qs = q.questions || [];
    const reps = Array.isArray(b.reponses) ? b.reponses : [];
    if (reps.length !== qs.length) return fail(res, 400, "Répondez à toutes les questions.");
    const reponses = reps.map((r, i) => { const n = Math.floor(+r); return n >= 0 && n < (qs[i].choix || []).length ? n : -1; });
    if (reponses.includes(-1)) return fail(res, 400, "Répondez à toutes les questions.");
    const id = `${seg[1]}_${user.playerId}`.slice(0, 64);
    let doc = null;
    await withLock("qcmrep:" + id, async () => {
      if (await store.get("qcmrep", id)) return;
      const score = reponses.filter((r, i) => r === +qs[i].bonne).length;
      doc = { qcmId: seg[1], playerId: user.playerId, userId: user.id, reponses, score, total: qs.length, date: new Date().toISOString() };
      await store.put("qcmrep", id, doc);
    });
    if (!doc) return fail(res, 400, "Vous avez déjà répondu à ce QCM.");
    const p = await store.get("players", user.playerId);
    notify(await staffIds(), { title: `📝 QCM rendu : ${p ? p.prenom + " " + p.nom : user.nom || user.username}`, body: `${q.titre || "QCM"} · ${doc.score}/${doc.total}`, url: "/#qcm", tag: "qcm-" + seg[1] });
    return send(res, 200, { ok: true, rep: { id, ...doc }, qcm: q });
  }
  // ---- QCM : génération par l'IA (staff) ----
  if (m === "POST" && seg[0] === "qcm-ia" && !seg[1]) {
    if (!isStaff(user)) return fail(res, 403, "Réservé à la direction");
    if (!AI_KEY) return fail(res, 400, "L'IA n'est pas configurée (clé GEMINI_API_KEY sur Render).");
    if (limited("qcmia:" + user.id, 20, 60 * 60e3)) return fail(res, 429, "Trop de demandes, réessayez dans un moment");
    hit("qcmia:" + user.id);
    const b = await readBody(req, 4e3);
    const theme = clean(b.theme).slice(0, 200) || "Football", niveau = clean(b.niveau).slice(0, 60) || "joueurs amateurs", n = Math.max(3, Math.min(15, Math.floor(+b.n) || 10));
    const prompt = `Tu es un éducateur de football diplômé. Rédige en français un QCM de ${n} questions pour des joueurs d'un club de football au Mali (${niveau}).
Thème : ${theme}.
Règles :
- Questions concrètes, utiles sur le terrain, exactes (Lois du jeu IFAB actuelles pour l'arbitrage).
- 4 choix par question, une seule bonne réponse, les mauvaises réponses plausibles.
- Une explication courte (1 à 2 phrases) pour chaque question.
- Langage simple.
Réponds UNIQUEMENT avec du JSON valide, sans texte autour, de la forme :
{"titre":"...","questions":[{"q":"...","choix":["...","...","...","..."],"bonne":0,"expl":"..."}]}
"bonne" est l'indice (0 à 3) de la bonne réponse ; varie sa position.`;
    const txt = await askClaude(prompt, 4000, 90000);
    let d = null; try { const a = txt.indexOf("{"), z = txt.lastIndexOf("}"); d = JSON.parse(txt.slice(a, z + 1)); } catch (e) {}
    const out = cleanQcm(d || {});
    if (!out.questions.length) return fail(res, 502, "L'IA n'a pas donné un QCM lisible, réessayez.");
    return send(res, 200, { titre: out.titre || theme, questions: out.questions });
  }

  // ---- Jeu des supporters : pronostic et vote pour l'homme du match ----
  if (m === "POST" && (seg[0] === "pronos" || seg[0] === "votes") && validId(seg[1]) && !seg[2]) {
    if (user.role !== "fan") return fail(res, 403, "Le jeu est réservé aux supporters (comptes fans).");
    const mt = await store.get("matches", seg[1]); if (!mt) return fail(res, 404, "Match introuvable");
    if (limited("jeu:" + user.id, 60, 60 * 60e3)) return fail(res, 429, "Trop d'actions, réessayez plus tard");
    const b = await readBody(req, 2e3); hit("jeu:" + user.id);
    const id = `${seg[1]}_${user.id}`.slice(0, 64);
    if (seg[0] === "pronos") {
      if (pronoFerme(mt)) return fail(res, 400, "Les pronostics sont fermés : le match a commencé.");
      const pour = Math.floor(+b.pour), contre = Math.floor(+b.contre);
      if (!(pour >= 0 && pour <= 20 && contre >= 0 && contre <= 20)) return fail(res, 400, "Score invalide");
      await store.put("pronos", id, { matchId: seg[1], userId: user.id, pour, contre, date: new Date().toISOString() });
      return send(res, 200, { ok: true, prono: { pour, contre } });
    }
    if (!voteOuvert(mt)) return fail(res, 400, mt.fin ? "Le vote est terminé pour ce match." : "Le vote ouvre à la fin du match.");
    const el = eligibles(mt); const pid = String(b.playerId || "");
    if (!validId(pid) || (el.length && !el.includes(pid)) || !(await store.get("players", pid))) return fail(res, 400, "Joueur invalide");
    await store.put("votes", id, { matchId: seg[1], userId: user.id, playerId: pid, date: new Date().toISOString() });
    return send(res, 200, { ok: true });
  }

  // ---- Cartes : demande d'une carte par le fan ----
  if (m === "POST" && seg[0] === "cartes" && seg[1] === "demande" && user.role === "fan") {
    const b = await readBody(req, 4e3);
    if (b.annuler) {
      await withLock("cartes", async () => { const u = await store.get("users", user.id); const { id, ...body } = u; if (body.demande && body.demande.statut === "En attente") delete body.demande; await store.put("users", user.id, body); });
      return send(res, 200, { ok: true });
    }
    if (!NIVEAUX[b.niveau]) return fail(res, 400, "Choisissez une carte");
    if (limited("dem:" + user.id, 10, 60 * 60e3)) return fail(res, 429, "Trop de demandes, réessayez plus tard");
    const infos = (await store.get("settings", "adhesion")) || {}; const nv = (infos.niveaux || {})[b.niveau] || {};
    if (nv.actif === false) return fail(res, 400, "Cette carte n'est pas proposée pour le moment");
    const DEF = { fan: 5000, superfan: 10000, vip: 25000, vvip: 50000 };
    const MODES = ["Orange Money", "Moov Money", "Wave", "Espèces", "Autre"];
    const sc = (await store.get("settings", "club")) || {};
    const dem = { niveau: b.niveau, prix: nv.prix != null && nv.prix !== "" ? +nv.prix : DEF[b.niveau], mode: MODES.includes(b.mode) ? b.mode : "Espèces", reference: clean(b.reference).slice(0, 60), note: clean(b.note).slice(0, 300), saison: sc.saison || "", date: new Date().toISOString(), statut: "En attente" };
    const r = await withLock("cartes", async () => { const u = await store.get("users", user.id); const { id, ...body } = await ensureCarte({ ...u, id: user.id }); body.demande = dem; await store.put("users", user.id, body); return body; });
    hit("dem:" + user.id);
    notify(await staffIds(), { title: `🎫 Demande de carte ${NIVEAUX[dem.niveau]}`, body: `${r.nom || r.username} (${r.carteNo || ""}) · ${dem.prix} ${sc.devise || "FCFA"} · ${dem.mode}${dem.reference ? " · réf. " + dem.reference : ""}`, url: "/#supporters", tag: "dem-" + user.id });
    return send(res, 200, { ok: true, demande: dem });
  }

  // ---- Boutique : commandes (tous les comptes connectés) ----
  if (m === "POST" && seg[0] === "commandes" && !seg[1]) {
    const infos = (await store.get("settings", "boutique")) || {};
    if (infos.ouverte === false) return fail(res, 403, "La boutique est fermée pour le moment.");
    if (limited("cmd:" + user.id, 15, 60 * 60e3)) return fail(res, 429, "Trop de commandes en peu de temps, réessayez plus tard.");
    const b = await readBody(req, 2e4);
    const items = Array.isArray(b.items) ? b.items.slice(0, 30) : [];
    if (!items.length) return fail(res, 400, "Votre panier est vide");
    const telephone = clean(b.telephone).slice(0, 30) || user.telephone || "";
    if (!/\d{6,}/.test(telephone.replace(/\D/g, ""))) return fail(res, 400, "Indiquez un numéro de téléphone pour que le club vous contacte");
    const livraison = b.livraison === "livraison" ? "livraison" : "retrait";
    const adresse = clean(b.adresse).slice(0, 200);
    if (livraison === "livraison" && adresse.length < 3) return fail(res, 400, "Indiquez l'adresse de livraison");
    let result;
    try {
      result = await withLock("boutique", async () => {
        const lignes = []; const maj = {};
        for (const it of items) {
          if (!it || !validId(it.articleId)) throw new Error("Article invalide");
          const a = maj[it.articleId] || (await store.get("boutique", it.articleId));
          if (!a || a.actif === false) throw new Error("Un article de votre panier n'est plus disponible");
          const qte = Math.max(1, Math.min(50, Math.floor(+it.qte || 1)));
          const tailles = String(a.tailles || "").split(",").map(x => x.trim()).filter(Boolean);
          const taille = clean(it.taille).slice(0, 20);
          if (tailles.length && !tailles.includes(taille)) throw new Error(`Choisissez une taille pour « ${a.nom} »`);
          if (a.stock !== "" && a.stock != null && !isNaN(+a.stock)) {
            if (+a.stock < qte) throw new Error(+a.stock > 0 ? `Il ne reste que ${+a.stock} « ${a.nom} » en stock` : `« ${a.nom} » est en rupture de stock`);
            a.stock = +a.stock - qte; maj[it.articleId] = a;
          }
          lignes.push({ articleId: it.articleId, nom: String(a.nom || "").slice(0, 100), taille, qte, prix: +a.prix || 0 });
        }
        for (const [id, a] of Object.entries(maj)) { const { id: _, ...body } = a; await store.put("boutique", id, body); }
        const all = await store.all("commandes");
        const numero = "CMD-" + String(all.reduce((mx, c) => Math.max(mx, +(String(c.numero || "").replace(/\D/g, "")) || 0), 0) + 1).padStart(4, "0");
        const now = new Date().toISOString();
        const cmd = { numero, userId: user.id, nom: clean(b.nom).slice(0, 80) || user.nom || user.username, telephone, role: user.role, lignes, total: lignes.reduce((t, l) => t + l.prix * l.qte, 0), livraison, adresse, note: clean(b.note).slice(0, 500), statut: "Nouvelle", paye: false, modePaiement: "", date: now, updatedAt: now, historique: [{ date: now, statut: "Nouvelle" }] };
        const id = newId(); await store.put("commandes", id, cmd); return { ...cmd, id };
      });
    } catch (e) { return fail(res, 400, e.message || "Commande impossible"); }
    hit("cmd:" + user.id);
    const s2 = (await store.get("settings", "club")) || {};
    notify(await staffIds(), { title: `🛍️ Nouvelle commande ${result.numero}`, body: `${result.nom} · ${result.lignes.map(l => l.qte + "× " + l.nom).join(", ").slice(0, 100)} · ${result.total} ${s2.devise || "FCFA"}`, url: "/#boutique", tag: "cmd-" + result.id });
    return send(res, 200, { commande: result });
  }
  if (m === "POST" && seg[0] === "commandes" && validId(seg[1]) && seg[2] === "annuler" && !staff) {
    const r = await withLock("boutique", async () => {
      const c = await store.get("commandes", seg[1]);
      if (!c || c.userId !== user.id) return "Commande introuvable";
      if (c.statut !== "Nouvelle" || c.paye) return "Cette commande est déjà en préparation : contactez le club pour l'annuler.";
      await rendreStock(c);
      const { id, ...body } = c; const now = new Date().toISOString();
      Object.assign(body, { statut: "Annulée", stockRendu: true, updatedAt: now, historique: [...(body.historique || []), { date: now, statut: "Annulée", par: "client" }] });
      await store.put("commandes", seg[1], body); return "";
    });
    if (r) return fail(res, 400, r);
    notify(await staffIds(), { title: "🛍️ Commande annulée par le client", body: user.nom || user.username, url: "/#boutique" });
    return send(res, 200, { ok: true });
  }
  if (!staff) return fail(res, 403, "Accès réservé à la direction du club");

  // Messagerie : la direction écrit à un joueur / marque comme lu
  if (seg[0] === "messages" && validId(seg[1]) && seg[1] !== "moi") {
    const target = await store.get("users", seg[1]);
    if (!target || target.role !== "joueur") return fail(res, 404, "Ce joueur n'a pas de compte d'accès");
    if (m === "POST" && !seg[2]) {
      const b = await readBody(req, 2e4);
      const text = String(b.texte || "").trim().slice(0, 2000);
      if (!text) return fail(res, 400, "Message vide");
      const f = await withLock("fil:" + target.id, async () => {
        const f = await fil(target.id); const now = new Date().toISOString();
        f.messages = [...(f.messages || []), { id: newId(), de: "staff", auteurId: user.id, auteur: user.nom || user.username, texte: text, date: now }].slice(-MAX_MESSAGES);
        f.dernier = now; f.readStaff = now; f.playerId = target.playerId || "";
        const { id, ...body } = f; await store.put("fils", target.id, body); return { ...body, id: target.id };
      });
      notify([target.id], { title: `💬 ${user.nom || "La direction"} (AFM)`, body: text.slice(0, 140), url: "/#messages", tag: "msg" });
      return send(res, 200, { fil: f });
    }
    if (m === "POST" && seg[2] === "lu") {
      await withLock("fil:" + target.id, async () => { const f = await store.get("fils", target.id); if (!f) return; const { id, ...body } = f; body.readStaff = new Date().toISOString(); await store.put("fils", target.id, body); });
      return send(res, 200, { ok: true });
    }
  }

  // Boîte à idées : la direction classe ou supprime
  if (seg[0] === "suggestions" && validId(seg[1])) {
    const s = await store.get("suggestions", seg[1]);
    if (!s) return fail(res, 404, "Suggestion introuvable");
    if (m === "PUT") {
      const b = await readBody(req);
      const statuts = ["Nouvelle", "Lue", "Retenue", "Archivée"];
      if (!statuts.includes(b.statut)) return fail(res, 400, "Statut invalide");
      const { id, ...body } = s; body.statut = b.statut;
      await store.put("suggestions", seg[1], body);
      return send(res, 200, { ok: true });
    }
    if (m === "DELETE") { await store.del("suggestions", seg[1]); return send(res, 200, { ok: true }); }
  }


  // Cartes de supporter : adhésion (membre officiel) et informations
  if (m === "PUT" && seg[0] === "adhesion-infos") {
    const b = await readBody(req, 2e4);
    const nv = b.niveaux && typeof b.niveaux === "object" ? b.niveaux : {};
    const infos = { comment: clean(b.comment).slice(0, 600), niveaux: {} };
    for (const k of Object.keys(NIVEAUX)) { const x = nv[k] || {}; infos.niveaux[k] = { prix: Math.max(0, Math.round(+x.prix || 0)), avantages: clean(x.avantages).slice(0, 600), actif: x.actif !== false }; }
    await store.put("settings", "adhesion", infos);
    return send(res, 200, { ok: true, infos });
  }
  if (m === "PUT" && seg[0] === "cartes" && validId(seg[1]) && seg[2] === "photo") {
    const b = await readBody(req, 2.2e6);
    const img = b.data ? decodeImage(b.data) : null; if (b.data && !img) return fail(res, 400, "Image invalide ou trop lourde (1,5 Mo maximum)");
    let mediaId = ""; if (img) { mediaId = newId(); await store.putMedia(mediaId, img.mime, img.buf); }
    const r = await withLock("cartes", async () => { const u = await store.get("users", seg[1]); if (!u || u.role !== "fan") return null; const { id, ...body } = u; const old = body.photo; body.photo = mediaId; await store.put("users", seg[1], body); if (old && old !== mediaId) await store.delMedia(old).catch(() => {}); return { ...body, id: seg[1] }; });
    if (!r) return fail(res, 404, "Supporter introuvable");
    return send(res, 200, { ok: true, carte: carteOut(r) });
  }
  if (m === "POST" && seg[0] === "cartes" && validId(seg[1]) && seg[2] === "refuser") {
    const b = await readBody(req, 4e3);
    const r = await withLock("cartes", async () => { const u = await store.get("users", seg[1]); if (!u || !u.demande) return null; const { id, ...body } = u; body.demande = { ...body.demande, statut: "Refusée", motif: clean(b.motif).slice(0, 300), traiteLe: new Date().toISOString() }; await store.put("users", seg[1], body); return { ...body, id: seg[1] }; });
    if (!r) return fail(res, 404, "Demande introuvable");
    notify([r.id], { title: "🎫 Votre demande de carte", body: `Votre demande n'a pas pu être validée${r.demande.motif ? " : " + r.demande.motif : ""}. Contactez le club.`, url: "/#carte" });
    return send(res, 200, { ok: true, carte: carteOut(r) });
  }
  if (m === "PUT" && seg[0] === "cartes" && validId(seg[1])) {
    const b = await readBody(req, 4e3);
    const r = await withLock("cartes", async () => {
      const u = await store.get("users", seg[1]); if (!u || u.role !== "fan") return null;
      const { id, ...body } = u; const now = new Date().toISOString();
      if (body.membre && body.membre.financeId) { await store.del("finances", body.membre.financeId).catch(() => {}); }
      if (!b.membre) { body.membre = null; }
      else {
        const sc = (await store.get("settings", "club")) || {};
        const MODES = ["Espèces", "Orange Money", "Moov Money", "Wave", "Virement", "Autre", "Gratuit"];
        const membre = { niveau: NIVEAUX[b.membre.niveau] ? b.membre.niveau : "fan", saison: clean(b.membre.saison).slice(0, 20) || sc.saison || "", montant: Math.max(0, +b.membre.montant || 0), mode: MODES.includes(b.membre.mode) ? b.membre.mode : "Espèces", date: now.slice(0, 10), par: user.nom || user.username };
        if (membre.montant > 0) { const fid = newId(); await store.put("finances", fid, { date: membre.date, type: "recette", categorie: "Adhésion", montant: membre.montant, libelle: `Carte ${NIVEAUX[membre.niveau]} ${membre.saison} – ${body.nom || body.username} (${body.carteNo || ""}, ${membre.mode})`, playerId: "", createdAt: now, updatedAt: now }); membre.financeId = fid; }
        body.membre = membre;
        if (body.demande) delete body.demande;
      }
      await store.put("users", seg[1], body); return { ...body, id: seg[1] };
    });
    if (!r) return fail(res, 404, "Supporter introuvable");
    if (r.membre) notify([r.id], { title: `⭐ Vous avez la carte ${NIVEAUX[r.membre.niveau] || "VIP"} !`, body: `Votre carte ${r.carteNo || ""} est maintenant une carte ${NIVEAUX[r.membre.niveau] || "VIP"} (saison ${r.membre.saison}). Merci pour votre soutien 💙`, url: "/#carte" });
    return send(res, 200, { ok: true, carte: carteOut(r) });
  }

  // Boutique : informations (paiement, retrait) et suivi des commandes
  if (m === "PUT" && seg[0] === "boutique-infos") {
    const b = await readBody(req, 2e4);
    const infos = { ouverte: b.ouverte !== false, paiement: clean(b.paiement).slice(0, 600), retrait: clean(b.retrait).slice(0, 400), livraison: clean(b.livraison).slice(0, 400) };
    await store.put("settings", "boutique", infos);
    return send(res, 200, { ok: true, infos });
  }
  if (seg[0] === "commandes" && validId(seg[1]) && !seg[2]) {
    if (m === "PUT") {
      const b = await readBody(req, 2e4);
      const STATUTS = ["Nouvelle", "Confirmée", "Prête", "Livrée", "Annulée"];
      const MODES = ["", "Espèces", "Orange Money", "Moov Money", "Wave", "Virement", "Autre"];
      if (b.statut !== undefined && !STATUTS.includes(b.statut)) return fail(res, 400, "Statut invalide");
      if (b.modePaiement !== undefined && !MODES.includes(b.modePaiement)) return fail(res, 400, "Mode de paiement invalide");
      const r = await withLock("boutique", async () => {
        const c = await store.get("commandes", seg[1]);
        if (!c) return null;
        const { id, ...body } = c; const now = new Date().toISOString(); const avant = { statut: c.statut, paye: !!c.paye };
        if (b.statut !== undefined) body.statut = b.statut;
        if (b.paye !== undefined) body.paye = !!b.paye;
        if (b.modePaiement !== undefined) body.modePaiement = b.modePaiement;
        if (b.noteStaff !== undefined) body.noteStaff = clean(b.noteStaff).slice(0, 500);
        if (body.statut === "Annulée" && avant.statut !== "Annulée") { await rendreStock(c); body.stockRendu = true; body.paye = false; }
        if (avant.statut === "Annulée" && body.statut !== "Annulée") return "Une commande annulée ne peut pas être réactivée : le client doit repasser commande.";
        // Paiement → recette dans les finances (et retrait si le paiement est annulé)
        const s = (await store.get("settings", "club")) || {};
        if (body.paye && !avant.paye && !body.financeId) {
          const fid = newId();
          await store.put("finances", fid, { date: now.slice(0, 10), type: "recette", categorie: "Boutique", montant: +body.total || 0, libelle: `Boutique ${body.numero} – ${body.nom}${body.modePaiement ? " (" + body.modePaiement + ")" : ""}`, playerId: "", createdAt: now, updatedAt: now });
          body.financeId = fid;
        }
        if (!body.paye && body.financeId) { await store.del("finances", body.financeId); delete body.financeId; }
        if (body.statut !== avant.statut || body.paye !== avant.paye) body.historique = [...(body.historique || []), { date: now, statut: body.statut, paye: body.paye, par: user.nom || user.username }].slice(-30);
        body.updatedAt = now;
        await store.put("commandes", seg[1], body);
        return { avant, apres: body, devise: s.devise || "FCFA" };
      });
      if (r === null) return fail(res, 404, "Commande introuvable");
      if (typeof r === "string") return fail(res, 400, r);
      const { avant, apres } = r;
      const msg = apres.statut !== avant.statut ? { "Confirmée": "est confirmée ✅", "Prête": apres.livraison === "livraison" ? "est prête, elle part en livraison 🚚" : "est prête : vous pouvez venir la récupérer 🎉", "Livrée": "a été livrée. Merci pour votre soutien 💙", "Annulée": "a été annulée", "Nouvelle": "" }[apres.statut] : (apres.paye && !avant.paye ? "est payée : paiement bien reçu ✅" : "");
      if (msg) notify([apres.userId], { title: `🛍️ Votre commande ${apres.numero}`, body: `Votre commande ${msg}`, url: "/#boutique", tag: "cmd-" + seg[1] });
      return send(res, 200, { ok: true, commande: { ...apres, id: seg[1] } });
    }
    if (m === "DELETE") {
      const ok = await withLock("boutique", async () => {
        const c = await store.get("commandes", seg[1]); if (!c) return false;
        if (c.statut !== "Annulée" && c.statut !== "Livrée") await rendreStock(c);
        await store.del("commandes", seg[1]); return true;
      });
      return ok ? send(res, 200, { ok: true }) : fail(res, 404, "Commande introuvable");
    }
  }
  // Direct vidéo filmé dans l'application (direction)
  if (m === "POST" && seg[0] === "stream" && validId(seg[1]) && seg[2]) {
    if (!R2.ok) return fail(res, 400, "Le stockage vidéo (Cloudflare R2) n'est pas configuré sur Render.");
    const mid = seg[1], b = await readBody(req, 4e3);
    if (seg[2] === "start") {
      const mime = String(b.mime || ""); const ext = /mp4/i.test(mime) ? "mp4" : "webm";
      const id = newId(); const now = new Date().toISOString();
      const mt = await withLock("matches:" + mid, async () => { const cur = await store.get("matches", mid); if (!cur) return null; const { id: _, ...body } = cur; if (body.stream && body.stream.id && body.stream.id !== id && body.stream.actif) { /* une diffusion précédente est remplacée */ } body.stream = { id, ext, mime: mime.slice(0, 80), actif: true, debut: now, last: -1, par: user.nom || user.username }; await store.put("matches", mid, body); return body; });
      if (!mt) return fail(res, 404, "Match introuvable");
      STREAMS.set(mid, { id, ext, mime: mime.slice(0, 80), last: -1, at: Date.now(), viewers: new Map() });
      const s2 = (await store.get("settings", "club")) || {};
      notify(await usersWhere(() => true), { title: `🎥 ${s2.nom || "AFM"} – ${mt.adversaire} en direct !`, body: "Le match est filmé en direct dans l'application : venez le regarder.", url: "/#accueil", tag: "match-" + mid + "-stream" });
      return send(res, 200, { id, ext, urls: streamUrls(mid, id, ext, 0, 40) });
    }
    const live = STREAMS.get(mid);
    if (seg[2] === "urls") {
      if (!validId(b.id)) return fail(res, 400, "Diffusion inconnue");
      const ext = live && live.id === b.id ? live.ext : (/mp4/i.test(String(b.mime || "")) ? "mp4" : "webm");
      const from = Math.max(0, Math.floor(+b.from || 0)), count = Math.max(1, Math.min(60, Math.floor(+b.count || 30)));
      return send(res, 200, { urls: streamUrls(mid, b.id, ext, from, count) });
    }
    if (seg[2] === "ok") {
      if (!validId(b.id)) return fail(res, 400, "Diffusion inconnue");
      let st = live;
      if (STREAMS_FINIS.has(b.id)) { await withLock("matches:" + mid, async () => { const cur = await store.get("matches", mid); if (!cur || !cur.stream || cur.stream.id !== b.id) return; const { id: _, ...body } = cur; if ((+body.stream.last || -1) < Math.floor(+b.n || 0)) { body.stream = { ...body.stream, last: Math.floor(+b.n || 0) }; await store.put("matches", mid, body); } }); return send(res, 200, { ok: true, viewers: 0 }); }
      if (!st || st.id !== b.id) { st = { id: b.id, ext: /mp4/i.test(String(b.mime || "")) ? "mp4" : "webm", mime: String(b.mime || "").slice(0, 80), last: -1, at: Date.now(), viewers: new Map() }; STREAMS.set(mid, st); }
      st.last = Math.max(st.last, Math.floor(+b.n || 0)); st.at = Date.now();
      return send(res, 200, { ok: true, viewers: streamViewers(st) });
    }
    if (seg[2] === "stop") {
      const last = Math.max(live ? live.last : -1, Math.floor(+b.last || -1));
      if (validId(b.id)) STREAMS_FINIS.add(b.id);
      await withLock("matches:" + mid, async () => { const cur = await store.get("matches", mid); if (!cur || !cur.stream) return; const { id: _, ...body } = cur; body.stream = { ...body.stream, actif: false, last: Math.max(+body.stream.last || -1, last), finDiffusion: new Date().toISOString() }; await store.put("matches", mid, body); });
      STREAMS.delete(mid);
      return send(res, 200, { ok: true });
    }
    if (seg[2] === "delete") {
      const cur = await store.get("matches", mid); if (!cur || !cur.stream) return send(res, 200, { ok: true });
      const st = { ...cur.stream, last: Math.max(+cur.stream.last || 0, live ? live.last : 0) };
      await withLock("matches:" + mid, async () => { const c2 = await store.get("matches", mid); if (!c2) return; const { id: _, ...body } = c2; delete body.stream; await store.put("matches", mid, body); });
      STREAMS.delete(mid);
      streamDeleteAll(mid, st).catch(e => console.error("Suppression du direct :", e.message));
      return send(res, 200, { ok: true });
    }
    return fail(res, 404, "Action inconnue");
  }

  // Vidéos des joueurs : lien d'envoi direct vers Cloudflare R2
  if (m === "POST" && seg[0] === "videos" && seg[1] === "upload") {
    if (!R2.ok) return fail(res, 503, "Le stockage vidéo n'est pas configuré (variables R2_… sur Render).");
    if (limited("vid:" + user.id, 40, 60 * 60e3)) return fail(res, 429, "Trop d'envois, réessayez dans une heure");
    const b = await readBody(req, 4e3);
    if (!b.galerie && (!validId(b.playerId) || !(await store.get("players", b.playerId)))) return fail(res, 400, "Joueur introuvable");
    const mime = String(b.mime || "");
    const ext = { "video/mp4": "mp4", "video/quicktime": "mov", "video/webm": "webm", "video/3gpp": "3gp", "video/x-matroska": "mkv" }[mime];
    if (!ext) return fail(res, 400, "Format non pris en charge : utilisez une vidéo MP4 (ou MOV / WebM).");
    if (!(+b.size > 0) || +b.size > VIDEO_MAX) return fail(res, 400, "Vidéo trop lourde : 300 Mo maximum. Raccourcissez-la ou compressez-la.");
    const key = b.galerie ? `galerie/${newId()}.${ext}` : `joueurs/${b.playerId}/${newId()}.${ext}`;
    return send(res, 200, { upload: r2Presign("PUT", key, 3600), url: `${R2.pub}/${key}`, key });
  }
  if (m === "POST" && seg[0] === "videos" && seg[1] === "delete") {
    const b = await readBody(req, 4e3); const key = String(b.key || "");
    if (!/^(joueurs\/[A-Za-z0-9_-]+|galerie)\/[A-Za-z0-9_-]+\.(mp4|mov|webm|3gp|mkv)$/.test(key)) return fail(res, 400, "Vidéo invalide");
    try { await r2Delete(key); } catch (e) { console.error("R2 suppression :", e.message); return fail(res, 502, "Suppression impossible pour le moment, réessayez."); }
    return send(res, 200, { ok: true });
  }

  // IA : création d'une séance d'entraînement (ou d'un exercice) avec schémas tactiques
  if (m === "POST" && seg[0] === "ia" && seg[1] === "seance") {
    if (!AI_KEY) return fail(res, 503, "L'IA n'est pas encore activée : ajoutez la variable GEMINI_API_KEY (gratuite) ou ANTHROPIC_API_KEY sur Render.");
    if (limited("ia-s:" + user.id, 20, 60 * 60e3)) return fail(res, 429, "Limite d'utilisation de l'IA atteinte pour l'heure, réessayez plus tard");
    const b = await readBody(req, 3e4);
    const t = (v, n = 300) => String(v ?? "").replace(/[\r\n]+/g, " ").trim().slice(0, n);
    const un = b.mode === "exercice";
    hit("ia-s:" + user.id);
    const prompt = `Tu es un entraîneur de football diplômé (licence CAF/UEFA), spécialiste de la formation des jeunes, au service du club AFM (Afrique Football Management, club de formation à Bamako, Mali). Tu conçois des ${un ? "exercices" : "séances"} d'entraînement concrets, réalistes et adaptés au niveau, en français simple.

DEMANDE DU COACH
- Objectif : ${t(b.objectif) || "à définir selon la catégorie"}
- Catégorie : ${t(b.categorie, 40) || "Seniors"} · Niveau : ${t(b.niveau, 40) || "intermédiaire"}
- ${un ? `Partie de séance : ${t(b.partie, 40) || "Partie principale"} · Durée de l'exercice : ${Number(b.duree) || 20} min` : `Durée totale : ${Number(b.duree) || 90} min`}
- Nombre de joueurs disponibles : ${t(b.joueurs, 40) || "18"} (dont gardiens : ${t(b.gardiens, 10) || "2"})
- Matériel disponible : ${t(b.materiel) || "plots, ballons, chasubles, mini-buts"}
${b.consigne ? `- Précisions du coach : ${t(b.consigne, 500)}` : ""}
${b.existants ? `- Exercices déjà prévus dans la séance (à ne pas répéter) : ${t(b.existants, 600)}` : ""}

SCHÉMAS : pour chaque exercice, dessine un schéma tactique avec des coordonnées en mètres.
- "terrain" : "entier" (105 x 68, x de 0 à 105, y de 0 à 68), "demi" (52.5 x 68 ; le but attaqué est à droite en x=52.5, y=34 ; la ligne médiane est en x=0) ou "zone" (40 x 30, pour les petits espaces, rondos, ateliers).
- "items" : éléments placés. Types :
  - "j" joueur AFM, "a" adversaire, "g" gardien : {"t":"j","x":..,"y":..,"n":"1"} (n = numéro court, 1 à 2 caractères)
  - "plot" : {"t":"plot","x":..,"y":..} ; "ballon" : {"t":"ballon","x":..,"y":..} ; "but" (mini-but) : {"t":"but","x":..,"y":..}
  - flèches : "course" (déplacement sans ballon), "conduite" (déplacement avec ballon), "passe", "tir" : {"t":"passe","x":..,"y":..,"x2":..,"y2":..,"e":1}
    "e" = numéro d'étape de l'animation (1, 2, 3…) : les flèches de même étape se jouent en même temps, puis l'étape suivante. Une passe part du joueur qui a le ballon (le ballon est posé à ses pieds au départ, décalé de 1 m). Une course ou une conduite part exactement de la position d'un joueur.
  - "zone" : rectangle {"t":"zone","x":..,"y":..,"x2":..,"y2":..} ; "texte" : {"t":"texte","x":..,"y":..,"n":"Zone 1"} (court)
- Reste dans les limites du terrain, espace les joueurs d'au moins 3 m, 6 à 22 éléments par schéma, 2 à 6 étapes de flèches cohérentes (enchaînement logique de l'action).

Réponds UNIQUEMENT avec un objet JSON valide, sans texte autour :
${un ? `{"exercice": EXERCICE}` : `{"objectif":"objectif de la séance en une phrase","materiel":"matériel total","exercices":[EXERCICE, ...]}`}
avec EXERCICE = {"partie":"Échauffement|Partie principale|Jeu / match|Retour au calme","titre":"…","duree":15,"joueurs":"ex. 10 (5 contre 5)","espace":"ex. 30 x 20 m","materiel":"…","objectif":"…","description":"organisation et déroulement en 2 à 4 phrases","consignes":"3 à 5 consignes, une par ligne","variantes":"1 ou 2 progressions","schema":{"terrain":"…","items":[…]}}
${un ? "" : `La séance contient 4 à 6 exercices dans l'ordre : un échauffement avec ballon, 1 à 3 exercices de partie principale progressifs vers l'objectif, un jeu / match à thème, un retour au calme court. La somme des durées est d'environ ${Number(b.duree) || 90} minutes.`}`;
    const txt = await askClaude(prompt, un ? 2500 : 9000, 120000);
    const mj = txt.match(/\{[\s\S]*\}/);
    let out; try { out = JSON.parse(mj ? mj[0] : txt); } catch { return fail(res, 502, "L'IA a renvoyé une réponse illisible, réessayez."); }
    const TER = { entier: [105, 68], demi: [52.5, 68], zone: [40, 30] };
    const PARTS = ["Échauffement", "Partie principale", "Jeu / match", "Retour au calme"];
    const TYPES = ["j", "a", "g", "plot", "ballon", "but", "course", "passe", "conduite", "tir", "zone", "texte"];
    const num = (v, max) => Math.round(Math.max(0, Math.min(max, Number(v) || 0)) * 10) / 10;
    const cleanEx = e => {
      if (!isObj(e)) return null;
      const sc = isObj(e.schema) ? e.schema : {}; const ter = TER[sc.terrain] ? sc.terrain : "demi"; const [W, H] = TER[ter];
      const items = (Array.isArray(sc.items) ? sc.items : []).filter(i => isObj(i) && TYPES.includes(i.t)).slice(0, 40).map(i => {
        const o = { id: newId(), t: i.t, x: num(i.x, W), y: num(i.y, H) };
        if (["course", "passe", "conduite", "tir", "zone"].includes(i.t)) { o.x2 = num(i.x2, W); o.y2 = num(i.y2, H); }
        if (["course", "passe", "conduite", "tir"].includes(i.t)) o.e = Math.max(1, Math.min(20, Math.round(Number(i.e) || 1)));
        if (["j", "a", "g", "texte"].includes(i.t) && i.n != null) o.n = String(i.n).slice(0, i.t === "texte" ? 30 : 3);
        return o;
      });
      const c = (v, n) => String(v ?? "").trim().slice(0, n);
      return { id: newId(), partie: PARTS.includes(e.partie) ? e.partie : "Partie principale", titre: c(e.titre, 80), duree: Math.max(0, Math.min(120, Math.round(Number(e.duree) || 0))), joueurs: c(e.joueurs, 40), espace: c(e.espace, 40), materiel: c(e.materiel, 120), objectif: c(e.objectif, 400), description: c(e.description, 1200), consignes: c(e.consignes, 1200), variantes: c(e.variantes, 600), schema: { terrain: ter, items }, ia: true };
    };
    if (un) { const ex = cleanEx(out.exercice || out); if (!ex) return fail(res, 502, "L'IA n'a pas proposé d'exercice, réessayez."); return send(res, 200, { exercice: ex }); }
    const exs = (Array.isArray(out.exercices) ? out.exercices : []).slice(0, 8).map(cleanEx).filter(Boolean);
    if (!exs.length) return fail(res, 502, "L'IA n'a pas proposé de séance, réessayez.");
    return send(res, 200, { objectif: String(out.objectif || "").slice(0, 300), materiel: String(out.materiel || "").slice(0, 300), exercices: exs });
  }

  // IA : rédaction automatique de la fiche « talent » d'un joueur (FR + EN)
  if (m === "POST" && seg[0] === "ia" && seg[1] === "fiche") {
    if (!AI_KEY) return fail(res, 503, "L'IA n'est pas encore activée : ajoutez la variable GEMINI_API_KEY (gratuite) ou ANTHROPIC_API_KEY sur Render.");
    if (limited("ia:" + user.id, 40, 60 * 60e3)) return fail(res, 429, "Limite d'utilisation de l'IA atteinte pour l'heure, réessayez plus tard");
    const b = await readBody(req, 2e4);
    const saved = validId(b.playerId) ? await store.get("players", b.playerId) : null;
    const p = { ...(saved || {}), ...(b.joueur && typeof b.joueur === "object" ? b.joueur : {}) };
    if (!p.prenom && !p.nom) return fail(res, 400, "Indiquez au moins le nom du joueur");
    const s = (await store.get("settings", "club")) || {};
    const t = v => String(v ?? "").replace(/[\r\n]+/g, " ").slice(0, 300);
    const st = saved ? playerStats(saved.id, await store.all("matches")) : null;
    const evs = saved ? (await store.all("evaluations")).filter(e => e.playerId === saved.id).sort((x, y) => String(x.date).localeCompare(String(y.date))) : [];
    const evTxt = evs.slice(-3).map(e => `${t(e.date)} : ${EVAL_CRIT.map(([k, l]) => `${l} ${(e.notes || {})[k] || "?"}/10`).join(", ")}${e.commentaire ? ` — commentaire du coach : « ${t(e.commentaire)} »` : ""}`).join("\n");
    hit("ia:" + user.id);
    const prompt = `Tu es le responsable du recrutement du club de football ${t(s.nom || "AFM")} (Afrique Football Management), club de formation de jeunes joueurs fondé en 2021 à Bamako, Mali.
Rédige la PRÉSENTATION de ce joueur pour sa fiche publique destinée aux recruteurs, agents et clubs (au Mali, en Afrique et en Europe).
Données (n'utilise QUE ces données, n'invente rien : ni titre, ni sélection nationale, ni club, ni chiffre) :
- Nom : ${t(p.prenom)} ${t(p.nom)}
- Poste : ${t(p.poste) || "non précisé"}${p.postesSec ? ` ; autres postes : ${t(p.postesSec)}` : ""}
- Âge : ${ageOf(p.naissance) || "non précisé"} ans ; nationalité : ${t(p.nationalite) || "non précisée"}
- Taille : ${t(p.taille) || "?"} cm ; poids : ${t(p.poids) || "?"} kg ; pied fort : ${t(p.piedFort) || "non précisé"}
${st ? `- Statistiques de la saison au club : ${st.matchs} matchs, ${st.titulaire} titularisations, ${st.minutes} minutes, ${st.buts} buts, ${st.passes} passes décisives, ${st.jaunes} cartons jaunes, ${st.rouges} rouges` : ""}
${evTxt ? `- Évaluations du staff (notes sur 10) :\n${evTxt}` : ""}
${p.notesIA ? `- Précisions du coach : ${t(p.notesIA)}` : ""}
${p.bio ? `- Ancienne présentation à améliorer : ${t(p.bio)}` : ""}
Style : professionnel, positif mais crédible, phrases courtes, 70 à 120 mots, à la 3e personne. Mets en avant le profil, les qualités et la marge de progression. Pas d'emojis, pas de superlatifs exagérés. Ne mentionne pas les cartons.
Réponds UNIQUEMENT avec un objet JSON valide, sans texte autour, de la forme :
{"bio":"présentation en français","bioEn":"the same presentation in natural English","pointsForts":"3 à 5 points forts séparés par des virgules"}`;
    const txt = await askClaude(prompt, 1500, 60000);
    const mj = txt.match(/\{[\s\S]*\}/); let d;
    try { d = JSON.parse(mj ? mj[0] : txt); } catch (e) { return fail(res, 502, "Réponse de l'IA illisible, réessayez"); }
    const c = (v, n) => String(v || "").replace(/\s+\n/g, "\n").trim().slice(0, n);
    return send(res, 200, { bio: c(d.bio, 1500), bioEn: c(d.bioEn, 1500), pointsForts: c(d.pointsForts, 300) });
  }

  // IA : textes d'une affiche de match
  if (m === "POST" && seg[0] === "ia" && seg[1] === "affiche") {
    if (!AI_KEY) return fail(res, 503, "L'IA n'est pas encore activée : ajoutez la variable GEMINI_API_KEY (gratuite) ou ANTHROPIC_API_KEY sur Render.");
    if (limited("ia:" + user.id, 40, 60 * 60e3)) return fail(res, 429, "Limite d'utilisation de l'IA atteinte pour l'heure, réessayez plus tard");
    const b = await readBody(req, 2e4);
    const s = (await store.get("settings", "club")) || {};
    const pres = await getPresentation();
    const t = v => String(v ?? "").replace(/[\r\n]+/g, " ").slice(0, 200);
    const tons = { motivant: "motivant et fier", festif: "festif et populaire", officiel: "sobre et officiel", choc: "percutant, ambiance grand match" };
    const resultat = b.butsPour !== "" && b.butsPour != null && b.butsContre !== "" && b.butsContre != null;
    hit("ia:" + user.id);
    const prompt = `Tu es le community manager du club de football ${t(s.nom || "AFM")} (Afrique Football Management), club de formation fondé en 2021 à Bamako, Mali${pres.slogan ? `, slogan « ${t(pres.slogan)} »` : ""}. Les supporters sont maliens : écris en français simple et chaleureux, tu peux glisser une touche malienne avec mesure.
Rédige les textes d'une AFFICHE ${resultat ? "de RÉSULTAT" : "d'annonce"} pour ce match :
- Adversaire : ${t(b.adversaire)}
- Compétition : ${t(b.competition) || "Match"}
- Date : ${t(b.date)}${b.heure ? " à " + t(b.heure) : ""}
- Lieu : ${t(b.lieu)}${b.stade ? " (" + t(b.stade) + ")" : ""}
${resultat ? `- Score final : ${t(s.nom || "AFM")} ${t(b.butsPour)} - ${t(b.butsContre)} ${t(b.adversaire)}${b.buteurs ? ` (buteurs : ${t(b.buteurs)})` : ""}` : ""}
${b.joueur ? `- Joueur mis en avant sur l'affiche : ${t(b.joueur)}` : ""}
${b.consigne ? `- Consigne de la direction : ${t(b.consigne)}` : ""}
Ton souhaité : ${tons[b.ton] || tons.motivant}.
Réponds UNIQUEMENT avec un objet JSON valide, sans texte autour, de la forme :
{"accroche":"titre principal de l'affiche, 2 à 5 mots, percutant","sousTitre":"une phrase courte de 4 à 9 mots","legende":"publication pour Facebook/WhatsApp de 2 à 4 phrases avec 2 ou 3 emojis, rappelant les infos pratiques, puis 3 à 5 hashtags dont #AFM"}
N'invente aucune information (pas de prix, de sponsor ou de joueur non mentionnés).`;
    const txt = await askClaude(prompt);
    const mjson = txt.match(/\{[\s\S]*\}/);
    let out; try { out = JSON.parse(mjson ? mjson[0] : txt); } catch { return fail(res, 502, "L'IA a renvoyé une réponse illisible, réessayez."); }
    const cut = (v, n) => String(v || "").trim().slice(0, n);
    return send(res, 200, { accroche: cut(out.accroche, 60), sousTitre: cut(out.sousTitre, 100), legende: cut(out.legende, 1500) });
  }

  // Présentation du club
  if (m === "PUT" && seg[0] === "presentation") {
    const b = await readBody(req, 2e5);
    if (!isObj(b)) return fail(res, 400, "Format invalide");
    const old = await getPresentation();
    const p = cleanPresentation(b);
    await store.put("presentation", "club", p);
    for (const k of PRES_PHOTOS) if (old[k] && old[k] !== p[k]) await store.delMedia(old[k]).catch(() => {});
    return send(res, 200, { ok: true, presentation: p });
  }

  // Envoi d'une image (déjà compressée par l'application)
  if (m === "POST" && seg[0] === "media") {
    const ip = clientIp(req);
    if (limited("media:" + user.id, 120, 60 * 60e3)) return fail(res, 429, "Trop d'images envoyées, réessayez plus tard");
    const b = await readBody(req, 2.2e6);
    const img = decodeImage(b.data);
    if (!img) return fail(res, 400, "Image invalide ou trop lourde (1,5 Mo maximum)");
    hit("media:" + user.id); void ip;
    const id = newId();
    await store.putMedia(id, img.mime, img.buf);
    return send(res, 200, { id });
  }

  // Données du club : /api/data/:collection/:id
  if (seg[0] === "data" && DATA_COLS.includes(seg[1]) && validId(seg[2])) {
    if (ADMIN_ONLY_COLS.includes(seg[1]) && !admin) return fail(res, 403, "Réservé à l'administrateur");
    const old = await store.get(seg[1], seg[2]);
    if (m === "PUT") {
      const b = await readBody(req);
      if (!isObj(b)) return fail(res, 400, "Format invalide");
      const { id, ...data } = b;
      if (data.photo !== undefined && data.photo !== "" && !validId(data.photo)) return fail(res, 400, "Photo invalide");
      if (seg[1] === "matches" && data.direct !== undefined) { data.direct = String(data.direct || "").trim().slice(0, 400); if (data.direct && !LIVE_RE.test(data.direct)) return fail(res, 400, "Lien du direct invalide : collez le lien d'une vidéo YouTube ou Facebook"); }
      if (seg[1] === "galerie") {
        if (data.videoKey && !/^galerie\/[A-Za-z0-9_-]+\.(mp4|mov|webm|3gp|mkv)$/.test(String(data.videoKey))) return fail(res, 400, "Vidéo invalide");
        data.video = data.videoKey && R2.pub ? `${R2.pub}/${data.videoKey}` : "";
        if (data.youtube && !YT_RE.test(String(data.youtube))) return fail(res, 400, "Lien YouTube invalide");
        if (!data.photo && !data.videoKey && !data.youtube) return fail(res, 400, "Élément de galerie vide");
      }
      if (seg[1] === "qcm") Object.assign(data, cleanQcm(data));
      if (seg[1] === "boutique") for (const k of SHOP_PHOTOS.slice(1)) { if (data[k] && !validId(data[k])) return fail(res, 400, "Photo invalide"); }
      if (seg[1] === "boutique") { data.prix = Math.max(0, +data.prix || 0); data.stock = data.stock === "" || data.stock == null || isNaN(+data.stock) ? "" : Math.max(0, Math.floor(+data.stock)); }
      if (seg[1] === "matches") await withLock("matches:" + seg[2], async () => { const cur = await store.get("matches", seg[2]); if (cur && cur.reponses) data.reponses = cur.reponses; else delete data.reponses; if (cur && cur.stream) data.stream = cur.stream; else delete data.stream; await store.put("matches", seg[2], data); });
      else await store.put(seg[1], seg[2], data);
      pushHooks(seg[1], old, { ...data, id: seg[2] }, user).catch(e => console.error("Push :", e.message));
      if (old && old.photo && old.photo !== data.photo) await store.delMedia(old.photo).catch(() => {});
      if (old && seg[1] === "boutique") for (const k of SHOP_PHOTOS.slice(1)) if (old[k] && !SHOP_PHOTOS.some(j => data[j] === old[k])) await store.delMedia(old[k]).catch(() => {});
      return send(res, 200, { ok: true });
    }
    if (m === "DELETE") {
      await store.del(seg[1], seg[2]);
      if (old && old.photo) await store.delMedia(old.photo).catch(() => {});
      if (old && seg[1] === "boutique") for (const k of SHOP_PHOTOS.slice(1)) if (old[k]) await store.delMedia(old[k]).catch(() => {});
      if (old && old.videoKey && R2.ok) await r2Delete(old.videoKey).catch(e => console.error("R2 suppression :", e.message));
      return send(res, 200, { ok: true });
    }
  }

  // ---- Administrateur uniquement ----
  if (!admin) return fail(res, 403, "Réservé à l'administrateur");

  // Restaurer une sauvegarde (fichier copié depuis Paramètres → Données)
  if (m === "POST" && seg[0] === "import") {
    const b = await readBody(req, 15e6);
    const d = isObj(b.data) ? b.data : null;
    if (!d) return fail(res, 400, "Sauvegarde illisible : vérifiez que vous avez collé tout le texte copié.");
    const counts = {};
    const mediaOk = async id => validId(id) && !!(await store.getMedia(id));
    const photosPerdues = { n: 0 };
    for (const col of DATA_COLS) {
      const arr = Array.isArray(d[col]) ? d[col] : [];
      let n = 0;
      for (const it of arr) {
        if (!isObj(it) || !validId(it.id)) continue;
        const { id, ...body } = it;
        if (body.photo && !(await mediaOk(body.photo))) { photosPerdues.n++; if (col === "galerie") continue; body.photo = ""; }
        await store.put(col, id, body); n++;
      }
      if (n) counts[col] = n;
    }
    if (isObj(d.settings)) { const st = d.settings; await store.put("settings", "club", { nom: clean(st.nom).slice(0, 80) || "AFM", saison: clean(st.saison).slice(0, 30), stade: clean(st.stade).slice(0, 120), devise: clean(st.devise).slice(0, 10) || "FCFA", cotisation: Number(st.cotisation) || 0, fansOuverts: st.fansOuverts !== false }); counts.parametres = 1; }
    if (isObj(d.presentation) && Object.keys(d.presentation).length) {
      const p = cleanPresentation(d.presentation);
      for (const k of PRES_PHOTOS) if (p[k] && !(await mediaOk(p[k]))) { p[k] = ""; photosPerdues.n++; }
      await store.put("presentation", "club", p); counts.presentation = 1;
    }
    // Comptes d'accès (direction, joueurs, supporters) : recréés avec un mot de passe provisoire
    const existing = await store.all("users");
    const identifiants = [];
    const okUsers = new Set(existing.map(u => u.id));
    for (const u of Array.isArray(d.users) ? d.users : []) {
      if (!isObj(u) || !validId(u.id) || !ROLES.includes(u.role)) continue;
      const phone = u.telephone ? normalizePhone(u.telephone) : "";
      const username = u.role === "fan" ? (phone || "") : clean(u.username).toLowerCase();
      if (!/^[a-z0-9._-]{3,32}$/.test(username)) continue;
      if (existing.some(x => x.id === u.id || x.username === username || (u.role === "fan" && phone && x.telephone === phone))) continue;
      const pw = crypto.randomBytes(6).toString("base64url").replace(/[-_]/g, "x").slice(0, 8);
      await store.put("users", u.id, { username, nom: clean(u.nom).slice(0, 80), role: u.role, telephone: phone && !existing.some(x => x.telephone === phone) ? phone : "", playerId: u.role === "joueur" && validId(u.playerId) ? u.playerId : "", passHash: hashPassword(pw), tokenVersion: 0, createdAt: new Date().toISOString() });
      existing.push({ id: u.id, username, telephone: phone });
      okUsers.add(u.id); identifiants.push({ username, nom: u.nom || "", role: u.role, telephone: phone || "", password: pw });
    }
    if (identifiants.length) counts.comptes_acces = identifiants.length;
    let nd = 0;
    for (const c of Array.isArray(d.comptes) ? d.comptes : []) {
      if (!isObj(c) || !validId(c.id) || !okUsers.has(c.id) || !Array.isArray(c.demandes) || !c.demandes.length) continue;
      await store.put("comptes", c.id, { playerId: validId(c.playerId) ? c.playerId : "", demandes: c.demandes.filter(x => isObj(x) && validId(x.id)).slice(0, 500) }); nd++;
    }
    if (nd) counts.demandes_absence = nd;
    return send(res, 200, { ok: true, counts, identifiants, photosPerdues: photosPerdues.n });
  }

  if (m === "PUT" && seg[0] === "settings") {
    const b = await readBody(req);
    const s = { nom: clean(b.nom).slice(0, 80), saison: clean(b.saison).slice(0, 30), stade: clean(b.stade).slice(0, 120), devise: clean(b.devise).slice(0, 10), cotisation: Number(b.cotisation) || 0, fansOuverts: b.fansOuverts !== false };
    await store.put("settings", "club", s);
    return send(res, 200, { ok: true });
  }

  if (seg[0] === "users") {
    const users = await store.all("users");
    if (m === "POST" && seg.length === 1) {
      const b = await readBody(req);
      const username = clean(b.username).toLowerCase();
      if (!/^[a-z0-9._-]{3,32}$/.test(username)) return fail(res, 400, "Identifiant : 3 à 32 caractères (lettres, chiffres, . _ -)");
      if (users.some(u => u.username === username)) return fail(res, 400, "Cet identifiant existe déjà");
      if (String(b.password || "").length < 6) return fail(res, 400, "Le mot de passe doit contenir au moins 6 caractères");
      const role = ROLES.includes(b.role) ? b.role : "joueur";
      const phone = b.telephone ? normalizePhone(b.telephone) : "";
      if (b.telephone && !phone) return fail(res, 400, "Numéro de téléphone invalide");
      if (phone && users.some(u => u.telephone === phone)) return fail(res, 400, "Ce numéro est déjà utilisé par un autre compte");
      const id = newId();
      await store.put("users", id, { username, nom: clean(b.nom).slice(0, 80), role, telephone: phone || "", playerId: role === "joueur" && validId(b.playerId) ? b.playerId : "", passHash: hashPassword(String(b.password)), tokenVersion: 0, createdAt: new Date().toISOString() });
      return send(res, 200, { ok: true, id });
    }
    const target = users.find(u => u.id === seg[1]);
    if (!target) return fail(res, 404, "Compte introuvable");
    if (m === "PUT") {
      const b = await readBody(req);
      const upd = { ...target }; delete upd.id;
      if (b.nom !== undefined) upd.nom = clean(b.nom).slice(0, 80);
      if (b.role !== undefined && target.id !== user.id && ROLES.includes(b.role)) {
        if (target.role === "admin" && b.role !== "admin" && users.filter(u => u.role === "admin").length <= 1) return fail(res, 400, "Il doit rester au moins un administrateur");
        upd.role = b.role;
      }
      if (b.playerId !== undefined || b.role !== undefined) upd.playerId = upd.role === "joueur" && validId(b.playerId) ? b.playerId : "";
      if (b.telephone !== undefined) {
        const phone = b.telephone ? normalizePhone(b.telephone) : "";
        if (b.telephone && !phone) return fail(res, 400, "Numéro de téléphone invalide");
        if (phone && users.some(u => u.id !== target.id && u.telephone === phone)) return fail(res, 400, "Ce numéro est déjà utilisé par un autre compte");
        upd.telephone = phone || "";
      }
      if (b.password) {
        if (String(b.password).length < 6) return fail(res, 400, "Le mot de passe doit contenir au moins 6 caractères");
        upd.passHash = hashPassword(String(b.password)); upd.tokenVersion = (target.tokenVersion || 0) + 1;
      }
      if (b.role !== undefined && upd.role !== target.role) upd.tokenVersion = (upd.tokenVersion || 0) + 1;
      await store.put("users", target.id, upd);
      return send(res, 200, { ok: true });
    }
    if (m === "DELETE") {
      if (target.id === user.id) return fail(res, 400, "Vous ne pouvez pas supprimer votre propre compte");
      if (target.role === "admin" && users.filter(u => u.role === "admin").length <= 1) return fail(res, 400, "Il doit rester au moins un administrateur");
      await store.del("users", target.id);
      return send(res, 200, { ok: true });
    }
  }
  return fail(res, 404, "Route inconnue");
}

/* ------------------------------------------------------------------ */
/* Démarrage                                                           */
/* ------------------------------------------------------------------ */
/* ------------------------------------------------------------------ */
/* Notifications push (Web Push + VAPID, sans dépendance externe)       */
/* ------------------------------------------------------------------ */
// Principe : on envoie une notification « vide » au service de push du téléphone ;
// le téléphone réveille l'application, qui vient chercher le contenu sur /api/push/inbox.
const b64u = buf => Buffer.from(buf).toString("base64url");
let VAPID = null;
async function initPush() {
  let v = await store.get("config", "vapid");
  if (!v || !v.privateJwk) {
    const { publicKey, privateKey } = crypto.generateKeyPairSync("ec", { namedCurve: "prime256v1" });
    const jwk = privateKey.export({ format: "jwk" });
    const pub = publicKey.export({ format: "jwk" });
    const raw = Buffer.concat([Buffer.from([4]), Buffer.from(pub.x, "base64url"), Buffer.from(pub.y, "base64url")]);
    v = { privateJwk: jwk, publicKey: b64u(raw) };
    await store.put("config", "vapid", v);
  }
  VAPID = { key: crypto.createPrivateKey({ key: v.privateJwk, format: "jwk" }), publicKey: v.publicKey };
}
const PUSH_HOSTS = [/\.googleapis\.com$/, /(^|\.)push\.services\.mozilla\.com$/, /\.push\.apple\.com$/, /\.notify\.windows\.com$/, /(^|\.)push\.hicloud\.com$/];
const pushHostOk = u => { try { const x = new URL(u); if (process.env.PUSH_ALLOW_LOCAL === "1" && x.hostname === "localhost") return true; return x.protocol === "https:" && PUSH_HOSTS.some(r => r.test(x.hostname)); } catch { return false; } };
function vapidJwt(aud) {
  const head = b64u(JSON.stringify({ typ: "JWT", alg: "ES256" }));
  const body = b64u(JSON.stringify({ aud, exp: Math.floor(Date.now() / 1000) + 12 * 3600, sub: process.env.PUSH_CONTACT || "mailto:contact@afm-club.app" }));
  const sig = crypto.sign("sha256", Buffer.from(head + "." + body), { key: VAPID.key, dsaEncoding: "ieee-p1363" });
  return head + "." + body + "." + b64u(sig);
}
async function sendPush(sub) {
  const aud = new URL(sub.endpoint).origin;
  const r = await fetch(sub.endpoint, { method: "POST", headers: { TTL: "86400", Urgency: "high", "Content-Length": "0", Authorization: `vapid t=${vapidJwt(aud)}, k=${VAPID.publicKey}` }, signal: AbortSignal.timeout(15000) });
  if (r.status === 404 || r.status === 410) await store.del("push", sub.id);
  return r.status;
}
/** Envoie une notification à une liste d'utilisateurs (ne bloque jamais la réponse) */
function notify(userIds, n) {
  const ids = [...new Set(userIds.filter(Boolean))]; if (!ids.length) return;
  (async () => {
    const subs = await store.all("push");
    for (const uid of ids) {
      await withLock("pushq:" + uid, async () => {
        const q = (await store.get("pushq", uid)) || { items: [] };
        const items = [...(q.items || []), { id: newId(), title: String(n.title).slice(0, 80), body: String(n.body || "").slice(0, 200), url: n.url || "/", tag: n.tag || "", date: new Date().toISOString() }].slice(-20);
        await store.put("pushq", uid, { items });
      });
      for (const sub of subs.filter(x => x.userId === uid)) { try { await sendPush(sub); } catch (e) { /* téléphone injoignable : on réessaiera au prochain événement */ } }
    }
  })().catch(e => console.error("Push :", e.message));
}
const usersWhere = async pred => (await store.all("users")).filter(u => !u.disabled && pred(u)).map(u => u.id);
const staffIds = () => usersWhere(isStaff);
// Coups d'envoi et fins de match automatiques (vérifiés chaque minute, heure du Mali = UTC)
const TZ_OFFSET_MIN = Number(process.env.TZ_OFFSET_MIN || 0);
const kickoffUtc = m => m.date && m.heure && /^\d{2}:\d{2}$/.test(m.heure) ? Date.parse(`${m.date}T${m.heure}:00Z`) - TZ_OFFSET_MIN * 60000 : null;
async function matchTicker() {
  try {
    const s = (await store.get("settings", "club")) || {}; const nom = s.nom || "AFM";
    const flags = (await store.get("config", "pushflags")) || {}; let changed = false; const now = Date.now();
    for (const m of await store.all("matches")) {
      if (m.statut === "Reporté" || m.statut === "Annulé") continue;
      const k = kickoffUtc(m); if (!k) continue;
      if (now >= k && now - k < 15 * 60000 && !flags["d:" + m.id]) { flags["d:" + m.id] = 1; changed = true; notify(await usersWhere(() => true), { title: `🔴 Coup d'envoi : ${nom} - ${m.adversaire}`, body: `Le match commence ! Suivez le score en direct dans l'application.`, url: "/#calendrier", tag: "match-" + m.id }); }
      const end = m.fin ? Date.parse(m.fin) : k + 120 * 60000;
      if (now >= end && now - end < 30 * 60000 && !flags["f:" + m.id]) { flags["f:" + m.id] = 1; changed = true;
        const sc = m.butsPour !== "" && m.butsPour != null ? ` : ${nom} ${m.butsPour} - ${m.butsContre || 0} ${m.adversaire}` : "";
        notify(await usersWhere(() => true), { title: `🏁 Fin du match${sc}`, body: sc ? "Merci pour votre soutien !" : `${nom} - ${m.adversaire} est terminé.`, url: "/#calendrier", tag: "match-" + m.id }); }
    }
    if (changed) await store.put("config", "pushflags", flags);
  } catch (e) { console.error("Ticker :", e.message); }
}

async function ensureAdmin() {
  const users = await store.all("users");
  if (users.some(u => u.role === "admin")) return;
  if (!ADMIN_PASSWORD || ADMIN_PASSWORD.length < 6) {
    console.warn("⚠  Aucun administrateur. Définissez ADMIN_USERNAME et ADMIN_PASSWORD (6 caractères min.) puis redémarrez.");
    return;
  }
  await store.put("users", newId(), { username: ADMIN_USERNAME, nom: "Administrateur", role: "admin", playerId: "", telephone: "", passHash: hashPassword(ADMIN_PASSWORD), tokenVersion: 0, createdAt: new Date().toISOString() });
  console.log(`✓ Compte administrateur « ${ADMIN_USERNAME} » créé.`);
}

const server = http.createServer(async (req, res) => {
  try {
    const { pathname } = new URL(req.url, "http://x");
    res.setHeader("X-Frame-Options", "SAMEORIGIN");
    res.setHeader("Referrer-Policy", "same-origin");
    if (pathname.startsWith("/api/")) {
      if (req.method !== "GET" && req.headers["x-afm"] !== "1") return fail(res, 403, "Requête refusée");
      return await api(req, res, pathname);
    }
    if (pathname.startsWith("/media/") && req.method === "GET") return await serveMedia(req, res, pathname.slice(7));
    if (/^\/carte\/[A-Za-z0-9_-]{1,64}\.[A-Za-z0-9]{1,20}$/.test(pathname) && req.method === "GET") return await cartePage(req, res, pathname.slice(7));
    if ((pathname === "/joueurs" || pathname === "/joueurs/") && req.method === "GET") return await talentsPage(req, res, "");
    if (/^\/joueurs\/[A-Za-z0-9_-]{1,64}$/.test(pathname) && req.method === "GET") return await talentsPage(req, res, pathname.slice(9));
    if (pathname === "/.well-known/assetlinks.json") return send(res, 200, assetLinks(), { "Cache-Control": "no-cache" });
    if (pathname === "/confidentialite" || pathname === "/confidentialite/" || pathname === "/suppression-compte") return await privacyPage(req, res);
    if (req.method !== "GET" && req.method !== "HEAD") return fail(res, 405, "Méthode non autorisée");
    return await serveStatic(req, res, pathname);
  } catch (e) {
    const quota = /quota|compute time|suspend|ECONNREFUSED|ETIMEDOUT|terminating connection/i.test(String(e && e.message));
    if (!res.headersSent) fail(res, e.status || (quota ? 503 : 500), e.status ? e.message : quota ? "La base de données est indisponible (quota Neon épuisé ou base en pause). Réessayez plus tard." : "Erreur du serveur");
    if (!e.status) console.error(e);
  }
});

(async () => {
  // Si la base est indisponible au démarrage (ex. quota Neon épuisé), le serveur démarre quand même
  // et réessaie toutes les minutes, au lieu de s'arrêter en boucle.
  const demarrer = async () => { await store.init(); await ensureAdmin(); await initPush(); };
  try { await demarrer(); }
  catch (e) {
    console.error("Base de données indisponible au démarrage :", e.message, "— nouvel essai dans 1 minute");
    const t = setInterval(async () => { try { await demarrer(); clearInterval(t); console.log("✓ Base de données reconnectée"); } catch (e2) { console.error("Base toujours indisponible :", e2.message); } }, 60000);
  }
  setInterval(matchTicker, 60000);
  server.listen(PORT, () => { console.log(`AFM en ligne sur le port ${PORT} (stockage : ${store.kind})`); assetLinksCheck(); });
})().catch(e => { console.error("Démarrage impossible :", e); process.exit(1); });
