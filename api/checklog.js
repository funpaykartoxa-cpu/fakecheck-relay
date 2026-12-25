"use strict";

/**
 * /api/checklog — журнал проверок основного мода (itemscroller).
 *
 * POST /api/checklog  { event:"START"|"STOP"|"PASSED", owner, real, nick, server, anarchy, room, at }
 *   -> { ok:true, entry }
 * GET  /api/checklog?limit=200
 *   -> { ok:true, persistent:boolean, storage:"redis"|"gist"|"blob"|"memory", retentionDays:10, count, entries:[...] }
 *      (новые первыми)
 *
 * Авто-очистка: записи старше 10 дней удаляются при каждой записи и каждом чтении
 * (в Redis — ZREMRANGEBYSCORE по времени получения, в Gist/Blob — фильтр по
 * receivedAt, в памяти — фильтр по receivedAt).
 *
 * Хранилища по приоритету:
 *   1. Upstash Redis (REST): UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN
 *      или KV_REST_API_URL + KV_REST_API_TOKEN.
 *   2. GitHub Gist (FAKECHECK_GIST_TOKEN): секретный gist gist-log.json,
 *      запись через PATCH GitHub API (см. _gist.js), чтение через raw-CDN.
 *   3. Vercel Blob (@vercel/blob): BLOB_STORE_ID + OIDC (или BLOB_READ_WRITE_TOKEN).
 *      Файл fakecheck/checklog.json, приватный. Запись через ETag (ifMatch) с
 *      повтором при конфликте, чтение с useCache:false. Сейчас хранилище Blob
 *      может быть заблокировано Vercel — тогда используется только Gist.
 *   4. In-memory фолбэк (живёт только в пределах инстанса Vercel и пропадает
 *      при его перезапуске/холодном старте).
 */

const gist = require("./_gist.js");

const KV_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || "";
const KV_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
const USE_REDIS = Boolean(KV_URL && KV_TOKEN);
const USE_GIST = gist.enabled("log");

let blobSdk = null;
try {
  if (process.env.BLOB_STORE_ID || process.env.BLOB_READ_WRITE_TOKEN) {
    blobSdk = require("@vercel/blob");
  }
} catch (e) {
  blobSdk = null;
}
const USE_BLOB = Boolean(blobSdk && (process.env.BLOB_STORE_ID || process.env.BLOB_READ_WRITE_TOKEN));
const STORAGE = USE_REDIS ? "redis" : USE_GIST ? "gist" : USE_BLOB ? "blob" : "memory";

const ZSET_KEY = "fc:checklog:z";
const BLOB_PATH = "fakecheck/checklog.json";
const MAX_ENTRIES = 500;
const DEFAULT_LIMIT = 200;
const RETENTION_DAYS = 10;
const RETENTION_MS = RETENTION_DAYS * 24 * 60 * 60 * 1000;

const mem = globalThis.__fakecheckLog || (globalThis.__fakecheckLog = []);

function pruneList(entries, now) {
  const cutoff = now - RETENTION_MS;
  const out = [];
  for (const e of entries) {
    if (e && typeof e === "object" && (Number(e.receivedAt) || 0) >= cutoff) {
      out.push(e);
    }
  }
  return out;
}

function pruneMemory(now) {
  const fresh = pruneList(mem, now);
  mem.length = 0;
  for (const e of fresh) mem.push(e);
}

function clean(value, max) {
  return String(value == null ? "" : value)
    .replace(/[\u0000-\u001f\u007f]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, max);
}

function cleanDigits(value, max) {
  return String(value == null ? "" : value).replace(/\D/g, "").slice(0, max);
}

function cleanEvent(value) {
  const event = String(value == null ? "" : value).toUpperCase();
  if (event === "STOP" || event === "PASSED") return event;
  return "START";
}

async function redisPipeline(commands) {
  const res = await fetch(KV_URL, {
    method: "POST",
    headers: {
      Authorization: "Bearer " + KV_TOKEN,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(commands),
  });
  if (!res.ok) throw new Error("KV HTTP " + res.status);
  const data = await res.json();
  if (!Array.isArray(data)) throw new Error("KV bad response");
  return data.map((item) => {
    if (item && item.error) throw new Error("KV " + item.error);
    return item ? item.result : null;
  });
}

/* ---------------- Vercel Blob ---------------- */

function isPreconditionFailed(error) {
  if (!error) return false;
  if (error.name === "BlobPreconditionFailedError") return true;
  return /precondition|etag mismatch|412/i.test(String(error.message || ""));
}

async function blobRead() {
  const result = await blobSdk.get(BLOB_PATH, { access: "private", useCache: false });
  if (!result || result.statusCode !== 200 || !result.stream) {
    return { entries: [], etag: null };
  }
  const text = await new Response(result.stream).text();
  let parsed = [];
  try {
    parsed = JSON.parse(text || "[]");
  } catch (e) {
    parsed = [];
  }
  const rawEtag = result.blob && result.blob.etag ? String(result.blob.etag).trim() : "";
  // HTTP-заголовок ETag приходит в кавычках (иногда с W/), а API Blob ждёт значение без них.
  const etag = rawEtag.replace(/^W\//, "").replace(/^"|"$/g, "");
  return {
    entries: Array.isArray(parsed) ? parsed : [],
    etag,
  };
}

async function blobWrite(entries, etag) {
  const options = {
    access: "private",
    addRandomSuffix: false,
    allowOverwrite: true,
    contentType: "application/json",
    cacheControlMaxAge: 60,
  };
  if (etag) options.ifMatch = etag;
  return blobSdk.put(BLOB_PATH, JSON.stringify(entries), options);
}

async function addEntryBlob(entry) {
  for (let attempt = 0; attempt < 5; attempt++) {
    const { entries, etag } = await blobRead();
    const fresh = pruneList(entries, entry.receivedAt);
    fresh.unshift(entry);
    if (fresh.length > MAX_ENTRIES) fresh.length = MAX_ENTRIES;
    try {
      await blobWrite(fresh, etag);
      return;
    } catch (error) {
      // Кто-то записал одновременно — перечитываем и повторяем.
      if (!isPreconditionFailed(error)) throw error;
      if (attempt === 4) {
        // Последняя попытка — безусловная перезапись, чтобы не потерять запись.
        await blobWrite(fresh, null);
        return;
      }
    }
  }
}

async function listEntriesBlob(limit) {
  const now = Date.now();
  const { entries, etag } = await blobRead();
  const fresh = pruneList(entries, now);
  if (fresh.length !== entries.length) {
    // Подчищаем просроченные записи при чтении (не критично, если не вышло).
    try {
      await blobWrite(fresh, etag);
    } catch (e) {
      // следующее чтение попробует снова
    }
  }
  return fresh.slice(0, limit);
}

/* ---------------- HTTP helpers ---------------- */

function readJsonBody(req) {
  if (req.body && typeof req.body === "object") return Promise.resolve(req.body);
  if (typeof req.body === "string") {
    try { return Promise.resolve(JSON.parse(req.body)); } catch (e) { return Promise.resolve({}); }
  }
  return new Promise((resolve) => {
    let raw = "";
    req.on("data", (chunk) => { raw += chunk; if (raw.length > 16384) req.destroy(); });
    req.on("end", () => { try { resolve(JSON.parse(raw || "{}")); } catch (e) { resolve({}); } });
    req.on("error", () => resolve({}));
  });
}

function parseQuery(req) {
  if (req.query && typeof req.query === "object") return req.query;
  try {
    const url = new URL(req.url, "http://localhost");
    return Object.fromEntries(url.searchParams.entries());
  } catch (e) {
    return {};
  }
}

function sendJson(res, code, payload) {
  res.statusCode = code;
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Cache-Control", "no-store");
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  res.end(JSON.stringify(payload));
}

function makeEntry(body) {
  const now = Date.now();
  const at = Number(body.at);
  return {
    event: cleanEvent(body.event),
    owner: clean(body.owner, 32),
    real: clean(body.real, 32),
    nick: clean(body.nick, 32),
    server: clean(body.server, 128),
    anarchy: cleanDigits(body.anarchy, 6),
    room: cleanDigits(body.room, 12),
    at: Number.isFinite(at) && at > 0 && at < now + 600000 ? Math.floor(at) : now,
    receivedAt: now,
  };
}

async function addEntry(entry) {
  if (USE_REDIS) {
    // Сортированное множество по времени получения: авто-очистка записей старше 10 дней
    // и ограничение размера до MAX_ENTRIES выполняются при каждой записи.
    const cutoff = entry.receivedAt - RETENTION_MS;
    await redisPipeline([
      ["ZADD", ZSET_KEY, entry.receivedAt, JSON.stringify(entry)],
      ["ZREMRANGEBYSCORE", ZSET_KEY, "-inf", "(" + cutoff],
      ["ZREMRANGEBYRANK", ZSET_KEY, 0, -(MAX_ENTRIES + 1)],
    ]);
    return;
  }
  if (USE_GIST) {
    await gist.update("log", [], (current) => {
      const fresh = pruneList(Array.isArray(current) ? current : [], entry.receivedAt);
      fresh.unshift(entry);
      if (fresh.length > MAX_ENTRIES) fresh.length = MAX_ENTRIES;
      return { value: fresh, result: null };
    });
    return;
  }
  if (USE_BLOB) {
    await addEntryBlob(entry);
    return;
  }
  pruneMemory(entry.receivedAt);
  mem.unshift(entry);
  if (mem.length > MAX_ENTRIES) mem.length = MAX_ENTRIES;
}

async function listEntries(limit) {
  const now = Date.now();
  const cutoff = now - RETENTION_MS;
  if (USE_REDIS) {
    // Заодно подчищаем просроченные записи при каждом чтении.
    const [raw] = await redisPipeline([
      ["ZREVRANGEBYSCORE", ZSET_KEY, "+inf", "(" + cutoff, "LIMIT", 0, limit],
      ["ZREMRANGEBYSCORE", ZSET_KEY, "-inf", "(" + cutoff],
    ]);
    const list = Array.isArray(raw) ? raw : [];
    const entries = [];
    for (const item of list) {
      try {
        const parsed = typeof item === "string" ? JSON.parse(item) : item;
        if (parsed && typeof parsed === "object") entries.push(parsed);
      } catch (e) {
        // пропускаем битую запись
      }
    }
    return entries;
  }
  if (USE_GIST) {
    const current = await gist.read("log", []);
    return pruneList(Array.isArray(current) ? current : [], now).slice(0, limit);
  }
  if (USE_BLOB) {
    return listEntriesBlob(limit);
  }
  pruneMemory(now);
  return mem.slice(0, limit);
}

module.exports = async function handler(req, res) {
  try {
    if (req.method === "OPTIONS") {
      res.statusCode = 204;
      res.setHeader("Access-Control-Allow-Origin", "*");
      res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
      res.setHeader("Access-Control-Allow-Headers", "Content-Type");
      res.end();
      return;
    }

    if (req.method === "POST") {
      const body = await readJsonBody(req);
      const entry = makeEntry(body || {});
      if (!entry.real && !entry.nick) {
        return sendJson(res, 400, { ok: false, error: "missing_nick" });
      }
      await addEntry(entry);
      return sendJson(res, 200, { ok: true, entry, storage: STORAGE });
    }

    if (req.method === "GET") {
      const query = parseQuery(req);
      let limit = parseInt(query.limit, 10);
      if (!Number.isFinite(limit) || limit <= 0) limit = DEFAULT_LIMIT;
      if (limit > MAX_ENTRIES) limit = MAX_ENTRIES;
      const entries = await listEntries(limit);
      return sendJson(res, 200, {
        ok: true,
        now: Date.now(),
        persistent: STORAGE !== "memory",
        storage: STORAGE,
        retentionDays: RETENTION_DAYS,
        count: entries.length,
        entries,
      });
    }

    return sendJson(res, 405, { ok: false, error: "method_not_allowed" });
  } catch (error) {
    return sendJson(res, 500, {
      ok: false,
      error: "server_error",
      detail: String((error && error.message) || error),
    });
  }
};
