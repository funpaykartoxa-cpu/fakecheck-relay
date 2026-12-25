"use strict";

/**
 * /api/room — релей чата для синхронизации между фейк-проверкой и настоящей.
 *
 * Хранилище (по приоритету):
 *   1. Upstash Redis (REST): UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN
 *      либо KV_REST_API_URL + KV_REST_API_TOKEN.
 *   2. GitHub Gist (FAKECHECK_GIST_TOKEN): файл gist-room.json в секретном
 *      gist (см. _gist.js); запись только на события, опросы без записи.
 *   3. Vercel Blob (@vercel/blob): тот же стор, что у checklog.js; каждая
 *      комната — файл fakecheck/rooms/<id>.json (сейчас стор может быть
 *      заблокирован Vercel, тогда используется Gist).
 *   4. in-memory фолбэк — только для локального теста.
 *
 * POST /api/room  { id, text, from, clientId, kind }  -> { ok, seq, duplicate? }
 *   kind: "chat" (по умолчанию) | "end" (только from:"fake") | "passed" (только from:"real")
 *   "end" — проверка завершена на стороне fake-игрока, сбрасывает флаг "passed";
 *   "passed" — ответ проверяющего; в комнате принимается только один раз до
 *   следующего "end" (повторные попытки возвращают duplicate:true и не создают сообщение).
 * GET  /api/room?id=<digits>&after=<seq>&clientId=<id>
 *      -> { ok, now, active, messages: [{ seq, from, text, at, kind }], storage }
 */

const gist = require("./_gist.js");

const KV_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || "";
const KV_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
const USE_REDIS = Boolean(KV_URL && KV_TOKEN);
const USE_GIST = gist.enabled("room");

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

const MAX_TEXT = 256;
const HISTORY_LIMIT = 200;
const TTL_SECONDS = 86400;
const PRESENCE_WINDOW_MS = 12000;
const PRESENCE_TTL = 3600;

/* ---------------- in-memory fallback ---------------- */
const mem = globalThis.__fakecheckRooms || (globalThis.__fakecheckRooms = new Map());

function memRoom(id) {
  let room = mem.get(id);
  if (!room) {
    room = { seq: 0, msgs: [], pings: new Map(), passedSeq: null };
    mem.set(id, room);
  }
  return room;
}

/* ---------------- helpers ---------------- */
function cleanId(value) {
  return String(value == null ? "" : value).replace(/\D/g, "").slice(0, 12);
}

function cleanText(value) {
  return String(value == null ? "" : value)
    .replace(/[\u0000-\u001f\u007f]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, MAX_TEXT);
}

function cleanFrom(value) {
  return value === "real" ? "real" : "fake";
}

function cleanKind(value) {
  return value === "end" || value === "passed" ? value : "chat";
}

function cleanClient(value) {
  const s = String(value == null ? "" : value).replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 48);
  return s || "anon-" + Math.random().toString(36).slice(2, 10);
}

function keys(id) {
  return {
    seq: "fc:room:" + id + ":seq",
    msgs: "fc:room:" + id + ":msgs",
    ping: "fc:room:" + id + ":ping",
    passed: "fc:room:" + id + ":passed",
  };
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

function roomBlobPath(id) {
  return "fakecheck/rooms/" + id + ".json";
}

function normalizeRoom(raw) {
  const src = raw && typeof raw === "object" ? raw : {};
  return {
    seq: Number(src.seq) || 0,
    passedSeq: src.passedSeq != null ? Number(src.passedSeq) : null,
    msgs: Array.isArray(src.msgs) ? src.msgs : [],
    pings: src.pings && typeof src.pings === "object" ? src.pings : {},
  };
}

async function blobReadRoom(id) {
  const result = await blobSdk.get(roomBlobPath(id), { access: "private", useCache: false });
  if (!result || result.statusCode !== 200 || !result.stream) {
    return { room: null, etag: null };
  }
  const text = await new Response(result.stream).text();
  let parsed = {};
  try {
    parsed = JSON.parse(text || "{}");
  } catch (e) {
    parsed = {};
  }
  const rawEtag = result.blob && result.blob.etag ? String(result.blob.etag).trim() : "";
  // HTTP-заголовок ETag приходит в кавычках (иногда с W/), а API Blob ждёт значение без них.
  const etag = rawEtag.replace(/^W\//, "").replace(/^"|"$/g, "");
  return { room: normalizeRoom(parsed), etag: etag || null };
}

async function blobWriteRoom(id, room, etag) {
  const options = {
    access: "private",
    addRandomSuffix: false,
    allowOverwrite: true,
    contentType: "application/json",
    cacheControlMaxAge: 60,
  };
  if (etag) options.ifMatch = etag;
  await blobSdk.put(roomBlobPath(id), JSON.stringify(room), options);
}

function prunePings(pings, now) {
  for (const key of Object.keys(pings)) {
    if (now - (Number(pings[key]) || 0) > PRESENCE_WINDOW_MS) {
      delete pings[key];
    }
  }
  return pings;
}

async function handleSendBlob(id, text, from, clientId, kind) {
  const now = Date.now();
  for (let attempt = 0; attempt < 6; attempt++) {
    const { room: loaded, etag } = await blobReadRoom(id);
    const room = loaded || { seq: 0, passedSeq: null, msgs: [], pings: {} };

    if (kind === "passed" && room.passedSeq != null) {
      return { seq: room.passedSeq, duplicate: true };
    }
    if (kind === "end") {
      room.passedSeq = null;
    }
    const seq = (Number(room.seq) || 0) + 1;
    room.seq = seq;
    if (kind === "passed") {
      room.passedSeq = seq;
    }
    room.msgs.push({ seq, from, text, at: now, clientId, kind });
    if (room.msgs.length > HISTORY_LIMIT) {
      room.msgs.splice(0, room.msgs.length - HISTORY_LIMIT);
    }
    room.pings = prunePings(room.pings || {}, now);
    room.pings[clientId] = now;
    room.updatedAt = now;

    try {
      await blobWriteRoom(id, room, etag);
      return { seq };
    } catch (error) {
      if (!isPreconditionFailed(error)) throw error;
      if (attempt === 5) {
        // Последняя попытка — безусловная перезапись, чтобы не потерять сообщение.
        await blobWriteRoom(id, room, null);
        return { seq };
      }
    }
  }
  return { seq: 0 };
}

async function handlePollBlob(id, after, clientId) {
  const now = Date.now();
  let room = null;
  for (let attempt = 0; attempt < 4; attempt++) {
    const { room: loaded, etag } = await blobReadRoom(id);
    if (!loaded) {
      // Комнаты ещё нет: отдаём пустой ответ и наличие текущего клиента.
      return { messages: [], active: 1, now };
    }
    room = loaded;
    room.pings = prunePings(room.pings || {}, now);
    room.pings[clientId] = now;
    try {
      await blobWriteRoom(id, room, etag);
      break;
    } catch (error) {
      if (!isPreconditionFailed(error)) {
        // Не смогли записать presence — отдаём прочитанные сообщения как есть.
        break;
      }
    }
  }
  if (!room) {
    return { messages: [], active: 1, now };
  }
  const messages = [];
  for (const m of room.msgs) {
    if (m && typeof m.seq === "number" && m.seq > after) {
      messages.push({
        seq: m.seq,
        from: m.from,
        text: m.text,
        at: m.at,
        kind: m.kind || "chat",
        clientId: m.clientId || "",
      });
    }
  }
  messages.sort((a, b) => a.seq - b.seq);
  return { messages, active: Object.keys(room.pings || {}).length, now };
}

function readJsonBody(req) {
  if (req.body && typeof req.body === "object") return Promise.resolve(req.body);
  if (typeof req.body === "string") {
    try { return Promise.resolve(JSON.parse(req.body)); } catch (e) { return Promise.resolve({}); }
  }
  return new Promise((resolve) => {
    let raw = "";
    req.on("data", (chunk) => { raw += chunk; if (raw.length > 8192) req.destroy(); });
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
  res.end(JSON.stringify(payload));
}

/* ---------------- GitHub Gist ---------------- */

async function handleSendGist(id, text, from, clientId, kind) {
  return gist.update("room", {}, (raw) => {
    const now = Date.now();
    const rooms = (raw && typeof raw === "object" && !Array.isArray(raw)) ? raw : {};
    const room = normalizeRoom(rooms[id]);
    if (kind === "passed" && room.passedSeq != null) {
      return { write: false, result: { seq: room.passedSeq, duplicate: true } };
    }
    if (kind === "end") {
      room.passedSeq = null;
    }
    const seq = (Number(room.seq) || 0) + 1;
    room.seq = seq;
    if (kind === "passed") {
      room.passedSeq = seq;
    }
    room.msgs.push({ seq, from, text, at: now, clientId, kind });
    if (room.msgs.length > HISTORY_LIMIT) {
      room.msgs.splice(0, room.msgs.length - HISTORY_LIMIT);
    }
    room.updatedAt = now;
    rooms[id] = room;
    return { value: rooms, result: { seq } };
  });
}

async function handlePollGist(id, after, clientId) {
  const now = Date.now();
  const raw = await gist.read("room", {});
  const rooms = (raw && typeof raw === "object" && !Array.isArray(raw)) ? raw : {};
  const room = normalizeRoom(rooms[id]);
  const messages = [];
  const since = now - PRESENCE_WINDOW_MS;
  const activeIds = new Set();
  for (const m of room.msgs) {
    if (!m || typeof m !== "object") continue;
    if (m.clientId && (Number(m.at) || 0) >= since) {
      activeIds.add(m.clientId);
    }
    const seq = Number(m.seq);
    if (Number.isFinite(seq) && seq > after) {
      messages.push({
        seq,
        from: m.from,
        text: m.text,
        at: m.at,
        kind: m.kind || "chat",
        clientId: m.clientId || "",
      });
    }
  }
  if (clientId) activeIds.add(clientId);
  messages.sort((a, b) => a.seq - b.seq);
  return { messages, active: activeIds.size, now };
}

/* ---------------- core ---------------- */
async function handleSend(id, text, from, clientId, kind) {
  if (USE_GIST && !USE_REDIS) {
    return handleSendGist(id, text, from, clientId, kind);
  }
  if (USE_BLOB && !USE_REDIS) {
    return handleSendBlob(id, text, from, clientId, kind);
  }
  const now = Date.now();
  const k = keys(id);

  if (USE_REDIS) {
    const [seqRaw] = await redisPipeline([["INCR", k.seq]]);
    const seq = Number(seqRaw) || 1;

    if (kind === "passed") {
      // одна отметка "проверка пройдена" на комнату до следующего "end"
      const claim = await redisPipeline([["SET", k.passed, String(seq), "NX", "EX", TTL_SECONDS]]);
      if (claim[0] !== "OK") {
        const [existing] = await redisPipeline([["GET", k.passed]]);
        return { seq: Number(existing) || seq, duplicate: true };
      }
    } else if (kind === "end") {
      await redisPipeline([["DEL", k.passed]]);
    }

    const msg = { seq, from, text, at: now, clientId, kind };
    await redisPipeline([
      ["LPUSH", k.msgs, JSON.stringify(msg)],
      ["LTRIM", k.msgs, 0, HISTORY_LIMIT - 1],
      ["EXPIRE", k.msgs, TTL_SECONDS],
      ["EXPIRE", k.seq, TTL_SECONDS],
      ["ZADD", k.ping, now, clientId],
      ["ZREMRANGEBYSCORE", k.ping, "-inf", now - PRESENCE_WINDOW_MS],
      ["PEXPIRE", k.ping, PRESENCE_TTL * 1000],
    ]);
    return { seq };
  }

  const room = memRoom(id);
  if (kind === "passed") {
    if (room.passedSeq != null) {
      return { seq: room.passedSeq, duplicate: true };
    }
  } else if (kind === "end") {
    room.passedSeq = null;
  }
  const seq = ++room.seq;
  if (kind === "passed") {
    room.passedSeq = seq;
  }
  room.msgs.push({ seq, from, text, at: now, clientId, kind });
  if (room.msgs.length > HISTORY_LIMIT) room.msgs.splice(0, room.msgs.length - HISTORY_LIMIT);
  room.pings.set(clientId, now);
  for (const [key, ts] of room.pings) {
    if (now - ts > PRESENCE_WINDOW_MS) room.pings.delete(key);
  }
  return { seq };
}

async function handlePoll(id, after, clientId) {
  if (USE_GIST && !USE_REDIS) {
    return handlePollGist(id, after, clientId);
  }
  if (USE_BLOB && !USE_REDIS) {
    return handlePollBlob(id, after, clientId);
  }
  const now = Date.now();
  const k = keys(id);
  let rawMessages = [];
  let active = 0;

  if (USE_REDIS) {
    const out = await redisPipeline([
      ["LRANGE", k.msgs, 0, -1],
      ["ZADD", k.ping, now, clientId],
      ["ZREMRANGEBYSCORE", k.ping, "-inf", now - PRESENCE_WINDOW_MS],
      ["ZCARD", k.ping],
      ["PEXPIRE", k.ping, PRESENCE_TTL * 1000],
    ]);
    rawMessages = Array.isArray(out[0]) ? out[0] : [];
    active = Number(out[3]) || 0;
  } else {
    const room = memRoom(id);
    room.pings.set(clientId, now);
    for (const [key, ts] of room.pings) {
      if (now - ts > PRESENCE_WINDOW_MS) room.pings.delete(key);
    }
    rawMessages = room.msgs.slice().reverse(); // newest-first, как в Redis-списке
    active = room.pings.size;
  }

  const messages = [];
  for (const raw of rawMessages) {
    try {
      const m = typeof raw === "string" ? JSON.parse(raw) : raw;
      if (m && typeof m.seq === "number" && m.seq > after) {
        messages.push({
          seq: m.seq,
          from: m.from,
          text: m.text,
          at: m.at,
          kind: m.kind || "chat",
          clientId: m.clientId || "",
        });
      }
    } catch (e) {
      // битую запись пропускаем
    }
  }
  messages.sort((a, b) => a.seq - b.seq);
  return { messages, active, now };
}

/* ---------------- http handler ---------------- */
module.exports = async function handler(req, res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  res.setHeader("Cache-Control", "no-store");

  if (req.method === "OPTIONS") {
    res.statusCode = 204;
    res.end();
    return;
  }

  try {
    if (req.method === "POST") {
      const body = await readJsonBody(req);
      const id = cleanId(body.id);
      if (!id) return sendJson(res, 400, { ok: false, error: "bad_id" });

      const kind = cleanKind(body.kind);
      const from = cleanFrom(body.from);
      if (kind === "passed" && from !== "real") {
        return sendJson(res, 403, { ok: false, error: "forbidden" });
      }
      if (kind === "end" && from !== "fake") {
        return sendJson(res, 403, { ok: false, error: "forbidden" });
      }
      const text = cleanText(body.text);
      if (kind === "chat" && !text) return sendJson(res, 400, { ok: false, error: "empty_text" });

      const result = await handleSend(id, text, from, cleanClient(body.clientId), kind);
      return sendJson(res, 200, { ok: true, ...result, storage: STORAGE });
    }

    if (req.method === "GET") {
      const query = parseQuery(req);
      const id = cleanId(query.id);
      if (!id) return sendJson(res, 400, { ok: false, error: "bad_id" });

      const after = Math.max(0, parseInt(query.after, 10) || 0);
      const data = await handlePoll(id, after, cleanClient(query.clientId));
      return sendJson(res, 200, { ok: true, ...data, storage: STORAGE });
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
