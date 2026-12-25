"use strict";

/**
 * Хранилище FakeCheck на GitHub Gist (запасной вариант, когда Vercel Blob
 * недоступен). Два секретных gist-файла:
 *   log  — fakecheck/checklog (JSON-массив записей);
 *   room — комнаты чата (JSON-объект { "<id>": { seq, passedSeq, msgs, ... } }).
 *
 * Чтение — GitHub REST API с условными запросами (If-None-Match по ETag):
 * ответ 304 не расходует лимит GitHub и означает, что данные не менялись.
 * Ответ 200 обновляет кэш инстанса. Поэтому опросы модов почти бесплатны,
 * а после каждой записи (PATCH с токеном) чтение сразу видит свежие данные,
 * без задержки CDN у gist.githubusercontent.com.
 *
 * Настройка: FAKECHECK_GIST_TOKEN (обязательно, scope "gist"), при
 * необходимости FAKECHECK_GIST_OWNER, FAKECHECK_GIST_LOG_ID,
 * FAKECHECK_GIST_ROOM_ID.
 */

const OWNER = process.env.FAKECHECK_GIST_OWNER || "funpaykartoxa-cpu";
const TOKEN = process.env.FAKECHECK_GIST_TOKEN || "";

const FILES = {
  log: {
    id: process.env.FAKECHECK_GIST_LOG_ID || "8f720c698b0242073902e11f2428ed9c",
    filename: "gist-log.json",
  },
  room: {
    id: process.env.FAKECHECK_GIST_ROOM_ID || "c51562f5cd6f6a3a5d0c2cac88cb5f3a",
    filename: "gist-room.json",
  },
};

const locks = new Map();
const cache = new Map(); // which -> { etag, value }

function cfg(which) {
  const c = FILES[which];
  if (!c || !TOKEN || !c.id) return null;
  return c;
}

function enabled(which) {
  return Boolean(cfg(which));
}

/** Сериализация запросов внутри одного инстанса (у Gist нет условной записи). */
async function withLock(name, fn) {
  const prev = locks.get(name) || Promise.resolve();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const chained = prev.then(() => gate);
  locks.set(name, chained);
  await prev;
  try {
    return await fn();
  } finally {
    release();
    if (locks.get(name) === chained) locks.delete(name);
  }
}

function apiHeaders(extra) {
  return Object.assign({
    "Authorization": "Bearer " + TOKEN,
    "Accept": "application/vnd.github+json",
    "User-Agent": "FakeCheckRelay/1.0",
    "X-GitHub-Api-Version": "2022-11-28",
  }, extra || {});
}

function parseContent(c, text, fallback) {
  if (!text || !text.trim()) return fallback;
  try {
    const parsed = JSON.parse(text);
    return parsed == null ? fallback : parsed;
  } catch (e) {
    return fallback;
  }
}

async function read(which, fallback) {
  const c = cfg(which);
  if (!c) return fallback;
  const cached = cache.get(which);
  const headers = { "Cache-Control": "no-cache" };
  if (cached && cached.etag) headers["If-None-Match"] = cached.etag;

  const res = await fetch("https://api.github.com/gists/" + encodeURIComponent(c.id), {
    method: "GET",
    cache: "no-store",
    headers: apiHeaders(headers),
  });
  if (res.status === 304 && cached) {
    return cached.value;
  }
  if (!res.ok) {
    let detail = "";
    try { detail = (await res.text()).slice(0, 200); } catch (e) { detail = ""; }
    throw new Error("GitHub Gist read: HTTP " + res.status + (detail ? " " + detail : ""));
  }
  const data = await res.json();
  const file = data && data.files ? data.files[c.filename] : null;
  if (!file || typeof file.content !== "string") {
    const value = fallback;
    cache.set(which, { etag: res.headers.get("etag") || "", value });
    return value;
  }
  let text = file.content;
  if (file.truncated && file.raw_url) {
    const rawRes = await fetch(file.raw_url + "?cb=" + Date.now(), { cache: "no-store" });
    if (rawRes.ok) text = await rawRes.text();
  }
  const value = parseContent(c, text, fallback);
  cache.set(which, { etag: res.headers.get("etag") || "", value });
  return value;
}

async function writeLocked(c, value) {
  const res = await fetch("https://api.github.com/gists/" + encodeURIComponent(c.id), {
    method: "PATCH",
    headers: apiHeaders({ "Content-Type": "application/json" }),
    body: JSON.stringify({ files: { [c.filename]: { content: JSON.stringify(value) } } }),
  });
  if (!res.ok) {
    let detail = "";
    try { detail = (await res.text()).slice(0, 200); } catch (e) { detail = ""; }
    throw new Error("GitHub Gist write: HTTP " + res.status + (detail ? " " + detail : ""));
  }
  const data = await res.json();
  const file = data && data.files ? data.files[c.filename] : null;
  const etag = res.headers.get("etag") || "";
  if (file && typeof file.content === "string" && !file.truncated) {
    // Ответ PATCH уже содержит новое содержимое — обновляем кэш без лишнего GET.
    cache.set(c.filename === FILES.log.filename ? "log" : "room", {
      etag,
      value: parseContent(c, file.content, value),
    });
  } else {
    cache.delete(c.filename === FILES.log.filename ? "log" : "room");
  }
}

/**
 * Атомарно (в пределах инстанса) прочитать значение, применить mutate и при
 * необходимости записать. mutate получает текущее значение и возвращает
 * { value, result } для записи либо { write: false, result } без записи.
 */
async function update(which, fallback, mutate) {
  const c = cfg(which);
  if (!c) throw new Error("GitHub Gist storage is not configured");
  return withLock(which, async () => {
    // Для записи всегда берём свежую версию из API (без доверия локальному кэшу).
    const current = await read(which, fallback);
    const out = await mutate(current);
    if (out && out.write === false) return out.result;
    await writeLocked(c, out ? out.value : current);
    return out ? out.result : undefined;
  });
}

module.exports = { enabled, read, update };
