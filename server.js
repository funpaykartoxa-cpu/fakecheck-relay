"use strict";

/**
 * FakeCheck relay для Render Web Service.
 *
 * Один процесс Node без внешних зависимостей: раздаёт статику из public/
 * и обслуживает /api/checklog + /api/room теми же обработчиками, что и Vercel.
 * Хранение — GitHub Gist (FAKECHECK_GIST_TOKEN), данные переживают рестарт
 * и эфемерный диск Render. Без токена работает in-memory (только для теста).
 *
 * Render задаёт PORT; локально по умолчанию 10000.
 */

const http = require("http");
const fs = require("fs");
const path = require("path");

const roomHandler = require("./api/room.js");
const checklogHandler = require("./api/checklog.js");

const PUBLIC_DIR = path.join(__dirname, "public");
const PORT = Number(process.env.PORT) || 10000;
const HOST = process.env.HOST || "0.0.0.0";
const STARTED_AT = Date.now();
const MAX_BODY_BYTES = 16 * 1024;

const MIME = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".svg": "image/svg+xml",
  ".ico": "image/x-icon",
};

function storageName() {
  const kvUrl = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || "";
  const kvToken = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
  if (kvUrl && kvToken) return "redis";
  if (process.env.FAKECHECK_GIST_TOKEN) return "gist";
  return "memory";
}

function sendJson(res, code, payload) {
  const body = JSON.stringify(payload);
  res.statusCode = code;
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Cache-Control", "no-store");
  res.end(body);
}

function readBody(req) {
  return new Promise((resolve) => {
    let raw = "";
    let aborted = false;
    req.on("data", (chunk) => {
      raw += chunk;
      if (raw.length > MAX_BODY_BYTES) {
        aborted = true;
        req.destroy();
      }
    });
    req.on("end", () => {
      if (aborted) return resolve({});
      try {
        resolve(JSON.parse(raw || "{}"));
      } catch (e) {
        resolve({});
      }
    });
    req.on("error", () => resolve({}));
  });
}

function healthPayload() {
  const storage = storageName();
  return {
    ok: true,
    service: "fakecheck-relay",
    host: "render",
    storage,
    persistent: storage !== "memory",
    retentionDays: 10,
    uptimeSec: Math.floor((Date.now() - STARTED_AT) / 1000),
    now: Date.now(),
  };
}

function serveStatic(req, res, pathname) {
  let rel = pathname;
  if (rel === "/") rel = "/index.html";
  else if (rel === "/sync" || rel === "/sync.html") rel = "/fakecheck.html";
  else if (rel === "/checks") rel = "/checks.html";

  let decoded;
  try {
    decoded = decodeURIComponent(rel);
  } catch (e) {
    res.statusCode = 400;
    res.end("bad path");
    return;
  }
  const filePath = path.normalize(path.join(PUBLIC_DIR, decoded));
  if (filePath !== PUBLIC_DIR && !filePath.startsWith(PUBLIC_DIR + path.sep)) {
    res.statusCode = 403;
    res.end("forbidden");
    return;
  }
  fs.stat(filePath, (err, stat) => {
    if (err || !stat.isFile()) {
      res.statusCode = 404;
      res.setHeader("Content-Type", "text/plain; charset=utf-8");
      res.end("not found");
      return;
    }
    res.statusCode = 200;
    res.setHeader("Content-Type", MIME[path.extname(filePath).toLowerCase()] || "application/octet-stream");
    res.setHeader("Cache-Control", "no-store");
    if (req.method === "HEAD") {
      res.setHeader("Content-Length", stat.size);
      res.end();
      return;
    }
    fs.createReadStream(filePath).on("error", () => res.end()).pipe(res);
  });
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, "http://localhost");
  } catch (e) {
    res.statusCode = 400;
    res.end("bad request");
    return;
  }

  if (url.pathname === "/health" || url.pathname === "/healthz" || url.pathname === "/api/health") {
    res.setHeader("Access-Control-Allow-Origin", "*");
    sendJson(res, 200, healthPayload());
    return;
  }

  if (url.pathname === "/api/room" || url.pathname === "/api/checklog") {
    const handler = url.pathname === "/api/room" ? roomHandler : checklogHandler;
    req.query = Object.fromEntries(url.searchParams.entries());
    const dispatch = () => {
      Promise.resolve(handler(req, res)).catch((error) => {
        if (!res.headersSent) {
          sendJson(res, 500, { ok: false, error: "server_error", detail: String((error && error.message) || error) });
        } else {
          res.end();
        }
      });
    };
    if (req.method === "POST") {
      readBody(req).then((body) => {
        req.body = body;
        dispatch();
      });
    } else {
      dispatch();
    }
    return;
  }

  if (req.method === "GET" || req.method === "HEAD") {
    serveStatic(req, res, url.pathname);
    return;
  }

  res.statusCode = 405;
  res.setHeader("Content-Type", "text/plain; charset=utf-8");
  res.end("method not allowed");
});

server.listen(PORT, HOST, () => {
  console.log("FakeCheck relay listening on http://" + HOST + ":" + PORT);
  console.log("Storage: " + storageName());
});
