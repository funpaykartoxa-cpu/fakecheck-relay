# FakeCheck Relay (Render)

Релей журнала проверок и синхронизации чата FakeCheck для бесплатного Render Web Service. Один процесс Node без зависимостей: статика из `public/` и API `/api/checklog`, `/api/room`. Данные хранятся в GitHub Gist, поэтому переживают рестарты и эфемерный диск Render.

## Переменные окружения

| Переменная | Обязательно | Назначение |
|---|---|---|
| `FAKECHECK_GIST_TOKEN` | да | GitHub-токен со scope `gist` (владелец gist-файлов). Без него хранилище in-memory. |
| `FAKECHECK_GIST_OWNER` | нет | Владелец gist, по умолчанию `funpaykartoxa-cpu`. |
| `FAKECHECK_GIST_LOG_ID` | да | id секретного gist для журнала проверок. |
| `FAKECHECK_GIST_ROOM_ID` | да | id секретного gist для комнат чата. |
| `PORT` | задаёт Render | Порт HTTP-сервера. |

## Локальный запуск

```powershell
$env:FAKECHECK_GIST_TOKEN = (gh auth token)
$env:FAKECHECK_GIST_LOG_ID = "<id gist журнала>"
$env:FAKECHECK_GIST_ROOM_ID = "<id gist комнат>"
$env:PORT = "10000"
node server.js
```

Проверка:

- `GET /health` — `{ ok, storage, persistent, uptimeSec }`
- `GET /api/checklog?limit=10` — последние записи журнала
- `GET /api/room?id=<цифры>&after=0&clientId=test` — сообщения комнаты
- `POST /api/room` — `{ id, text, from: "fake"|"real", kind?: "chat"|"end"|"passed", clientId }`

## Render

- Тип: Web Service, runtime Node.
- Build Command: `npm install` (зависимостей нет, можно оставить пустым/`npm ci --omit=dev`).
- Start Command: `node server.js`.
- Health Check Path: `/health`.
- Регион: Frankfurt.
- Instance Type: Free.

После деплоя адрес сервиса вида `https://<name>.onrender.com`. Моды можно перевести на него через `-Dfakecheck.api=https://<name>.onrender.com`, `-Dfakecheck.logapi=https://<name>.onrender.com`, `-Dfcsync.api=https://<name>.onrender.com` (аналогично `expensivefsync`, `voidclientsync`) либо пересборкой с новым адресом.
