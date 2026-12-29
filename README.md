# TG Stream Worker (Docker)

Standalone Go Telegram streaming worker extracted from `hf_space_complete_verified (1).zip` (`tg_stream_worker/`).

## Environment Variables

Copy `worker.sample.env` to `worker.env` (or set these in your platform's dashboard such as EthioDeploy / Koyeb / Render):

```env
MAIN_SERVER_URL=https://your-main-server.example.com
STREAM_SECRET=your_exact_main_server_stream_secret
WORKER_SELF_URL=https://your-worker.example.com
PORT=8080
DEV=false
STREAM_CONCURRENCY=4
STREAM_BUFFER_COUNT=8
STREAM_TIMEOUT_SEC=30
STREAM_MAX_RETRIES=3
```

- `MAIN_SERVER_URL` and `STREAM_SECRET` are **required**.
- Trailing `/` on `MAIN_SERVER_URL` is automatically trimmed in `config/config.go`.
- `API_ID`, `API_HASH`, `BOT_TOKEN`, and `MULTI_TOKEN` are **not** needed here.
- For 256 MB RAM free tiers (like EthioDeploy Free), keep `STREAM_CONCURRENCY=4` and `STREAM_BUFFER_COUNT=8` (or lower) to avoid OOM restarts.

## Run with Docker Compose

```bash
cp worker.sample.env worker.env
# edit worker.env
docker compose up -d --build
```

## Run with Docker CLI

```bash
docker build -t tg-stream-worker .
docker run -d --name tg-stream-worker --restart unless-stopped \
  -p 8080:8080 \
  --env-file worker.env \
  tg-stream-worker
```
