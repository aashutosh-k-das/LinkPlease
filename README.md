# LinkPlease

Instagram DM automation service. Listens for webhook events from Pseudogram, matches comments against keyword rules, and sends DMs via the Pseudogram API — with rate limiting, deduplication, retries, and crash-safe durability.

## Architecture

```
Webhook POST /webhook
    │
    ├─ HMAC-SHA256 signature verify
    ├─ Dedup via processed_events (DB unique constraint)
    ├─ Upsert comment row
    └─ asyncio.create_task(run_matching)
            │
            └─ Per-rule: INSERT dm_sends (UNIQUE constraint blocks duplicates)

Worker Loop (asyncio background task)
    └─ Poll dm_sends WHERE status IN ('pending','queued') AND dm_id IS NULL
       ├─ Token bucket rate limiter (10 req / 60s)
       ├─ POST /v1/dm/send with Idempotency-Key
       ├─ 200/202 → store dm_id, status='queued'
       ├─ 429    → respect Retry-After header
       ├─ 500    → exponential backoff, max 5 attempts
       └─ 400    → mark failed, no retry

Reconciliation Loop (asyncio background task)
    └─ Poll dm_sends WHERE status='queued' AND dm_id IS NOT NULL
       └─ GET /v1/dm/{dm_id} every 3s → update to 'delivered' or 'failed'
```

**All state lives in SQLite.** If the process restarts, no queued work is lost and no DM is double-sent (Idempotency-Key protects against that).

## Stack

| Layer | Technology |
|---|---|
| Web framework | FastAPI (async) |
| Database | SQLite via SQLAlchemy (async) + aiosqlite |
| Background work | asyncio tasks + DB-backed queue |
| HTTP client | httpx (async) |
| Deploy target | Render (single web service + persistent disk) |

## Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness check |
| `POST` | `/webhook` | Receives Pseudogram webhook events |
| `POST` | `/rules` | Create a keyword → DM rule |
| `GET` | `/stats` | `{sent, failed, queued, duplicates_blocked}` |

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run locally

```bash
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

Expose to the internet for webhook delivery (tunnelmole example):
```bash
npx tunnelmole 8000
```

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `PSEUDOGRAM_API_KEY` | (hardcoded fallback) | API key from /v1/keygen |
| `PSEUDOGRAM_SIGNATURE_SECRET` | (email fallback) | HMAC secret — **use your email, not the API key** (see FAILURES.md §1) |
| `DATABASE_URL` | `sqlite+aiosqlite:///linkplease.db` | Use `sqlite+aiosqlite:////data/linkplease.db` on Render |

## Deploy to Render

1. Push to GitHub
2. Create a new **Web Service** in Render, link the repo
3. Render picks up `render.yaml` automatically — it provisions a 1 GB persistent disk at `/data`
4. Set env vars: `PSEUDOGRAM_API_KEY`, `PSEUDOGRAM_SIGNATURE_SECRET`, `DATABASE_URL=sqlite+aiosqlite:////data/linkplease.db`
5. Deploy — the worker and reconciliation loops start automatically with the app

> ⚠️ Single replica only. SQLite cannot handle concurrent writers across multiple instances. Use Postgres for horizontal scaling.

## Real-world observed behaviour

See [FAILURES.md](./FAILURES.md) for 11 documented findings from live testing against the mock API, including:
- The HMAC secret is the **email**, not the API key
- The API returns **HTTP 200** (not 202) on acceptance
- The `sent + failed + queued` invariant held across 130+ polling intervals in a 500-event simulation with zero drift

## Simulation test

```bash
python3 test_simulation.py --webhook-url https://YOUR_TUNNEL_URL/webhook
```

Registers rules, fires 500 events, waits for queue drain, and prints a diff against the truth endpoint.
