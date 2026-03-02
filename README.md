# Live Dashboard for Streaming CSV Exports

A containerized Node.js backend that streams large CSV exports from PostgreSQL and sends real-time progress updates to clients over WebSockets via Redis Pub/Sub.

## Architecture

- **App (`Node.js + Express + ws`)**
  - HTTP API for starting/listing/downloading exports.
  - WebSocket endpoint for live progress and cancellation.
  - Background worker loop for chunked CSV generation.
- **PostgreSQL**
  - Stores source data (`users`) and export job state (`exports`).
- **Redis**
  - Pub/Sub channel (`export-progress:{exportId}`) for real-time event distribution.

## Features Implemented

- `POST /api/exports` returns `202` and an `exportId`.
- `GET /api/exports` returns last 20 export jobs.
- `GET /api/exports/{exportId}/download` returns generated CSV for completed jobs.
- `GET /health` health check endpoint.
- `ws://localhost:8080/ws/exports/{exportId}` for per-export live updates.
- Progress messages include `processed`, `percentage`, and `etaSeconds`.
- Final completion message includes `downloadUrl`, `fileSize`, and `durationSeconds`.
- Cancellation via WebSocket message `{ "action": "cancel" }`.
- Failure notification with `{ status: "failed", error }`.
- Heartbeat support (WebSocket ping/pong and JSON ping/pong).
- Automatic DB seed with 100,000 users.

## Project Structure

- `docker-compose.yml`
- `Dockerfile`
- `.env.example`
- `seeds/001_init.sql`
- `src/server.js`
- `public/index.html`

## Quick Start

1. From the project root, run:
   - `docker-compose up --build`
2. Open dashboard:
   - `http://localhost:8080`
3. API base:
   - `http://localhost:8080`

## Automated Verification

- Run full end-to-end checks (API + WebSocket + cancel + failure + heartbeat):
  - `npm install`
  - `npm run verify`

## Core Endpoints

- `POST /api/exports`
  - Response: `{ "exportId": "<uuid>" }`
- `GET /api/exports`
  - Response: `{ "exports": [ ... ] }`
- `GET /api/exports/:exportId/download`
  - CSV download when status is completed.
- `GET /health`

WebSocket:
- `ws://localhost:8080/ws/exports/{exportId}`

Client message:
- `{ "action": "cancel" }`

## Environment Variables

See `.env.example`.

Required:
- `PORT`
- `DATABASE_URL`
- `REDIS_URL`

Optional:
- `EXPORT_BATCH_SIZE`
- `EXPORTS_DIR`
- `JWT_SECRET` (documented placeholder only)

## Manual Verification Checklist

- Start stack with `docker-compose up --build`.
- Check services report healthy.
- Trigger export with `POST /api/exports` and capture `exportId`.
- Connect to `ws://localhost:8080/ws/exports/{exportId}` and verify recurring `processing` updates.
- Wait for `completed` message and use `downloadUrl`.
- Verify CSV headers and non-empty body.
- Start another export, send `{ "action": "cancel" }`, verify `cancelled` status.
- Simulate failure (e.g., stop DB during export), verify `failed` message.

## Submission Readiness

- Single-command stack startup with health checks: `docker-compose up`.
- Required artifacts included: `docker-compose.yml`, `Dockerfile`, `.env.example`, `seeds/`, backend source, and dashboard UI.
- Seeded user volume verified at `100000` rows.

## Notes

- CSV generation is chunked (`LIMIT/OFFSET`) and streamed to disk; it does not load all rows into memory.
- Redis Pub/Sub decouples worker progress events from WebSocket broadcasting.
