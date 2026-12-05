# Ghibli Concat Engine (Merge-Only Render Service v3.2)

Minimal, production-hardened FastAPI + FFmpeg service for **Render Free Tier (512 MB RAM)** — **n8n** handles Google Drive, Telegram, and YouTube, while **Render** validates and stream-merges `clip_001.mp4...` + `audio_master.m4a` into `final.mp4`.

## Endpoints

1. `GET /health` — Render wakeup / healthcheck (`status: ok` or `503 degraded` if FFmpeg missing)
2. `POST /api/jobs/{job_id}/upload-part?filename=clip_001.mp4` *(Header: `X-API-Key`, raw binary body)* — Auth-first disk stream for `clip_001.mp4..clip_9999.mp4` or `audio_master.m4a` (max `MAX_PART_MB`, default 50 MB)
3. `POST /api/jobs/{job_id}/merge` *(Header: `X-API-Key`, JSON `{video_type, expected_clips, require_audio}`)* — Validates clip sequence, `ffprobe` stream compatibility (including `time_base`), audio/video duration match, runs `ffmpeg -c copy`, and returns `download_url`, `size_bytes`, `duration_seconds`, `sha256` (idempotent when retry params match; `409` if changed)
4. `GET /api/status/{job_id}` *(Header: `X-API-Key`)* — Poll job status (`uploading`, `merging`, `completed`, `failed`)
5. `GET /api/download/{job_id}/video` *(Header: `X-API-Key`)* — Streams `final.mp4` back to n8n
6. `DELETE /api/jobs/{job_id}` *(Header: `X-API-Key`)* — Cleans `/tmp` (`409` if merge/upload/download active)

## Required Drive Input Schemas

- **`_READY.json`** (uploaded last in `Ghibli_Desi_Shorts_Queue/YYYY-MM-DD/`):
  `{ "date": "2026-12-05", "status": "READY", "folders": [{ "name": "Short_1", "folder_id": "...", "type": "short", "clip_count": 8 }] }`
- **`metadata.json`** (in each slot folder):
  `{ "title": "...", "description": "...", "tags": ["tag1", "tag2"] }`
- **`_CLAIMED_<slot>.json` / `_PUBLISHED_<slot>.json`**: Created automatically in Drive to prevent duplicate YouTube uploads across retries. Delete them only if you intentionally want to re-upload a slot.

## Deploy & n8n Setup Notes

1. Push `ghibli-concat-engine` to GitHub and deploy via **New -> Blueprint** on Render.com (Free plan).
2. Set **`API_SECRET_KEY`** (`>= 32` chars, non-placeholder — app fails fast at startup otherwise).
3. On **Oracle n8n**, set **`N8N_DEFAULT_BINARY_DATA_MODE=filesystem`** so 85–120 MB Long-Form MP4 downloads stream on disk without exhausting RAM.
4. Import BOTH n8n workflows:
   - `ghibli_youtube_automation_workflow.json` (Main daily upload pipeline)
   - `ghibli_thumbnail_flow.json` (Dedicated Long-Form thumbnail uploader triggered via webhook after a 15-min processing wait)
5. In the Main workflow:
   - Create a **Header Auth** credential (`Name: X-API-Key`, `Value: <API_SECRET_KEY>`) and attach it to the Render HTTP nodes.
   - Assign Drive, Telegram, and YouTube credentials.
   - Set **`Config`** (`render_base_url`, `thumbnail_webhook_url`, `telegram_chat_id`, `dry_run`) AND set `chatId` inside **`Telegram - Global Error Alert`**.
   - In **Workflow Settings -> Error Workflow**, select this workflow itself so `Error Trigger` fires on failures.
6. Activate `ghibli_thumbnail_flow.json` first so its production webhook URL is live, then activate the main workflow.
