# Multi-Channel Concat Engine (Merge-Only Render Service v3.4)

Minimal, production-hardened FastAPI + FFmpeg service for **Render Free Tier (512 MB RAM)** — **n8n** handles Google Drive, Telegram, YouTube, and Buffer, while **Render** validates and stream-merges video/audio parts in isolated namespaces (`ghibli`, `wasiyyah`, and `alhaqq`).

## Endpoints

### Ghibli Channel (`/api/jobs/...`)
1. `GET /health` — Render wakeup / healthcheck (`status: ok`, `ghibli_active`, `wasiyyah_active`, `alhaqq_active`, or `503 degraded` if FFmpeg missing)
2. `POST /api/jobs/{job_id}/upload-part?filename=clip_001.mp4` *(Header: `X-API-Key`, raw binary body)* — Auth-first disk stream for `clip_001.mp4..clip_9999.mp4` or `audio_master.m4a` (max `MAX_PART_MB`, default 50 MB)
3. `POST /api/jobs/{job_id}/merge` *(Header: `X-API-Key`, JSON `{video_type, expected_clips, require_audio}`)* — Validates clip sequence, `ffprobe` stream compatibility (including `time_base`), audio/video duration match, runs `ffmpeg -c copy`, and returns `download_url`, `size_bytes`, `duration_seconds`, `sha256` (idempotent when retry params match; `409` if changed)
4. `GET /api/status/{job_id}` *(Header: `X-API-Key`)* — Poll job status (`uploading`, `merging`, `completed`, `failed`)
5. `GET /api/download/{job_id}/video` *(Header: `X-API-Key`)* — Streams `final.mp4` back to n8n
6. `DELETE /api/jobs/{job_id}` *(Header: `X-API-Key`)* — Cleans `/tmp` (`409` if merge/upload/download active)

### Wasiyyah Channel (`/api/wasiyyah/...`)
1. `POST /api/wasiyyah/jobs/{job_id}/upload-part?filename=clip_001.mp4` — Isolated `/tmp/wasiyyah_jobs` disk stream accepting `clip_001.mp4..clip_9999.mp4` (muxed video+audio chunks), optional `audio_001.m4a..audio_9999.m4a`, or `audio_master.m4a`
2. `POST /api/wasiyyah/jobs/{job_id}/merge` *(JSON `{expected_clips, require_audio, require_1080p, min_duration_seconds}`)* — Losslessly merges muxed 1080p clips (or concatenates split audio parts + video clips), verifies stream compatibility & duration (`>= WASIYYAH_MIN_SECONDS`, default `60s`), and returns `/api/wasiyyah/download/{job_id}/video`
3. `GET /api/wasiyyah/status/{job_id}` — Poll Wasiyyah job status
4. `GET /api/wasiyyah/download/{job_id}/video` — Streams final Wasiyyah MP4 back to n8n
5. `DELETE /api/wasiyyah/jobs/{job_id}` — Cleans `/tmp/wasiyyah_jobs/{job_id}`

### Al Haqq Facebook Channel (`/api/alhaqq/...`)
1. `POST /api/alhaqq/jobs/{job_id}/upload-part?filename=clip_001.mp4` — Isolated `/tmp/alhaqq_jobs` disk stream accepting `clip_001.mp4..clip_9999.mp4`, optional `audio_001.m4a..audio_9999.m4a`, or `audio_master.m4a`
2. `POST /api/alhaqq/jobs/{job_id}/merge` *(JSON `{expected_clips, require_audio, orientation, require_1080p, min_duration_seconds, max_duration_seconds}`)* — Losslessly merges vertical (`1080x1920` default) or landscape (`1920x1080`) muxed clips without a 180s short duration cap (`>= ALHAQQ_MIN_SECONDS`, default `60s`), and returns `/api/alhaqq/download/{job_id}/video`
3. `GET /api/alhaqq/status/{job_id}` — Poll Al Haqq job status
4. `GET /api/alhaqq/download/{job_id}/video` — Streams final Al Haqq MP4 back to n8n
5. `DELETE /api/alhaqq/jobs/{job_id}` — Cleans `/tmp/alhaqq_jobs/{job_id}`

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
4. Import n8n workflows:
   - Ghibli: `ghibli_youtube_automation_workflow.json` + `ghibli_thumbnail_flow.json`
   - Wasiyyah: `wasiyyah_transcript_intake_workflow.json` + `wasiyyah_youtube_automation_workflow.json` + `wasiyyah_thumbnail_flow.json`
5. In ALL workflows after import:
   - Open **Workflow Settings -> Error Workflow** and select **the workflow itself** (otherwise `Error Trigger -> Telegram` will never fire!).
   - Assign Google Drive, Telegram, and channel-specific YouTube OAuth credentials.
   - For Render `X-API-Key`, set `render_api_key` in **`Config`** (or bind a shared **Header Auth** credential across Render HTTP nodes).
   - Activate webhook flows (`ghibli_thumbnail_flow.json`, `wasiyyah_thumbnail_flow.json`) BEFORE activating the main scheduled pipelines.
