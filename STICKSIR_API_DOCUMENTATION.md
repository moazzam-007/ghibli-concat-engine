# Stick Sir API Documentation

Isolated FastAPI namespace (`sticksir`) added to `ghibli-concat-engine` via [sticksir_routes.py](./sticksir_routes.py). All endpoints require the existing `X-API-Key` header verified by `main.py:verify_api_key` **before** request bodies or upload streams are processed.

## Base Prefix & Storage
- **Prefix:** `/api/sticksir`
- **Temporary Directory:** `STICKSIR_JOBS_DIR` (default `/tmp/sticksir_jobs`, auto-created at runtime, enforced distinct from `JOBS_DIR`, `WASIYYAH_JOBS_DIR`, `ALHAQQ_JOBS_DIR`)
- **Existing Channels:** `ghibli` (`/api/jobs/...`), `wasiyyah` (`/api/wasiyyah/...`), `alhaqq` (`/api/alhaqq/...`), and `/health` remain unchanged.

## Optional Stick Sir Environment Variables

| Variable | Default | Notes |
|---|---|---|
| `STICKSIR_JOBS_DIR` | `/tmp/sticksir_jobs` | Isolated directory for Stick Sir jobs |
| `STICKSIR_MAX_PART_MB` | `50` | Max upload part size (`413` above limit) |
| `STICKSIR_MAX_JOB_MB` | `500` | Max total input size per job (`413` above limit) |
| `STICKSIR_MAX_CLIPS` | `600` | Stick Sir-only clip cap (global `main.py` cap `200` untouched) |
| `STICKSIR_JOB_TTL_SECONDS` | `1800` | Stale job expiration window (30 min) |
| `STICKSIR_FFMPEG_TIMEOUT_SECONDS` | `180` | Max FFmpeg concat runtime (`504` on timeout) |
| `STICKSIR_MIN_DURATION_SECONDS` | `300` | Default min merged duration (override per request for test jobs) |
| `STICKSIR_MAX_DURATION_SECONDS` | `1800` | Default max merged duration (30 min) |
| `STICKSIR_DISK_SAFETY_MARGIN_MB` | `64` | Extra free-space reserve required during upload/merge |

*(Do not change existing global env vars or `API_SECRET_KEY`.)*

---

## Endpoints

### 1. Upload Part
`POST /api/sticksir/jobs/{job_id}/upload-part?filename=clip_001.mp4`
- **Headers:** `X-API-Key: <API_SECRET_KEY>`
- **Body:** Raw binary stream (do not load full video into RAM; streamed directly to `.{filename}.{token}.part` and atomically renamed on completion).
- **Allowed `filename`:** `clip_001.mp4..clip_9999.mp4`, `audio_001.m4a..audio_9999.m4a`, or `audio_master.m4a`.
- **Allowed `job_id`:** `^[A-Za-z0-9_-]{4,64}$`.
- **Replacement Safety:** Uploading replacement clips preserves any previously validated `final.mp4` until the new merge succeeds.
- **Response (`200`):**
```json
{
  "status": "uploaded",
  "namespace": "sticksir",
  "job_id": "sticksir_day_001",
  "filename": "clip_001.mp4",
  "bytes": 5731080
}
```
- **Errors:** `400` (invalid `job_id`/filename/empty), `401` (auth), `409` (merge active), `413` (part/job limit), `507` (insufficient disk free).

### 2. Merge (Stream-Copy Only)
`POST /api/sticksir/jobs/{job_id}/merge`
- **Headers:** `X-API-Key`, `Content-Type: application/json`
- **Request Body:**
```json
{
  "expected_clips": 60,
  "require_audio": true,
  "require_1080p": true,
  "min_duration_seconds": 300,
  "max_duration_seconds": 1800
}
```
*(All fields optional; `min_duration_seconds` accepts `>= 1.0` for explicit short test jobs; omitted bounds fall back to `STICKSIR_MIN_DURATION_SECONDS` / `STICKSIR_MAX_DURATION_SECONDS`.)*
- **Pre-merge checks:** contiguous `1..N` clip numbering, no duplicates/gaps, `expected_clips` match, `<= STICKSIR_MAX_CLIPS`, coexistence disk-space check (`input_bytes + optional_audio_join + safety_margin`), `ffprobe` validation on every clip (`h264`, `yuv420p`, matching profile/resolution/fps/`time_base`, consistent `aac` audio when muxed). Uses shared `main.MERGE_LOCK` (`429` if busy after 120s).
- **FFmpeg mode:** `concat` demuxer with `-c copy -movflags +faststart`. **Never** falls back to re-encoding.
- **Post-merge checks:** non-empty readable MP4, landscape `1920x1080` (when `require_1080p`), required audio present, audio/video duration consistency, expected-duration tolerance, min/max duration bounds, SHA-256 checksum. Removes raw input clips on success while retaining `final.mp4`.
- **Idempotency:** Retrying after inputs are cleaned returns `200` with the same output when `merge_params` match; returns `409` if parameters changed.
- **Response (`200`):**
```json
{
  "status": "completed",
  "namespace": "sticksir",
  "job_id": "sticksir_day_001",
  "download_url": "/api/sticksir/download/sticksir_day_001/video",
  "size_bytes": 315149517,
  "size_mb": 300.55,
  "duration_seconds": 275.02,
  "width": 1920,
  "height": 1080,
  "clips_merged": 55,
  "sha256": "<64-hex-sha256>",
  "merge_params": {
    "expected_clips": 55,
    "require_audio": true,
    "require_1080p": true,
    "min_duration_seconds": 300.0,
    "max_duration_seconds": 1800.0
  }
}
```
- **Errors:** `400` (no clips), `401` (auth), `404` (job missing), `409` (upload active or mismatched idempotent retry), `413` (`STICKSIR_MAX_JOB_MB`), `422` (validation mismatch), `429` (shared merge worker busy), `500` (FFmpeg error), `504` (timeout), `507` (insufficient disk space).

### 3. Job Status
`GET /api/sticksir/status/{job_id}`
- Runs Stick Sir-only TTL cleanup, returns job state (`uploading`, `merging`, `completed`, `failed`), or `404`. Never exposes internal token maps or other namespaces.

### 4. Download Final MP4
`GET /api/sticksir/download/{job_id}/video`
- Streams `final.mp4` via Starlette `FileResponse` (`video/mp4`) with `download_tokens` protection preventing concurrent `DELETE` or TTL purge during active streaming.

### 5. Delete / Cleanup Job
`DELETE /api/sticksir/jobs/{job_id}`
- Returns `409` if merging, uploading, or downloading. Retires directory safely under `JOBS_LOCK` and removes it outside the lock. Scoped strictly to `STICKSIR_JOBS_DIR`.

### 6. Authenticated Diagnostics
`GET /api/sticksir/diagnostics`
- Returns actual OS/cgroup measurements without secrets, env secret values, or unrelated channel data:
```json
{
  "status": "ok",
  "namespace": "sticksir",
  "ffmpeg_available": true,
  "ffprobe_available": true,
  "memory_limit_mb": null,
  "memory_current_mb": null,
  "process_memory_mb": null,
  "disk_total_mb": 0.0,
  "disk_used_mb": 0.0,
  "disk_available_mb": 0.0,
  "temp_fs_type": null,
  "temp_storage_memory_backed": null,
  "provider_quota_note": "disk_*_mb reflects OS-reported capacity of the filesystem backing STICKSIR_JOBS_DIR, not any unexposed provider-enforced disk quota.",
  "sticksir_temp_usage_mb": 0.0,
  "active_jobs": 0,
  "merge_worker_busy": false,
  "max_part_mb": 50,
  "max_job_mb": 500,
  "max_clips": 600,
  "job_ttl_seconds": 1800,
  "ffmpeg_timeout_seconds": 180,
  "min_duration_seconds": 300.0,
  "max_duration_seconds": 1800.0,
  "disk_safety_margin_mb": 64
}
```
*(Linux Render returns cgroup v1/v2 memory metrics, `/proc/self/status` `VmRSS`, and `/proc/mounts` `temp_fs_type` + `temp_storage_memory_backed`; Windows local dev returns `null` for Linux-only metrics.)*
