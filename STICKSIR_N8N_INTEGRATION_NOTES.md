# Stick Sir n8n Integration Notes (Future Phase)

Based directly on existing production workflows (`final check.json`, `wasiyyah_youtube_automation_workflow.json`, `wasiyyah_thumbnail_flow.json`, `alhaqq_buffer_automation_workflow.json`, and `zero-cost-yt-automation/SKILL.md`). **No n8n workflows were created or modified in this phase.**

## 1. Reuse Pattern Mapping

| Stage | Existing Pattern | Stick Sir Adaptation |
|---|---|---|
| Wake Render | `Wake Render (Ping 1)` → `Wait 50s` → `Ping 2` → `Retry Ping` → `Wait 30s` → `Final Ping` on `GET /health` (`30s` timeout) | Keep identical `/health` wake ladder; optionally call `GET /api/sticksir/diagnostics` once after wake to check `disk_available_mb` and `merge_worker_busy`. |
| Drive Queue | Folder prefix state machine: `BUILDING_` → `READY_DAY_001_...` → `_CLAIMED_READY_...` → `_UPLOADED_DONE_...` | List folders in `stick_sir_queue`, skip any prefixed `BUILDING_`, `_CLAIMED_`, or `_UPLOADED_DONE_`. |
| Sequential Clip Download & Upload | Loop over sorted `clip_001.mp4..clip_NNN.mp4` (`<5.5 MB` each); `POST .../upload-part?filename={{filename}}` with `contentType: binaryData`, `inputDataFieldName: data`, `timeout: 120000` | Change endpoint to `/api/sticksir/jobs/{{job_id}}/upload-part?filename={{filename}}`. |
| Merge Request | `POST .../merge` (`timeout: 300000`) | `POST /api/sticksir/jobs/{{job_id}}/merge` (consider `timeout: 600000` for 20–30 min / 300 MB videos on 0.1 CPU). |
| Download Final MP4 | `GET {{render_base_url}}{{download_url}}`, `responseFormat: "file"`, `timeout: 300000` | Require **`N8N_DEFAULT_BINARY_DATA_MODE=filesystem`** on Oracle n8n; increase timeout to `600000` for 200–300 MB downloads. |
| Drive Backup + Telegram | Upload MP4 to `final_backup_sticksir`, preserve binary with `Merge` v3 (`mode: chooseBranch, useDataOfInput: 1`), `sendVideo` only if `<= 49 MB` (else HTML text notice with Drive link) | Stick Sir videos (100–300 MB) will almost always exceed Telegram's 49 MB limit — route straight to text notice + Drive link. Always use `parse_mode: "HTML"` and escape `[&<>]`. |
| Claim & Rollback | Rename folder to `_CLAIMED_` before `YouTube Upload (Scheduled)` (`onError: continueErrorOutput`); rollback to `READY_` on failure; rename to `_UPLOADED_DONE_` on success | Verify `GET /youtube/v3/channels?mine=true` matches Stick Sir's `expected_youtube_channel_id` **before** claiming or uploading. |
| Delayed Thumbnail | `POST /webhook/sticksir-long-thumbnail` (`timeout: 15000`) → `Wait 15m` → Drive download `thumbnail.jpg` → `thumbnails/set` | Activate thumbnail webhook flow **before** main publish flow; set `Timezone: Asia/Kolkata` and `Error Workflow: self` manually on both. |
| Cleanup | `DELETE /api/sticksir/jobs/{{job_id}}` (`onError: continueRegularOutput`, `timeout: 30000`) on all exit paths (prod, test, race skip, YT abort, rollback) | Same pattern; safe against active streams (`409` if download still open). |

## 2. Example API Bodies for n8n

- **Upload part:** `POST {{render_base_url}}/api/sticksir/jobs/ss_day_001/upload-part?filename=clip_001.mp4` (`X-API-Key` header, raw binary body).
- **Merge (production 5–30 min):**
```json
{
  "expected_clips": 60,
  "require_audio": true,
  "require_1080p": true,
  "min_duration_seconds": 300,
  "max_duration_seconds": 1800
}
```
- **Merge (short test job):**
```json
{
  "expected_clips": 2,
  "require_audio": true,
  "require_1080p": true,
  "min_duration_seconds": 10,
  "max_duration_seconds": 180
}
```
- **Merge response (`200`):** contains `status`, `namespace`, `job_id`, `download_url`, `size_bytes`, `size_mb`, `duration_seconds`, `width`, `height`, `clips_merged`, `sha256`, `merge_params`.

## 3. Risks & Mitigations for 100–300 MB Videos

- **Large MP4 binary handling in n8n:** Must run with `N8N_DEFAULT_BINARY_DATA_MODE=filesystem`; without it, downloading 300 MB into Node.js RAM crashes n8n. Avoid passing large binaries through `Code` nodes.
- **Render outbound bandwidth:** Free tier has monthly outbound egress limits; repeated failed downloads or duplicate retries on 300 MB files exhaust bandwidth fast. Always back up once to Drive and retry YouTube upload from Drive if needed rather than re-downloading from Render.
- **HTTP request timeouts:** `300s` on merge/download may be tight for 300 MB on 0.1 CPU (especially `-movflags +faststart`). Use `600s` client timeout on merge/download nodes; if Render restarts or request drops, poll `GET /api/sticksir/status/{job_id}` before re-running merge.
- **Cold starts & service restarts:** Render Free sleeps after ~15 min idle and wipes ephemeral `/tmp` + in-memory `sticksir_jobs` on sleep/restart. Complete upload → merge → download → Drive backup in one uninterrupted execution.
- **Interrupted downloads:** `download_tokens` block cleanup during active streams (`DOWNLOAD_STALE_SECONDS=600`). Compare downloaded file size against `size_bytes` (or SHA-256) before deleting the Render job or uploading to YouTube.
- **Duplicate YouTube uploads:** Always claim Drive folder (`_CLAIMED_READY_...`) immediately before YouTube upload, verify `expected_youtube_channel_id`, and rename to `_UPLOADED_DONE_...` only after receiving a valid `videoId`. Keep `enable_youtube_upload: false` for the first end-to-end test.
- **Single-worker lock scope:** `Dockerfile` runs `--workers 1`, so `main.MERGE_LOCK` safely serializes merges across Ghibli, Wasiyyah, Al-Haqq, and Stick Sir **only within one container**. Scaling to multiple workers or replicas would require an external lock/state store (e.g., Redis/Postgres).
