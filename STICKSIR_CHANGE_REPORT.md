# Stick Sir Change Report (Phase 1)

## 1. Files Created
- [sticksir_routes.py](./sticksir_routes.py) — Isolated FastAPI `APIRouter` implementing all 6 `/api/sticksir/...` endpoints, Stick Sir-only env config, disk capacity pre-flight checks, replacement-safe `final.mp4` preservation, isolated TTL cleaner thread, and `/api/sticksir/diagnostics`.
- [STICKSIR_API_DOCUMENTATION.md](./STICKSIR_API_DOCUMENTATION.md)
- [STICKSIR_RESOURCE_TEST_REPORT.md](./STICKSIR_RESOURCE_TEST_REPORT.md)
- [STICKSIR_N8N_INTEGRATION_NOTES.md](./STICKSIR_N8N_INTEGRATION_NOTES.md)
- [STICKSIR_CHANGE_REPORT.md](./STICKSIR_CHANGE_REPORT.md)

## 2. Files Modified
- [main.py](./main.py) — Appended **24 lines** at EOF (lines 1041–1064) importing `build_sticksir_router` and registering it via `app.include_router(...)`, passing existing shared `verify_api_key`, `MERGE_LOCK`, `JOBS_LOCK`, helpers, patterns, and other channel job dirs.

### Pre-Existing Uncommitted User Change (Preserved Untouched)
- `.nojekyll` had 1 pre-existing uncommitted modification before this task started; it was **not** modified or reverted.

## 3. Existing Production-Code Diff Summary (`git diff main.py`)
- **Existing lines removed:** **0**
- **Existing lines modified:** **0**
- **New lines appended at EOF:** **24** (lines 1041–1064)
- **Untouched files:** `Dockerfile`, `requirements.txt`, `render.yaml`, `.env`, `.env.example`, `README.md`, all n8n workflow JSONs, all existing channel endpoints/variables/auth/limits.

## 4. Existing Endpoint Preservation
Verified programmatically via FastAPI route inspection and live `TestClient`:
- `/health` (`GET`) — unchanged (`namespaces: ["ghibli", "wasiyyah", "alhaqq"]`)
- `/api/jobs/{job_id}/upload-part` (`POST`), `/merge` (`POST`), `/api/status/{job_id}` (`GET`), `/api/download/{job_id}/video` (`GET`), `/api/jobs/{job_id}` (`DELETE`)
- `/api/wasiyyah/jobs/{job_id}/upload-part` (`POST`), `/merge` (`POST`), `/api/wasiyyah/status/{job_id}` (`GET`), `/api/wasiyyah/download/{job_id}/video` (`GET`), `/api/wasiyyah/jobs/{job_id}` (`DELETE`) — regression smoke test PASSED
- `/api/alhaqq/jobs/{job_id}/upload-part` (`POST`), `/merge` (`POST`), `/api/alhaqq/status/{job_id}` (`GET`), `/api/alhaqq/download/{job_id}/video` (`GET`), `/api/alhaqq/jobs/{job_id}` (`DELETE`)

## 5. Remaining Limitations
- Not yet tested on live Render Free Tier (512 MB RAM / 0.1 CPU); `/tmp` backing (`tmpfs` vs disk) and true available disk must be checked via `GET /api/sticksir/diagnostics` right after deployment.
- Peak temp disk usage is **~2× output size** (`601 MB` for a 300 MB video).
- `MERGE_LOCK` and `sticksir_jobs` are process-local (`--workers 1` in `Dockerfile`); horizontal scaling would require external locking/state.
- `Dockerfile` does not pre-create `/tmp/sticksir_jobs` (created automatically at runtime inside `/tmp`). Verify `appuser` write access via diagnostics post-deploy.
- FFmpeg wall time on Render Free 0.1 CPU will be slower than local NVMe benchmarks; `+faststart` on 300 MB may require raising `STICKSIR_FFMPEG_TIMEOUT_SECONDS` if observed near 180 s.
- No live n8n workflow, Drive folder, or GitHub/Render deployment was executed.

## 6. Rollback Instructions
To revert cleanly to the pre-Stick-Sir baseline (leaving `.nojekyll` untouched):
1. Remove the appended Stick Sir registration block (lines 1041–1064) from `main.py` — or run `git checkout -- main.py`.
2. Delete `sticksir_routes.py` (and optionally the 4 `STICKSIR_*.md` documentation files).
3. Verify `git diff main.py` is empty and restart/redeploy if previously deployed.
