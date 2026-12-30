# Stick Sir Resource & Non-Regression Test Report

> **Important Distinction:** All results below were measured **locally on Windows (Python 3.10.11, FastAPI 0.141.1, httpx 0.28.1, psutil 7.2.2, local FFmpeg)** using synthetic test media. **No tests have been run on live Render Free Tier (512 MB RAM / 0.1 CPU) yet.**

## 1. Functional & Non-Regression Test Results (16 / 16 PASS)

| Test | Result | Evidence |
|---|---|---|
| Existing 16 routes preserved | **PASS** | `/health`, Ghibli (5), Wasiyyah (5), Al-Haqq (5) intact |
| Stick Sir 6 routes registered | **PASS** | All `/api/sticksir/...` routes verified via `APIRouter` |
| `/health` unchanged | **PASS** | `namespaces: ["ghibli", "wasiyyah", "alhaqq"]`, `ffmpeg_ok: true` |
| Auth rejection (all 6 endpoints + wrong key) | **PASS** | `[401, 401, 401, 401, 401, 401, 401]` |
| Bad `job_id`, traversal filename, empty upload | **PASS** | `400`, `400`, `400` |
| Sequential binary clip upload | **PASS** | `200`, `namespace: "sticksir"` |
| Stream-copy merge & post-merge validation | **PASS** | `1920x1080`, `10.02s`, `10.93 MB` |
| Temp input cleanup after merge | **PASS** | Only `['final.mp4']` remained |
| Idempotent merge retry / changed params | **PASS** | Same params `200` (same SHA-256), changed params `409` |
| Download SHA-256 integrity | **PASS** | Exact match (`11,461,176` bytes) |
| Replacement upload preserves prior `final.mp4` | **PASS** | Bad 720p replacement returned `422`; prior SHA-256 preserved |
| Cross-channel isolation | **PASS** | Ghibli/Wasiyyah/Al-Haqq status `404`; Wasiyyah `DELETE` did not touch Stick Sir `final.mp4` |
| Delete + `404` after cleanup | **PASS** | `200` delete, `404` status, dir removed |
| Missing clip gap (`clip_001`, `clip_003`) | **PASS** | `422`: `Clip sequence has gaps: [1, 3]` |
| Invalid non-MP4 media | **PASS** | `422`: `moov atom not found` |
| Existing Wasiyyah namespace regression | **PASS** | Upload 2×5s, merge (`10.02s`), delete all `200` |
| Diagnostics & shared `MERGE_LOCK` reflection | **PASS** | `merge_worker_busy: true` while `main.MERGE_LOCK` held; `false` when released; no secrets leaked |

## 2. Synthetic Large Merge Benchmarks (Local)

Base synthetic clip: `1920×1080`, `30 FPS`, H.264 High `yuv420p` (`~7.8 Mbps`, GOP 30), AAC stereo `48 kHz` (`128 kbps`), `5 s` duration = **`5.47 MB`** (`5,731,080` bytes). Inputs were staged inside a temporary test directory and merged through `POST /api/sticksir/jobs/{id}/merge` (with peak RSS and folder bytes sampled every 20 ms via `psutil`).

| Target | Clips | Input MB | Output MB | Merge Time | Peak FFmpeg RSS | Peak Backend RSS | Peak Temp Disk | Video / Audio Dur | Cleanup |
|---|---|---|---|---|---|---|---|---|---|
| ~50 MB | 9 | 49.19 | 49.18 | **2.43 s** | **27.07 MB** | **76.15 MB** | 98.37 MB | 45.00 s / 45.02 s | OK |
| ~100 MB | 18 | 98.38 | 98.36 | **4.77 s** | **27.55 MB** | **76.18 MB** | 196.74 MB | 90.00 s / 90.02 s | OK |
| ~200 MB | 37 | 202.23 | 202.19 | **8.30 s** | **27.93 MB** | **76.20 MB** | 404.41 MB | 185.00 s / 185.02 s | OK |
| ~300 MB | 55 | 300.61 | 300.55 | **12.60 s** | **27.37 MB** | **76.25 MB** | 601.15 MB | 275.00 s / 275.02 s | OK |

### Key Observations
1. **Flat RAM footprint:** Peak FFmpeg RSS stayed constant at **27–28 MB** and Python backend RSS stayed flat at **76.15–76.25 MB** (+0.10 MB across 50→300 MB). Stream-copy merging fits comfortably within 512 MB RAM as long as `/tmp` is **disk-backed**.
2. **2× Temp Disk Spike:** Peak temp storage equals **input + output** (`601.15 MB` for a 300 MB video). **After deploying to Render, call `GET /api/sticksir/diagnostics` immediately** to verify `temp_fs_type` and `temp_storage_memory_backed`. If Render mounts `/tmp` as `tmpfs`, 300 MB merges will OOM a 512 MB container; keep clip jobs smaller or add disk/alternative storage.
3. **Render CPU caveat:** Local NVMe/CPU ran 55 `ffprobe`s + FFmpeg concat + `-movflags +faststart` + SHA-256 in `12.60 s`. On Render Free **0.1 CPU**, expect **substantially longer wall time** (potentially 60–180+ s for 300 MB with `+faststart` rewrite + 55–60 `ffprobe` calls). Monitor `STICKSIR_FFMPEG_TIMEOUT_SECONDS` (default `180 s`) and HTTP client timeouts after deploy.
4. **Test-suite note:** `fastapi` locally is `0.141.1` (lazy `_IncludedRouter`), while `requirements.txt` pins `>=0.120.0,<0.130.0` (standard flattened routes). Both support `APIRouter` identically.
