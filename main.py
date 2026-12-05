"""
main.py
Lightweight Merge-Only Render Free Tier (512 MB RAM) service (v3.2).
- Auth-first streaming part uploads via ?filename= with run_in_threadpool disk I/O
- Preserves prior final.mp4 until replacement upload validates & commits
- Upload/Merge/Delete concurrency token tracking under JOBS_LOCK
- Auth-before-body JSON parsing on /merge, strict ASCII clip validation,
  tighter duration tolerance, and idempotent merge param conflict checks
"""

import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import subprocess
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Tuple

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field, ValidationError
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("ghibli-concat-engine")

PLACEHOLDER_SECRETS = {
    "",
    "change-this-to-a-strong-random-secret",
    "replace-with-your-own-random-secret",
    "replace-with-a-32-plus-char-random-secret-key",
}

API_SECRET_KEY = os.getenv("API_SECRET_KEY", "").strip()
JOBS_DIR = Path(os.getenv("JOBS_DIR", "/tmp/ghibli_jobs"))
JOBS_DIR.mkdir(parents=True, exist_ok=True)

JOB_TTL_SECONDS = int(os.getenv("JOB_TTL_SECONDS", "1800"))
FFMPEG_TIMEOUT_SECONDS = int(os.getenv("FFMPEG_TIMEOUT_SECONDS", "180"))
MAX_PART_BYTES = max(1, int(os.getenv("MAX_PART_MB", "50"))) * 1024 * 1024
MAX_JOB_BYTES = max(10, int(os.getenv("MAX_JOB_MB", "500"))) * 1024 * 1024
LONG_FORM_MIN_SECONDS = float(os.getenv("LONG_FORM_MIN_SECONDS", "120"))
DOWNLOAD_STALE_SECONDS = int(os.getenv("DOWNLOAD_STALE_SECONDS", "600"))
ENABLE_DOCS = os.getenv("ENABLE_DOCS", "false").lower() == "true"

JOB_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{4,64}$", re.ASCII)
CLIP_PATTERN = re.compile(r"^clip_([0-9]{3,4})\.mp4$", re.ASCII)

MERGE_LOCK = threading.Lock()
JOBS_LOCK = threading.Lock()
JOBS: Dict[str, Dict[str, Any]] = {}
STOP_EVENT = threading.Event()


def _validate_job_id(job_id: str) -> str:
    if not JOB_ID_PATTERN.fullmatch(job_id):
        raise HTTPException(status_code=400, detail="Invalid job_id format.")
    return job_id


def _validate_part_filename(raw_name: str) -> str:
    clean_name = Path(raw_name).name
    if clean_name == "audio_master.m4a":
        return clean_name
    m = CLIP_PATTERN.fullmatch(clean_name)
    if m and int(m.group(1)) >= 1:
        return clean_name
    raise HTTPException(
        status_code=400,
        detail="Invalid filename. Only clip_001.mp4..clip_9999.mp4 or audio_master.m4a allowed.",
    )


def _is_secret_valid() -> bool:
    return API_SECRET_KEY not in PLACEHOLDER_SECRETS and len(API_SECRET_KEY) >= 32


def verify_api_key(x_api_key: Optional[str] = Header(None)) -> bool:
    if not _is_secret_valid():
        raise HTTPException(status_code=503, detail="API_SECRET_KEY is not configured safely.")
    provided = (x_api_key or "").strip()
    if not provided or not secrets.compare_digest(provided.encode("utf-8"), API_SECRET_KEY.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header.")
    return True


def _prune_stale_tokens(job: Dict[str, Any], key: str, now: float) -> int:
    tokens: Dict[str, float] = job.setdefault(key, {})
    for tok in [t for t, ts in tokens.items() if now - ts > DOWNLOAD_STALE_SECONDS]:
        tokens.pop(tok, None)
    return len(tokens)


def _new_job_record(job_id: str, now: float) -> Dict[str, Any]:
    return {
        "job_id": job_id,
        "status": "uploading",
        "created_at": now,
        "updated_at": now,
        "download_tokens": {},
        "upload_tokens": {},
    }


def purge_expired_jobs() -> int:
    now = time.time()
    purged = 0
    with JOBS_LOCK:
        for jid in list(JOBS.keys()):
            job = JOBS[jid]
            if (
                job.get("status") == "merging"
                or _prune_stale_tokens(job, "download_tokens", now) > 0
                or _prune_stale_tokens(job, "upload_tokens", now) > 0
            ):
                continue
            ref = job.get("updated_at") or job.get("created_at", now)
            if now - float(ref) > JOB_TTL_SECONDS:
                shutil.rmtree(JOBS_DIR / jid, ignore_errors=True)
                JOBS.pop(jid, None)
                purged += 1
        known = set(JOBS.keys())

    for entry in JOBS_DIR.iterdir():
        if entry.is_dir() and entry.name not in known:
            try:
                if now - entry.stat().st_mtime > JOB_TTL_SECONDS:
                    shutil.rmtree(entry, ignore_errors=True)
            except Exception:
                pass
    return purged


def _cleanup_loop() -> None:
    while not STOP_EVENT.wait(300.0):
        try:
            purge_expired_jobs()
        except Exception as exc:
            logger.warning("Cleanup loop error: %s", exc)


@asynccontextmanager
async def lifespan(_: FastAPI):
    if not _is_secret_valid():
        raise RuntimeError(
            "API_SECRET_KEY must be set to a strong non-placeholder secret (>= 32 chars) before startup."
        )
    cleaner = threading.Thread(target=_cleanup_loop, name="ttl-cleaner", daemon=True)
    cleaner.start()
    yield
    STOP_EVENT.set()


app = FastAPI(
    title="Ghibli Concat Engine (Merge-Only)",
    version="3.2.0",
    lifespan=lifespan,
    docs_url="/docs" if ENABLE_DOCS else None,
    redoc_url="/redoc" if ENABLE_DOCS else None,
    openapi_url="/openapi.json" if ENABLE_DOCS else None,
)


class MergeRequest(BaseModel):
    video_type: Literal["short", "long_form"] = "short"
    expected_clips: Optional[int] = Field(None, ge=1, le=200)
    require_audio: bool = True


def _probe_media(path: Path) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    cmd = ["ffprobe", "-v", "error", "-show_streams", "-show_format", "-of", "json", str(path)]
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True, errors="replace", timeout=30, stdin=subprocess.DEVNULL
        )
    except subprocess.TimeoutExpired as exc:
        raise HTTPException(status_code=504, detail=f"ffprobe timed out on {path.name}.") from exc

    if proc.returncode != 0:
        raise HTTPException(status_code=422, detail=f"ffprobe failed for {path.name}: {proc.stderr[-250:]}")
    try:
        data = json.loads(proc.stdout)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"ffprobe returned invalid JSON for {path.name}.") from exc

    streams = data.get("streams", [])
    v_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
    a_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)
    return data.get("format", {}), v_stream, a_stream


def _compute_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


@app.get("/health")
async def health():
    await run_in_threadpool(purge_expired_jobs)
    ffmpeg_ok = bool(shutil.which("ffmpeg") and shutil.which("ffprobe"))
    with JOBS_LOCK:
        now = time.time()
        active = sum(
            1
            for j in JOBS.values()
            if j.get("status") in {"uploading", "merging"}
            or _prune_stale_tokens(j, "upload_tokens", now) > 0
        )
    payload = {"status": "ok" if ffmpeg_ok else "degraded", "ffmpeg_ok": ffmpeg_ok, "active_jobs": active}
    if not ffmpeg_ok:
        return JSONResponse(status_code=503, content=payload)
    return payload


@app.post("/api/jobs/{job_id}/upload-part")
async def upload_part(
    job_id: str,
    request: Request,
    filename: str = Query(..., description="clip_001.mp4..clip_9999.mp4 or audio_master.m4a"),
    _auth: bool = Depends(verify_api_key),
):
    """Stream raw binary part from n8n to disk after upfront auth, size, and concurrency checks."""
    _validate_job_id(job_id)
    clean_name = _validate_part_filename(filename)

    content_len = request.headers.get("content-length")
    if content_len and content_len.isdigit() and int(content_len) > MAX_PART_BYTES:
        raise HTTPException(status_code=413, detail=f"Part exceeds {MAX_PART_BYTES} byte limit.")

    upload_token = uuid.uuid4().hex
    now = time.time()
    job_dir = JOBS_DIR / job_id
    dest_path = job_dir / clean_name

    with JOBS_LOCK:
        existing = JOBS.get(job_id)
        if existing and existing.get("status") == "merging":
            raise HTTPException(status_code=409, detail="Job is currently merging.")
        job = JOBS.setdefault(job_id, _new_job_record(job_id, now))
        _prune_stale_tokens(job, "upload_tokens", now)
        job["upload_tokens"][upload_token] = now
        job["updated_at"] = now

    try:
        def _prepare_dir() -> int:
            job_dir.mkdir(parents=True, exist_ok=True)
            return sum(
                p.stat().st_size
                for p in job_dir.iterdir()
                if p.is_file() and p.name != clean_name and not p.name.endswith(".part")
            )

        existing_bytes = await run_in_threadpool(_prepare_dir)
        if existing_bytes >= MAX_JOB_BYTES:
            raise HTTPException(status_code=413, detail="Job storage exceeds MAX_JOB_MB limit.")

        temp_path = job_dir / f".{clean_name}.{upload_token[:8]}.part"
        total = 0
        fh = await run_in_threadpool(temp_path.open, "wb")
        try:
            async for chunk in request.stream():
                if not chunk:
                    continue
                total += len(chunk)
                if total > MAX_PART_BYTES:
                    raise HTTPException(status_code=413, detail=f"Part exceeds {MAX_PART_BYTES} byte limit.")
                if existing_bytes + total > MAX_JOB_BYTES:
                    raise HTTPException(status_code=413, detail="Total job size exceeds MAX_JOB_MB limit.")
                await run_in_threadpool(fh.write, chunk)
        finally:
            await run_in_threadpool(fh.close)

        if total == 0:
            temp_path.unlink(missing_ok=True)
            raise HTTPException(status_code=400, detail=f"Uploaded file {clean_name} is empty.")

        def _commit_upload() -> None:
            temp_path.replace(dest_path)
            # Invalidate prior rendered outputs only after the replacement part commits cleanly
            (job_dir / "final.mp4").unlink(missing_ok=True)
            (job_dir / "final.partial.mp4").unlink(missing_ok=True)

        await run_in_threadpool(_commit_upload)
    except Exception:
        for p in job_dir.glob(f".{clean_name}.{upload_token[:8]}.part"):
            p.unlink(missing_ok=True)
        raise
    finally:
        with JOBS_LOCK:
            job = JOBS.get(job_id)
            if job:
                job.get("upload_tokens", {}).pop(upload_token, None)
                if job.get("status") in {"completed", "failed"}:
                    dl = job.get("download_tokens", {})
                    up = job.get("upload_tokens", {})
                    created = job.get("created_at", time.time())
                    JOBS[job_id] = _new_job_record(job_id, time.time())
                    JOBS[job_id]["created_at"] = created
                    JOBS[job_id]["download_tokens"] = dl
                    JOBS[job_id]["upload_tokens"] = up
                elif job.get("status") != "merging":
                    job["status"] = "uploading"
                job["updated_at"] = time.time()

    logger.info("[%s] Received %s (%d bytes)", job_id, clean_name, total)
    return {"status": "uploaded", "job_id": job_id, "filename": clean_name, "bytes": total}


def _merge_job_sync(job_id: str, req: MergeRequest) -> Dict[str, Any]:
    job_dir = JOBS_DIR / job_id
    if not job_dir.exists():
        raise HTTPException(status_code=404, detail="Job folder not found. Upload parts first.")

    now = time.time()
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if job and _prune_stale_tokens(job, "upload_tokens", now) > 0:
            raise HTTPException(status_code=409, detail="Part upload is currently in progress.")

    acquired = MERGE_LOCK.acquire(timeout=120)
    if not acquired:
        raise HTTPException(status_code=429, detail="Merge worker busy, retry shortly.")

    partial_mp4 = job_dir / "final.partial.mp4"
    final_mp4 = job_dir / "final.mp4"
    requested_params = req.model_dump()

    try:
        clip_entries: List[Tuple[int, Path]] = []
        for item in job_dir.iterdir():
            if item.is_file():
                m = CLIP_PATTERN.fullmatch(item.name)
                if m and int(m.group(1)) >= 1:
                    clip_entries.append((int(m.group(1)), item))
        clip_entries.sort(key=lambda x: x[0])

        # Idempotent retry only when merge parameters match the existing merged video
        if not clip_entries and final_mp4.exists():
            with JOBS_LOCK:
                existing = JOBS.get(job_id)
                if existing and existing.get("status") == "completed":
                    prev_params = existing.get("merge_params")
                    if prev_params and prev_params != requested_params:
                        raise HTTPException(
                            status_code=409,
                            detail="Job already merged with different parameters; delete or re-upload first.",
                        )
                    snap = dict(existing)
                    snap.pop("download_tokens", None)
                    snap.pop("upload_tokens", None)
                    return snap

            out_fmt, out_v, _ = _probe_media(final_mp4)
            size_bytes = final_mp4.stat().st_size
            return {
                "status": "completed",
                "job_id": job_id,
                "download_url": f"/api/download/{job_id}/video",
                "size_bytes": size_bytes,
                "size_mb": round(size_bytes / (1024 * 1024), 2),
                "duration_seconds": round(float(out_fmt.get("duration") or 0.0), 2),
                "width": int((out_v or {}).get("width") or 0),
                "height": int((out_v or {}).get("height") or 0),
                "sha256": _compute_sha256(final_mp4),
            }

        with JOBS_LOCK:
            now_lock = time.time()
            job = JOBS.setdefault(job_id, _new_job_record(job_id, now_lock))
            if _prune_stale_tokens(job, "upload_tokens", now_lock) > 0:
                raise HTTPException(status_code=409, detail="Part upload is currently in progress.")
            job["status"] = "merging"
            job["updated_at"] = now_lock

        if not clip_entries:
            raise HTTPException(status_code=400, detail="No clip_NNN.mp4 files uploaded for this job.")

        indices = [idx for idx, _ in clip_entries]
        if len(set(indices)) != len(indices):
            raise HTTPException(status_code=422, detail=f"Duplicate clip indices detected: {indices}")
        if indices != list(range(1, len(indices) + 1)):
            raise HTTPException(status_code=422, detail=f"Clip sequence has gaps: {indices}")

        if req.expected_clips is not None and len(clip_entries) != req.expected_clips:
            raise HTTPException(
                status_code=422,
                detail=f"Expected {req.expected_clips} clips, received {len(clip_entries)}.",
            )

        audio_path = job_dir / "audio_master.m4a"
        has_audio = audio_path.exists()
        if req.require_audio and not has_audio:
            raise HTTPException(status_code=422, detail="audio_master.m4a is required but missing.")

        ref_sig: Optional[Tuple[Any, ...]] = None
        total_video_dur = 0.0
        for _, clip_path in clip_entries:
            fmt, v_stream, _ = _probe_media(clip_path)
            if not v_stream:
                raise HTTPException(status_code=422, detail=f"{clip_path.name} has no video stream.")
            sig = (
                v_stream.get("codec_name"),
                v_stream.get("profile"),
                v_stream.get("width"),
                v_stream.get("height"),
                v_stream.get("pix_fmt"),
                v_stream.get("r_frame_rate"),
                v_stream.get("time_base"),
            )
            if ref_sig is None:
                ref_sig = sig
            elif sig != ref_sig:
                raise HTTPException(status_code=422, detail=f"Stream mismatch in {clip_path.name}: {sig} != {ref_sig}")
            total_video_dur += float(v_stream.get("duration") or fmt.get("duration") or 0.0)

        if has_audio:
            a_fmt, _, a_stream = _probe_media(audio_path)
            if not a_stream:
                raise HTTPException(status_code=422, detail="audio_master.m4a has no audio stream.")
            audio_dur = float(a_fmt.get("duration") or a_stream.get("duration") or 0.0)
            if audio_dur <= 0:
                raise HTTPException(status_code=422, detail="audio_master.m4a has zero duration.")
            if total_video_dur > 0 and audio_dur < (total_video_dur - 1.5):
                raise HTTPException(
                    status_code=422,
                    detail=f"audio_master.m4a ({audio_dur:.2f}s) shorter than video ({total_video_dur:.2f}s).",
                )

        clips_txt = job_dir / "clips.txt"
        clips_txt.write_text(
            "ffconcat version 1.0\n" + "\n".join(f"file {p.name}" for _, p in clip_entries) + "\n",
            encoding="utf-8",
        )

        cmd = [
            "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
            "-f", "concat", "-safe", "1", "-i", "clips.txt",
        ]
        if has_audio:
            cmd += ["-i", "audio_master.m4a", "-map", "0:v:0", "-map", "1:a:0", "-c", "copy", "-shortest"]
        else:
            cmd += ["-map", "0:v:0", "-map", "0:a:0?", "-c", "copy"]
        cmd += ["-movflags", "+faststart", partial_mp4.name]

        try:
            proc = subprocess.run(
                cmd, cwd=str(job_dir), capture_output=True, text=True,
                errors="replace", timeout=FFMPEG_TIMEOUT_SECONDS, stdin=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired as exc:
            raise HTTPException(status_code=504, detail="FFmpeg merge timed out.") from exc

        if proc.returncode != 0 or not partial_mp4.exists() or partial_mp4.stat().st_size == 0:
            raise HTTPException(status_code=500, detail=f"FFmpeg concat failed: {proc.stderr[-250:]}")

        out_fmt, out_v, out_a = _probe_media(partial_mp4)
        out_dur = float(out_fmt.get("duration") or 0.0)
        out_w = int((out_v or {}).get("width") or 0)
        out_h = int((out_v or {}).get("height") or 0)
        if not out_v or (req.require_audio and not out_a) or out_dur <= 0:
            raise HTTPException(status_code=500, detail="Merged MP4 failed output validation.")

        dur_tolerance = max(0.5, 0.01 * total_video_dur)
        if total_video_dur > 0 and abs(out_dur - total_video_dur) > dur_tolerance:
            raise HTTPException(
                status_code=500,
                detail=f"Merged duration ({out_dur:.2f}s) deviates from expected ({total_video_dur:.2f}s).",
            )
        if req.video_type == "short" and (out_w > out_h or out_dur > 180.0):
            raise HTTPException(status_code=422, detail=f"Invalid Short output ({out_w}x{out_h}, {out_dur:.1f}s).")
        if req.video_type == "long_form":
            if out_w <= out_h:
                raise HTTPException(status_code=422, detail=f"Invalid Long-Form orientation ({out_w}x{out_h}).")
            if out_dur < LONG_FORM_MIN_SECONDS:
                raise HTTPException(
                    status_code=422,
                    detail=f"Long-Form duration {out_dur:.1f}s is below {LONG_FORM_MIN_SECONDS}s minimum.",
                )

        partial_mp4.replace(final_mp4)

        for _, p in clip_entries:
            p.unlink(missing_ok=True)
        if has_audio:
            audio_path.unlink(missing_ok=True)
        clips_txt.unlink(missing_ok=True)

        size_bytes = final_mp4.stat().st_size
        result = {
            "status": "completed",
            "job_id": job_id,
            "download_url": f"/api/download/{job_id}/video",
            "size_bytes": size_bytes,
            "size_mb": round(size_bytes / (1024 * 1024), 2),
            "duration_seconds": round(out_dur, 2),
            "width": out_w,
            "height": out_h,
            "clips_merged": len(clip_entries),
            "sha256": _compute_sha256(final_mp4),
            "merge_params": requested_params,
        }
        with JOBS_LOCK:
            JOBS[job_id].update(result)
            JOBS[job_id]["updated_at"] = time.time()

        logger.info("[%s] Merge completed: %s MB (%ss)", job_id, result["size_mb"], result["duration_seconds"])
        return result
    except Exception as exc:
        partial_mp4.unlink(missing_ok=True)
        with JOBS_LOCK:
            if job_id in JOBS:
                JOBS[job_id].update(
                    status="failed",
                    error=str(getattr(exc, "detail", exc))[:300],
                    updated_at=time.time(),
                )
        raise
    finally:
        MERGE_LOCK.release()


@app.post("/api/jobs/{job_id}/merge")
async def merge_job(job_id: str, request: Request, _auth: bool = Depends(verify_api_key)):
    """Auth-first merge endpoint: parse JSON only after API key verification."""
    _validate_job_id(job_id)
    try:
        raw_body = await request.json()
        req = MergeRequest.model_validate(raw_body)
    except (ValueError, ValidationError) as exc:
        raise HTTPException(status_code=422, detail=f"Invalid merge request payload: {exc}") from exc
    return await run_in_threadpool(_merge_job_sync, job_id, req)


@app.get("/api/status/{job_id}")
async def job_status(job_id: str, _auth: bool = Depends(verify_api_key)):
    _validate_job_id(job_id)
    await run_in_threadpool(purge_expired_jobs)
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if job:
            snap = dict(job)
            snap.pop("download_tokens", None)
            snap.pop("upload_tokens", None)
            return snap

    final_mp4 = JOBS_DIR / job_id / "final.mp4"
    if final_mp4.exists():
        size_bytes = final_mp4.stat().st_size
        return {
            "status": "completed",
            "job_id": job_id,
            "download_url": f"/api/download/{job_id}/video",
            "size_bytes": size_bytes,
            "size_mb": round(size_bytes / (1024 * 1024), 2),
        }
    raise HTTPException(status_code=404, detail="Job not found")


def _release_download(job_id: str, token: str) -> None:
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if job:
            job.get("download_tokens", {}).pop(token, None)


@app.get("/api/download/{job_id}/video")
def download_video(job_id: str, _auth: bool = Depends(verify_api_key)):
    _validate_job_id(job_id)
    final_mp4 = JOBS_DIR / job_id / "final.mp4"
    token = uuid.uuid4().hex
    now = time.time()

    with JOBS_LOCK:
        if not final_mp4.exists():
            raise HTTPException(status_code=404, detail="Merged video not found or expired.")
        job = JOBS.setdefault(
            job_id,
            {
                "job_id": job_id,
                "status": "completed",
                "created_at": now,
                "updated_at": now,
                "download_tokens": {},
                "upload_tokens": {},
            },
        )
        _prune_stale_tokens(job, "download_tokens", now)
        job.setdefault("download_tokens", {})[token] = now

    return FileResponse(
        final_mp4,
        media_type="video/mp4",
        filename=f"{job_id}.mp4",
        background=BackgroundTask(_release_download, job_id, token),
    )


@app.delete("/api/jobs/{job_id}")
def delete_job(job_id: str, _auth: bool = Depends(verify_api_key)):
    _validate_job_id(job_id)
    now = time.time()
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if job:
            if job.get("status") == "merging":
                raise HTTPException(status_code=409, detail="Merge currently in progress.")
            if _prune_stale_tokens(job, "upload_tokens", now) > 0:
                raise HTTPException(status_code=409, detail="Upload currently in progress.")
            if _prune_stale_tokens(job, "download_tokens", now) > 0:
                raise HTTPException(status_code=409, detail="Download currently in progress.")
        JOBS.pop(job_id, None)
    shutil.rmtree(JOBS_DIR / job_id, ignore_errors=True)
    return {"status": "deleted", "job_id": job_id}
