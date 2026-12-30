"""
main.py
Lightweight Merge-Only Render Free Tier (512 MB RAM) service (v3.3).
- Isolated Ghibli (/api/jobs/...) & Wasiyyah (/api/wasiyyah/jobs/...) namespaces
- Auth-first streaming part uploads via ?filename= with run_in_threadpool disk I/O
- Preserves prior final.mp4 until replacement upload validates & commits
- Supports both muxed-audio clips (Wasiyyah default) and separate/split audio_NNN.m4a
- Upload/Merge/Delete concurrency token tracking under JOBS_LOCK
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
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field, ValidationError, model_validator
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

def _resolve_jobs_dir(env_name: str, default: str) -> Path:
    val = (os.getenv(env_name) or "").strip() or default
    if val in {".", "./", "..", "/"}:
        raise RuntimeError(f"{env_name} must point to a dedicated jobs directory, got {val!r}.")
    return Path(val)


API_SECRET_KEY = os.getenv("API_SECRET_KEY", "").strip()
JOBS_DIR = _resolve_jobs_dir("JOBS_DIR", "/tmp/ghibli_jobs")
WASIYYAH_JOBS_DIR = _resolve_jobs_dir("WASIYYAH_JOBS_DIR", "/tmp/wasiyyah_jobs")
ALHAQQ_JOBS_DIR = _resolve_jobs_dir("ALHAQQ_JOBS_DIR", "/tmp/alhaqq_jobs")
if len({JOBS_DIR.resolve(), WASIYYAH_JOBS_DIR.resolve(), ALHAQQ_JOBS_DIR.resolve()}) != 3:
    raise RuntimeError("JOBS_DIR, WASIYYAH_JOBS_DIR, and ALHAQQ_JOBS_DIR must be distinct directories.")
JOBS_DIR.mkdir(parents=True, exist_ok=True)
WASIYYAH_JOBS_DIR.mkdir(parents=True, exist_ok=True)
ALHAQQ_JOBS_DIR.mkdir(parents=True, exist_ok=True)

JOB_TTL_SECONDS = int(os.getenv("JOB_TTL_SECONDS", "1800"))
FFMPEG_TIMEOUT_SECONDS = int(os.getenv("FFMPEG_TIMEOUT_SECONDS", "180"))
MAX_PART_BYTES = max(1, int(os.getenv("MAX_PART_MB", "50"))) * 1024 * 1024
MAX_JOB_BYTES = max(10, int(os.getenv("MAX_JOB_MB", "500"))) * 1024 * 1024
LONG_FORM_MIN_SECONDS = float(os.getenv("LONG_FORM_MIN_SECONDS", "120"))
WASIYYAH_MIN_SECONDS = float(os.getenv("WASIYYAH_MIN_SECONDS", "60"))
ALHAQQ_MIN_SECONDS = float(os.getenv("ALHAQQ_MIN_SECONDS", "60"))
DOWNLOAD_STALE_SECONDS = int(os.getenv("DOWNLOAD_STALE_SECONDS", "600"))
ENABLE_DOCS = os.getenv("ENABLE_DOCS", "false").lower() == "true"

JOB_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{4,64}$", re.ASCII)
CLIP_PATTERN = re.compile(r"^clip_([0-9]{3,4})\.mp4$", re.ASCII)
AUDIO_PART_PATTERN = re.compile(r"^audio_([0-9]{3,4})\.m4a$", re.ASCII)

MERGE_LOCK = threading.Lock()
JOBS_LOCK = threading.Lock()
JOBS: Dict[str, Dict[str, Any]] = {}
WASIYYAH_JOBS: Dict[str, Dict[str, Any]] = {}
ALHAQQ_JOBS: Dict[str, Dict[str, Any]] = {}
STOP_EVENT = threading.Event()

NAMESPACES: Dict[str, Dict[str, Any]] = {
    "ghibli": {
        "jobs_dir": JOBS_DIR,
        "jobs": JOBS,
        "download_prefix": "/api/download",
        "allow_audio_parts": False,
    },
    "wasiyyah": {
        "jobs_dir": WASIYYAH_JOBS_DIR,
        "jobs": WASIYYAH_JOBS,
        "download_prefix": "/api/wasiyyah/download",
        "allow_audio_parts": True,
    },
    "alhaqq": {
        "jobs_dir": ALHAQQ_JOBS_DIR,
        "jobs": ALHAQQ_JOBS,
        "download_prefix": "/api/alhaqq/download",
        "allow_audio_parts": True,
    },
}


def _validate_job_id(job_id: str) -> str:
    if not JOB_ID_PATTERN.fullmatch(job_id):
        raise HTTPException(status_code=400, detail="Invalid job_id format.")
    return job_id


def _validate_part_filename(raw_name: str, allow_audio_parts: bool = False) -> str:
    clean_name = Path(raw_name).name
    if clean_name == "audio_master.m4a":
        return clean_name
    m = CLIP_PATTERN.fullmatch(clean_name)
    if m and int(m.group(1)) >= 1:
        return clean_name
    if allow_audio_parts:
        am = AUDIO_PART_PATTERN.fullmatch(clean_name)
        if am and int(am.group(1)) >= 1:
            return clean_name
        raise HTTPException(
            status_code=400,
            detail="Invalid filename. Only clip_001.mp4..clip_9999.mp4, audio_001.m4a..audio_9999.m4a, or audio_master.m4a allowed.",
        )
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


def _retire_dir_safely(jobs_dir: Path, name: str, suffix: str) -> Optional[Path]:
    src = jobs_dir / name
    if not src.exists():
        return None
    dest = jobs_dir / f".deleting_{name}_{suffix}"
    try:
        src.replace(dest)
        return dest
    except OSError:
        return src


def purge_expired_jobs() -> int:
    now = time.time()
    purged = 0
    rmtree_targets: List[Path] = []
    batch_tag = uuid.uuid4().hex[:6]
    for ns in NAMESPACES.values():
        jobs_store: Dict[str, Dict[str, Any]] = ns["jobs"]
        jobs_dir: Path = ns["jobs_dir"]
        with JOBS_LOCK:
            for jid in list(jobs_store.keys()):
                job = jobs_store[jid]
                if (
                    job.get("status") == "merging"
                    or _prune_stale_tokens(job, "download_tokens", now) > 0
                    or _prune_stale_tokens(job, "upload_tokens", now) > 0
                ):
                    continue
                ref = job.get("updated_at")
                if ref is None:
                    ref = job.get("created_at", now)
                if now - float(ref) > JOB_TTL_SECONDS:
                    retired = _retire_dir_safely(jobs_dir, jid, batch_tag)
                    if retired is not None:
                        rmtree_targets.append(retired)
                    jobs_store.pop(jid, None)
                    purged += 1
            known = set(jobs_store.keys())

        if jobs_dir.exists():
            for entry in jobs_dir.iterdir():
                if entry.is_dir() and entry.name not in known and not entry.name.startswith(".deleting_"):
                    try:
                        if now - entry.stat().st_mtime > JOB_TTL_SECONDS:
                            retired = _retire_dir_safely(jobs_dir, entry.name, batch_tag)
                            if retired is not None:
                                rmtree_targets.append(retired)
                    except Exception:
                        pass

    for target in rmtree_targets:
        shutil.rmtree(target, ignore_errors=True)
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
    title="Multi-Channel Concat Engine (Merge-Only)",
    version="3.4.0",
    lifespan=lifespan,
    docs_url="/docs" if ENABLE_DOCS else None,
    redoc_url="/redoc" if ENABLE_DOCS else None,
    openapi_url="/openapi.json" if ENABLE_DOCS else None,
)


class MergeRequest(BaseModel):
    video_type: Literal["short", "long_form"] = "short"
    expected_clips: Optional[int] = Field(None, ge=1, le=200)
    require_audio: bool = True


class WasiyyahMergeRequest(BaseModel):
    expected_clips: Optional[int] = Field(None, ge=1, le=200)
    require_audio: bool = True
    require_1080p: bool = True
    min_duration_seconds: Optional[float] = Field(None, ge=10.0, le=1800.0)


class AlHaqqMergeRequest(BaseModel):
    expected_clips: Optional[int] = Field(None, ge=1, le=200)
    require_audio: bool = True
    orientation: Literal["portrait", "landscape", "any"] = "portrait"
    require_1080p: bool = True
    min_duration_seconds: Optional[float] = Field(None, ge=10.0, le=1800.0)
    max_duration_seconds: Optional[float] = Field(None, ge=10.0, le=1800.0)

    @model_validator(mode="after")
    def _validate_duration_bounds(self) -> "AlHaqqMergeRequest":
        if (
            self.min_duration_seconds is not None
            and self.max_duration_seconds is not None
            and self.max_duration_seconds < self.min_duration_seconds
        ):
            raise ValueError("max_duration_seconds cannot be less than min_duration_seconds.")
        return self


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
        per_ns_active: Dict[str, int] = {}
        for ns_key, ns_cfg in NAMESPACES.items():
            per_ns_active[ns_key] = sum(
                1
                for j in ns_cfg["jobs"].values()
                if j.get("status") in {"uploading", "merging"}
                or _prune_stale_tokens(j, "upload_tokens", now) > 0
            )
    payload = {
        "status": "ok" if ffmpeg_ok else "degraded",
        "ffmpeg_ok": ffmpeg_ok,
        "active_jobs": sum(per_ns_active.values()),
        "ghibli_active": per_ns_active["ghibli"],
        "wasiyyah_active": per_ns_active["wasiyyah"],
        "alhaqq_active": per_ns_active["alhaqq"],
        "namespaces": list(NAMESPACES.keys()),
    }
    if not ffmpeg_ok:
        return JSONResponse(status_code=503, content=payload)
    return payload


async def _upload_part_impl(ns_name: str, job_id: str, request: Request, filename: str) -> Dict[str, Any]:
    """Stream raw binary part to disk for the requested namespace after auth and size checks."""
    _validate_job_id(job_id)
    ns = NAMESPACES[ns_name]
    jobs_dir: Path = ns["jobs_dir"]
    jobs_store: Dict[str, Dict[str, Any]] = ns["jobs"]
    clean_name = _validate_part_filename(filename, allow_audio_parts=ns["allow_audio_parts"])

    content_len = request.headers.get("content-length")
    if content_len and content_len.isdigit() and int(content_len) > MAX_PART_BYTES:
        raise HTTPException(status_code=413, detail=f"Part exceeds {MAX_PART_BYTES} byte limit.")

    upload_token = uuid.uuid4().hex
    now = time.time()
    job_dir = jobs_dir / job_id
    dest_path = job_dir / clean_name

    with JOBS_LOCK:
        existing = jobs_store.get(job_id)
        if existing and existing.get("status") == "merging":
            raise HTTPException(status_code=409, detail="Job is currently merging.")
        job = jobs_store.setdefault(job_id, _new_job_record(job_id, now))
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
            if AUDIO_PART_PATTERN.fullmatch(clean_name):
                (job_dir / "_audio_joined.m4a").unlink(missing_ok=True)

        await run_in_threadpool(_commit_upload)
        with JOBS_LOCK:
            job = jobs_store.get(job_id)
            if job:
                if job.get("status") in {"completed", "failed"}:
                    dl = job.get("download_tokens", {})
                    up = job.get("upload_tokens", {})
                    created = job.get("created_at", time.time())
                    now_done = time.time()
                    rec = _new_job_record(job_id, now_done)
                    rec["created_at"] = created
                    rec["download_tokens"] = dl
                    rec["upload_tokens"] = up
                    jobs_store[job_id] = rec
                elif job.get("status") != "merging":
                    job["status"] = "uploading"
                    job["updated_at"] = time.time()
    except Exception:
        for p in job_dir.glob(f".{clean_name}.{upload_token[:8]}.part"):
            p.unlink(missing_ok=True)
        raise
    finally:
        with JOBS_LOCK:
            job = jobs_store.get(job_id)
            if job:
                job.get("upload_tokens", {}).pop(upload_token, None)
                job["updated_at"] = time.time()

    logger.info("[%s/%s] Received %s (%d bytes)", ns_name, job_id, clean_name, total)
    return {"status": "uploaded", "namespace": ns_name, "job_id": job_id, "filename": clean_name, "bytes": total}


@app.post("/api/jobs/{job_id}/upload-part")
async def upload_part(
    job_id: str,
    request: Request,
    filename: str = Query(..., description="clip_001.mp4..clip_9999.mp4 or audio_master.m4a"),
    _auth: bool = Depends(verify_api_key),
):
    return await _upload_part_impl("ghibli", job_id, request, filename)


@app.post("/api/wasiyyah/jobs/{job_id}/upload-part")
async def wasiyyah_upload_part(
    job_id: str,
    request: Request,
    filename: str = Query(..., description="clip_001.mp4..clip_9999.mp4, audio_001.m4a..audio_9999.m4a, or audio_master.m4a"),
    _auth: bool = Depends(verify_api_key),
):
    return await _upload_part_impl("wasiyyah", job_id, request, filename)


@app.post("/api/alhaqq/jobs/{job_id}/upload-part")
async def alhaqq_upload_part(
    job_id: str,
    request: Request,
    filename: str = Query(..., description="clip_001.mp4..clip_9999.mp4, audio_001.m4a..audio_9999.m4a, or audio_master.m4a"),
    _auth: bool = Depends(verify_api_key),
):
    return await _upload_part_impl("alhaqq", job_id, request, filename)


def _concat_audio_parts(job_dir: Path, audio_entries: List[Tuple[int, Path]], audio_path: Path) -> None:
    """Losslessly join split audio_NNN.m4a parts into audio_master.m4a after stream validation."""
    indices = [idx for idx, _ in audio_entries]
    if len(set(indices)) != len(indices):
        raise HTTPException(status_code=422, detail=f"Duplicate audio part indices detected: {indices}")
    if indices != list(range(1, len(indices) + 1)):
        raise HTTPException(status_code=422, detail=f"Audio part sequence has gaps: {indices}")

    ref_sig: Optional[Tuple[Any, ...]] = None
    for _, ap in audio_entries:
        _, _, a_stream = _probe_media(ap)
        if not a_stream:
            raise HTTPException(status_code=422, detail=f"{ap.name} has no audio stream.")
        sig = (
            a_stream.get("codec_name"),
            a_stream.get("profile"),
            a_stream.get("sample_rate"),
            a_stream.get("channels"),
            a_stream.get("channel_layout"),
        )
        if ref_sig is None:
            ref_sig = sig
        elif sig != ref_sig:
            raise HTTPException(status_code=422, detail=f"Audio stream mismatch in {ap.name}: {sig} != {ref_sig}")

    audio_txt = job_dir / "audio_parts.txt"
    audio_tmp = job_dir / "audio_master.partial.m4a"
    audio_txt.write_text(
        "ffconcat version 1.0\n" + "\n".join(f"file {p.name}" for _, p in audio_entries) + "\n",
        encoding="utf-8",
    )
    try:
        try:
            proc = subprocess.run(
                [
                    "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                    "-f", "concat", "-safe", "1", "-i", audio_txt.name, "-c:a", "copy", audio_tmp.name,
                ],
                cwd=str(job_dir), capture_output=True, text=True,
                errors="replace", timeout=FFMPEG_TIMEOUT_SECONDS, stdin=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired as exc:
            raise HTTPException(status_code=504, detail="Audio concat timed out.") from exc
        if proc.returncode != 0 or not audio_tmp.exists() or audio_tmp.stat().st_size == 0:
            raise HTTPException(status_code=500, detail=f"Audio concat failed: {proc.stderr[-250:]}")
        audio_tmp.replace(audio_path)
    finally:
        audio_txt.unlink(missing_ok=True)
        audio_tmp.unlink(missing_ok=True)


def _merge_job_sync(
    ns_name: str,
    job_id: str,
    req: Union[MergeRequest, WasiyyahMergeRequest, AlHaqqMergeRequest],
) -> Dict[str, Any]:
    ns = NAMESPACES[ns_name]
    jobs_dir: Path = ns["jobs_dir"]
    jobs_store: Dict[str, Dict[str, Any]] = ns["jobs"]
    dl_prefix: str = ns["download_prefix"]

    job_dir = jobs_dir / job_id
    if not job_dir.exists():
        raise HTTPException(status_code=404, detail="Job folder not found. Upload parts first.")

    now = time.time()
    with JOBS_LOCK:
        job = jobs_store.get(job_id)
        if job and _prune_stale_tokens(job, "upload_tokens", now) > 0:
            raise HTTPException(status_code=409, detail="Part upload is currently in progress.")

    acquired = MERGE_LOCK.acquire(timeout=120)
    if not acquired:
        raise HTTPException(status_code=429, detail="Merge worker busy, retry shortly.")

    partial_mp4 = job_dir / "final.partial.mp4"
    final_mp4 = job_dir / "final.mp4"
    joined_audio = job_dir / "_audio_joined.m4a"
    requested_params = req.model_dump()

    try:
        clip_entries: List[Tuple[int, Path]] = []
        audio_part_entries: List[Tuple[int, Path]] = []
        for item in job_dir.iterdir():
            if not item.is_file():
                continue
            m = CLIP_PATTERN.fullmatch(item.name)
            if m and int(m.group(1)) >= 1:
                clip_entries.append((int(m.group(1)), item))
            elif ns["allow_audio_parts"]:
                am = AUDIO_PART_PATTERN.fullmatch(item.name)
                if am and int(am.group(1)) >= 1:
                    audio_part_entries.append((int(am.group(1)), item))
        clip_entries.sort(key=lambda x: x[0])
        audio_part_entries.sort(key=lambda x: x[0])

        # Idempotent retry only when merge parameters match the existing merged video
        if not clip_entries and final_mp4.exists():
            with JOBS_LOCK:
                existing = jobs_store.get(job_id)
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
                "namespace": ns_name,
                "job_id": job_id,
                "download_url": f"{dl_prefix}/{job_id}/video",
                "size_bytes": size_bytes,
                "size_mb": round(size_bytes / (1024 * 1024), 2),
                "duration_seconds": round(float(out_fmt.get("duration") or 0.0), 2),
                "width": int((out_v or {}).get("width") or 0),
                "height": int((out_v or {}).get("height") or 0),
                "sha256": _compute_sha256(final_mp4),
            }

        with JOBS_LOCK:
            now_lock = time.time()
            job = jobs_store.setdefault(job_id, _new_job_record(job_id, now_lock))
            if _prune_stale_tokens(job, "upload_tokens", now_lock) > 0:
                raise HTTPException(status_code=409, detail="Part upload is currently in progress.")
            job["status"] = "merging"
            job.pop("error", None)
            job["updated_at"] = now_lock

        if not clip_entries:
            raise HTTPException(status_code=400, detail="No clip_NNN.mp4 files uploaded for this job.")
        if len(clip_entries) > 200:
            raise HTTPException(status_code=422, detail=f"Too many clips ({len(clip_entries)} > 200 max).")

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

        standalone_audio = job_dir / "audio_master.m4a"
        external_audio_path: Optional[Path] = None
        if standalone_audio.exists():
            external_audio_path = standalone_audio
        elif audio_part_entries:
            _concat_audio_parts(job_dir, audio_part_entries, joined_audio)
            external_audio_path = joined_audio
        has_external_audio = external_audio_path is not None

        # Ghibli always uses standalone audio_master.m4a; Wasiyyah supports embedded audio in clips OR standalone/split audio
        if ns_name == "ghibli" and req.require_audio and not has_external_audio:
            raise HTTPException(status_code=422, detail="audio_master.m4a is required but missing.")

        ref_v_sig: Optional[Tuple[Any, ...]] = None
        ref_a_sig: Optional[Tuple[Any, ...]] = None
        total_video_dur = 0.0
        clips_with_audio = 0
        for _, clip_path in clip_entries:
            fmt, v_stream, a_stream = _probe_media(clip_path)
            if not v_stream:
                raise HTTPException(status_code=422, detail=f"{clip_path.name} has no video stream.")
            v_sig = (
                v_stream.get("codec_name"),
                v_stream.get("profile"),
                v_stream.get("width"),
                v_stream.get("height"),
                v_stream.get("pix_fmt"),
                v_stream.get("r_frame_rate"),
                v_stream.get("time_base"),
            )
            if ref_v_sig is None:
                ref_v_sig = v_sig
            elif v_sig != ref_v_sig:
                raise HTTPException(status_code=422, detail=f"Stream mismatch in {clip_path.name}: {v_sig} != {ref_v_sig}")

            v_dur = float(v_stream.get("duration") or fmt.get("duration") or 0.0)
            if not has_external_audio and a_stream is not None:
                clips_with_audio += 1
                a_dur = float(a_stream.get("duration") or fmt.get("duration") or 0.0)
                if req.require_audio and v_dur > 1.5 and a_dur < (v_dur - 1.5):
                    raise HTTPException(
                        status_code=422,
                        detail=f"{clip_path.name} audio ({a_dur:.2f}s) shorter than video ({v_dur:.2f}s).",
                    )
                a_sig = (
                    a_stream.get("codec_name"),
                    a_stream.get("profile"),
                    a_stream.get("sample_rate"),
                    a_stream.get("channels"),
                    a_stream.get("channel_layout"),
                )
                if ref_a_sig is None:
                    ref_a_sig = a_sig
                elif a_sig != ref_a_sig:
                    raise HTTPException(
                        status_code=422,
                        detail=f"Audio stream mismatch in {clip_path.name}: {a_sig} != {ref_a_sig}",
                    )

            # Concat demuxer advances muxed clips by container duration (fmt.duration),
            # while standalone external-audio flows trim video by -shortest against audio_dur.
            if has_external_audio:
                total_video_dur += v_dur
            else:
                total_video_dur += float(fmt.get("duration") or v_dur)

        if not has_external_audio and clips_with_audio > 0 and clips_with_audio != len(clip_entries):
            raise HTTPException(
                status_code=422,
                detail=f"Mixed audio presence across clips ({clips_with_audio}/{len(clip_entries)} have audio).",
            )
        if req.require_audio and not has_external_audio and clips_with_audio == 0:
            raise HTTPException(
                status_code=422,
                detail="No audio found in clips and no audio_master.m4a / audio_NNN.m4a provided.",
            )

        audio_dur: Optional[float] = None
        if external_audio_path is not None:
            a_fmt, _, a_stream = _probe_media(external_audio_path)
            if not a_stream:
                raise HTTPException(status_code=422, detail=f"{external_audio_path.name} has no audio stream.")
            audio_dur = float(a_fmt.get("duration") or a_stream.get("duration") or 0.0)
            if audio_dur <= 0:
                raise HTTPException(status_code=422, detail=f"{external_audio_path.name} has zero duration.")
            if total_video_dur > 0 and audio_dur < (total_video_dur - 1.5):
                raise HTTPException(
                    status_code=422,
                    detail=f"{external_audio_path.name} ({audio_dur:.2f}s) shorter than video ({total_video_dur:.2f}s).",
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
        if external_audio_path is not None:
            cmd += ["-i", external_audio_path.name, "-map", "0:v:0", "-map", "1:a:0", "-c", "copy", "-shortest"]
        elif clips_with_audio == len(clip_entries):
            cmd += ["-map", "0:v:0", "-map", "0:a:0", "-c", "copy"]
        else:
            cmd += ["-map", "0:v:0", "-c", "copy"]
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
        if req.require_audio and out_a is not None:
            out_v_dur = float(out_v.get("duration") or out_dur)
            out_a_dur = float(out_a.get("duration") or out_dur)
            if out_v_dur > 1.5 and out_a_dur < (out_v_dur - max(1.5, 0.02 * out_v_dur)):
                raise HTTPException(
                    status_code=422,
                    detail=f"Merged audio ({out_a_dur:.2f}s) ends prematurely before video ({out_v_dur:.2f}s).",
                )

        expected_dur = (
            min(total_video_dur, audio_dur)
            if (audio_dur is not None and total_video_dur > 0)
            else (audio_dur if audio_dur is not None else total_video_dur)
        )
        dur_tolerance = max(0.5, 0.01 * expected_dur)
        if expected_dur > 0 and abs(out_dur - expected_dur) > dur_tolerance:
            raise HTTPException(
                status_code=422,
                detail=f"Merged duration ({out_dur:.2f}s) deviates from expected ({expected_dur:.2f}s).",
            )

        if isinstance(req, MergeRequest):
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
        elif isinstance(req, AlHaqqMergeRequest):
            if req.orientation == "portrait":
                if out_w <= 0 or out_h <= out_w:
                    raise HTTPException(status_code=422, detail=f"Invalid AlHaqq portrait dimensions ({out_w}x{out_h}).")
                if req.require_1080p and (out_w != 1080 or out_h != 1920):
                    raise HTTPException(status_code=422, detail=f"Expected 1080x1920 for AlHaqq portrait, got {out_w}x{out_h}.")
            elif req.orientation == "landscape":
                if out_h <= 0 or out_w <= out_h:
                    raise HTTPException(status_code=422, detail=f"Invalid AlHaqq landscape dimensions ({out_w}x{out_h}).")
                if req.require_1080p and (out_w != 1920 or out_h != 1080):
                    raise HTTPException(status_code=422, detail=f"Expected 1920x1080 for AlHaqq landscape, got {out_w}x{out_h}.")
            else:
                if req.require_1080p and (out_w, out_h) not in {(1080, 1920), (1920, 1080)}:
                    raise HTTPException(status_code=422, detail=f"Expected 1080x1920 or 1920x1080 for AlHaqq, got {out_w}x{out_h}.")
            effective_dur = min(out_dur, float(out_v.get("duration") or out_dur)) if out_v else out_dur
            min_dur = req.min_duration_seconds if req.min_duration_seconds is not None else ALHAQQ_MIN_SECONDS
            if effective_dur < min_dur:
                raise HTTPException(
                    status_code=422,
                    detail=f"AlHaqq video duration {effective_dur:.1f}s is below {min_dur:.1f}s minimum.",
                )
            if req.max_duration_seconds is not None and out_dur > req.max_duration_seconds:
                raise HTTPException(
                    status_code=422,
                    detail=f"AlHaqq duration {out_dur:.1f}s exceeds {req.max_duration_seconds:.1f}s maximum.",
                )
        else:
            if out_w <= out_h:
                raise HTTPException(status_code=422, detail=f"Invalid Wasiyyah orientation ({out_w}x{out_h}).")
            if req.require_1080p and (out_w != 1920 or out_h != 1080):
                raise HTTPException(status_code=422, detail=f"Expected 1920x1080 for Wasiyyah, got {out_w}x{out_h}.")
            min_dur = req.min_duration_seconds if req.min_duration_seconds is not None else WASIYYAH_MIN_SECONDS
            if out_dur < min_dur:
                raise HTTPException(
                    status_code=422,
                    detail=f"Wasiyyah duration {out_dur:.1f}s is below {min_dur:.1f}s minimum.",
                )

        partial_mp4.replace(final_mp4)

        for _, p in clip_entries:
            p.unlink(missing_ok=True)
        for _, ap in audio_part_entries:
            ap.unlink(missing_ok=True)
        if external_audio_path is not None:
            external_audio_path.unlink(missing_ok=True)
        joined_audio.unlink(missing_ok=True)
        clips_txt.unlink(missing_ok=True)

        size_bytes = final_mp4.stat().st_size
        result = {
            "status": "completed",
            "namespace": ns_name,
            "job_id": job_id,
            "download_url": f"{dl_prefix}/{job_id}/video",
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
            jobs_store[job_id].update(result)
            jobs_store[job_id].pop("error", None)
            jobs_store[job_id]["updated_at"] = time.time()

        logger.info("[%s/%s] Merge completed: %s MB (%ss)", ns_name, job_id, result["size_mb"], result["duration_seconds"])
        return result
    except Exception as exc:
        partial_mp4.unlink(missing_ok=True)
        joined_audio.unlink(missing_ok=True)
        with JOBS_LOCK:
            cur = jobs_store.get(job_id)
            if cur and cur.get("status") == "merging":
                cur.update(
                    status="failed",
                    error=str(getattr(exc, "detail", exc))[:300],
                    updated_at=time.time(),
                )
        raise
    finally:
        MERGE_LOCK.release()


@app.post("/api/jobs/{job_id}/merge")
async def merge_job(job_id: str, request: Request, _auth: bool = Depends(verify_api_key)):
    """Auth-first Ghibli merge endpoint: parse JSON only after API key verification."""
    _validate_job_id(job_id)
    try:
        raw_body = await request.json()
        req = MergeRequest.model_validate(raw_body)
    except (ValueError, ValidationError) as exc:
        raise HTTPException(status_code=422, detail=f"Invalid merge request payload: {exc}") from exc
    return await run_in_threadpool(_merge_job_sync, "ghibli", job_id, req)


@app.post("/api/wasiyyah/jobs/{job_id}/merge")
async def wasiyyah_merge_job(job_id: str, request: Request, _auth: bool = Depends(verify_api_key)):
    """Auth-first Wasiyyah merge endpoint: concatenates muxed 1080p clips (or clips + split audio)."""
    _validate_job_id(job_id)
    try:
        raw_body = await request.json()
        req = WasiyyahMergeRequest.model_validate(raw_body)
    except (ValueError, ValidationError) as exc:
        raise HTTPException(status_code=422, detail=f"Invalid Wasiyyah merge payload: {exc}") from exc
    return await run_in_threadpool(_merge_job_sync, "wasiyyah", job_id, req)


@app.post("/api/alhaqq/jobs/{job_id}/merge")
async def alhaqq_merge_job(job_id: str, request: Request, _auth: bool = Depends(verify_api_key)):
    """Auth-first Al Haqq merge endpoint: concatenates portrait/landscape 1080p muxed clips without 180s short cap."""
    _validate_job_id(job_id)
    try:
        raw_body = await request.json()
        req = AlHaqqMergeRequest.model_validate(raw_body)
    except (ValueError, ValidationError) as exc:
        raise HTTPException(status_code=422, detail=f"Invalid AlHaqq merge payload: {exc}") from exc
    return await run_in_threadpool(_merge_job_sync, "alhaqq", job_id, req)


async def _job_status_impl(ns_name: str, job_id: str) -> Dict[str, Any]:
    _validate_job_id(job_id)
    ns = NAMESPACES[ns_name]
    jobs_dir: Path = ns["jobs_dir"]
    jobs_store: Dict[str, Dict[str, Any]] = ns["jobs"]
    dl_prefix: str = ns["download_prefix"]

    await run_in_threadpool(purge_expired_jobs)
    with JOBS_LOCK:
        job = jobs_store.get(job_id)
        if job:
            snap = dict(job)
            snap.pop("download_tokens", None)
            snap.pop("upload_tokens", None)
            return snap

    final_mp4 = jobs_dir / job_id / "final.mp4"
    if final_mp4.exists():
        size_bytes = final_mp4.stat().st_size
        return {
            "status": "completed",
            "namespace": ns_name,
            "job_id": job_id,
            "download_url": f"{dl_prefix}/{job_id}/video",
            "size_bytes": size_bytes,
            "size_mb": round(size_bytes / (1024 * 1024), 2),
        }
    raise HTTPException(status_code=404, detail="Job not found")


@app.get("/api/status/{job_id}")
async def job_status(job_id: str, _auth: bool = Depends(verify_api_key)):
    return await _job_status_impl("ghibli", job_id)


@app.get("/api/wasiyyah/status/{job_id}")
async def wasiyyah_job_status(job_id: str, _auth: bool = Depends(verify_api_key)):
    return await _job_status_impl("wasiyyah", job_id)


@app.get("/api/alhaqq/status/{job_id}")
async def alhaqq_job_status(job_id: str, _auth: bool = Depends(verify_api_key)):
    return await _job_status_impl("alhaqq", job_id)


def _release_download(ns_name: str, job_id: str, token: str) -> None:
    jobs_store: Dict[str, Dict[str, Any]] = NAMESPACES[ns_name]["jobs"]
    with JOBS_LOCK:
        job = jobs_store.get(job_id)
        if job:
            job.get("download_tokens", {}).pop(token, None)


def _download_video_impl(ns_name: str, job_id: str) -> FileResponse:
    _validate_job_id(job_id)
    ns = NAMESPACES[ns_name]
    final_mp4 = ns["jobs_dir"] / job_id / "final.mp4"
    jobs_store: Dict[str, Dict[str, Any]] = ns["jobs"]
    token = uuid.uuid4().hex
    now = time.time()

    with JOBS_LOCK:
        if not final_mp4.exists():
            raise HTTPException(status_code=404, detail="Merged video not found or expired.")
        job = jobs_store.setdefault(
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
        background=BackgroundTask(_release_download, ns_name, job_id, token),
    )


@app.get("/api/download/{job_id}/video")
def download_video(job_id: str, _auth: bool = Depends(verify_api_key)):
    return _download_video_impl("ghibli", job_id)


@app.get("/api/wasiyyah/download/{job_id}/video")
def wasiyyah_download_video(job_id: str, _auth: bool = Depends(verify_api_key)):
    return _download_video_impl("wasiyyah", job_id)


@app.get("/api/alhaqq/download/{job_id}/video")
def alhaqq_download_video(job_id: str, _auth: bool = Depends(verify_api_key)):
    return _download_video_impl("alhaqq", job_id)


def _delete_job_impl(ns_name: str, job_id: str) -> Dict[str, Any]:
    _validate_job_id(job_id)
    ns = NAMESPACES[ns_name]
    jobs_dir: Path = ns["jobs_dir"]
    jobs_store: Dict[str, Dict[str, Any]] = ns["jobs"]
    now = time.time()
    with JOBS_LOCK:
        job = jobs_store.get(job_id)
        if job:
            if job.get("status") == "merging":
                raise HTTPException(status_code=409, detail="Merge currently in progress.")
            if _prune_stale_tokens(job, "upload_tokens", now) > 0:
                raise HTTPException(status_code=409, detail="Upload currently in progress.")
            if _prune_stale_tokens(job, "download_tokens", now) > 0:
                raise HTTPException(status_code=409, detail="Download currently in progress.")
        jobs_store.pop(job_id, None)
        retired = _retire_dir_safely(jobs_dir, job_id, uuid.uuid4().hex[:6])
    if retired is not None:
        shutil.rmtree(retired, ignore_errors=True)
    return {"status": "deleted", "namespace": ns_name, "job_id": job_id}


@app.delete("/api/jobs/{job_id}")
def delete_job(job_id: str, _auth: bool = Depends(verify_api_key)):
    return _delete_job_impl("ghibli", job_id)


@app.delete("/api/wasiyyah/jobs/{job_id}")
def wasiyyah_delete_job(job_id: str, _auth: bool = Depends(verify_api_key)):
    return _delete_job_impl("wasiyyah", job_id)


@app.delete("/api/alhaqq/jobs/{job_id}")
def alhaqq_delete_job(job_id: str, _auth: bool = Depends(verify_api_key)):
    return _delete_job_impl("alhaqq", job_id)


# Stick Sir isolated API namespace (additive only; zero edits to existing routes or logic)
from sticksir_routes import build_sticksir_router as _build_sticksir_router

app.include_router(
    _build_sticksir_router(
        verify_api_key=verify_api_key,
        merge_lock=MERGE_LOCK,
        jobs_lock=JOBS_LOCK,
        resolve_jobs_dir=_resolve_jobs_dir,
        validate_job_id=_validate_job_id,
        validate_part_filename=_validate_part_filename,
        probe_media=_probe_media,
        compute_sha256=_compute_sha256,
        prune_stale_tokens=_prune_stale_tokens,
        new_job_record=_new_job_record,
        retire_dir_safely=_retire_dir_safely,
        clip_pattern=CLIP_PATTERN,
        audio_part_pattern=AUDIO_PART_PATTERN,
        download_stale_seconds=DOWNLOAD_STALE_SECONDS,
        other_jobs_dirs=(JOBS_DIR, WASIYYAH_JOBS_DIR, ALHAQQ_JOBS_DIR),
    )
)
