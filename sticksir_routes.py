"""
sticksir_routes.py
Isolated, additive FastAPI APIRouter module for the Stick Sir channel.

Design goals:
- Zero modifications to existing channel namespaces (ghibli, wasiyyah, alhaqq).
- Reuses main.py's shared MERGE_LOCK, JOBS_LOCK, auth dependency, validators,
  ffprobe helper, SHA-256 helper, and safe directory retirement helpers.
- Stream-copy FFmpeg concat demuxer only (-c copy -movflags +faststart).
  Never falls back to re-encoding.
- Memory-bounded streaming uploads/downloads and disk-space pre-flight checks
  tailored for Render Free Tier (~512 MB RAM, 0.1 CPU).
"""

import logging
import os
import shutil
import subprocess
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, ValidationError, model_validator
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool

logger = logging.getLogger("sticksir-routes")

NAMESPACE = "sticksir"
_MB = 1024 * 1024


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    return max(minimum, int(raw))


def _env_float(name: str, default: float, minimum: float = 0.0) -> float:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    return max(minimum, float(raw))


def _read_text_safe(path: Path) -> Optional[str]:
    try:
        if path.exists():
            return path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return None
    return None


def _parse_cgroup_mem_mb(paths: List[Path], ignore_huge: bool = False) -> Optional[float]:
    for p in paths:
        raw = _read_text_safe(p)
        if not raw or raw.lower() == "max":
            continue
        try:
            val = int(raw.splitlines()[0].strip())
        except ValueError:
            continue
        if ignore_huge and val >= (1 << 60):
            continue
        if val >= 0:
            return round(val / _MB, 2)
    return None


def _read_process_rss_mb() -> Optional[float]:
    raw = _read_text_safe(Path("/proc/self/status"))
    if not raw:
        return None
    for line in raw.splitlines():
        if line.startswith("VmRSS:"):
            parts = line.split()
            if len(parts) >= 2:
                try:
                    return round(int(parts[1]) / 1024.0, 2)
                except ValueError:
                    return None
    return None


def _detect_temp_fs_info(target_dir: Path) -> Tuple[Optional[str], Optional[bool]]:
    """Inspect Linux /proc/mounts to identify the filesystem backing target_dir."""
    mounts_raw = _read_text_safe(Path("/proc/mounts"))
    if not mounts_raw:
        return None, None
    resolved = str(target_dir.resolve())
    best_mount = ""
    best_fstype: Optional[str] = None
    for line in mounts_raw.splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        mount_point = parts[1].replace("\\040", " ")
        fstype = parts[2]
        if resolved == mount_point or resolved.startswith(mount_point.rstrip("/") + "/") or mount_point == "/":
            if len(mount_point) > len(best_mount):
                best_mount = mount_point
                best_fstype = fstype
    if best_fstype is None:
        return None, None
    memory_backed = best_fstype.lower() in {"tmpfs", "ramfs", "shm", "devtmpfs"}
    return best_fstype, memory_backed


def _dir_usage_bytes(target_dir: Path) -> Optional[int]:
    if not target_dir.exists():
        return 0
    total = 0
    try:
        for root, _, files in os.walk(target_dir):
            for name in files:
                fp = Path(root) / name
                try:
                    total += fp.stat().st_size
                except OSError:
                    continue
        return total
    except OSError:
        return None


def _disk_free_bytes(target_dir: Path) -> Optional[int]:
    try:
        return shutil.disk_usage(target_dir).free
    except OSError:
        return None


def build_sticksir_router(
    *,
    verify_api_key: Callable[..., bool],
    merge_lock: threading.Lock,
    jobs_lock: threading.Lock,
    resolve_jobs_dir: Callable[[str, str], Path],
    validate_job_id: Callable[[str], str],
    validate_part_filename: Callable[..., str],
    probe_media: Callable[[Path], Tuple[Dict[str, Any], Optional[Dict[str, Any]], Optional[Dict[str, Any]]]],
    compute_sha256: Callable[[Path], str],
    prune_stale_tokens: Callable[[Dict[str, Any], str, float], int],
    new_job_record: Callable[[str, float], Dict[str, Any]],
    retire_dir_safely: Callable[[Path, str, str], Optional[Path]],
    clip_pattern: Any,
    audio_part_pattern: Any,
    download_stale_seconds: int,
    other_jobs_dirs: Tuple[Path, ...] = (),
) -> APIRouter:
    """Create the isolated Stick Sir APIRouter reusing existing shared locks and helpers."""
    jobs_dir = resolve_jobs_dir("STICKSIR_JOBS_DIR", "/tmp/sticksir_jobs")
    resolved_self = jobs_dir.resolve()
    for other in other_jobs_dirs:
        if resolved_self == other.resolve():
            raise RuntimeError(
                f"STICKSIR_JOBS_DIR ({resolved_self}) must be distinct from existing channel job directories."
            )
    jobs_dir.mkdir(parents=True, exist_ok=True)

    max_part_mb = _env_int("STICKSIR_MAX_PART_MB", 50, minimum=1)
    max_job_mb = _env_int("STICKSIR_MAX_JOB_MB", 500, minimum=10)
    max_clips = _env_int("STICKSIR_MAX_CLIPS", 600, minimum=1)
    job_ttl_seconds = _env_int("STICKSIR_JOB_TTL_SECONDS", 1800, minimum=60)
    ffmpeg_timeout_seconds = _env_int("STICKSIR_FFMPEG_TIMEOUT_SECONDS", 180, minimum=10)
    default_min_duration = _env_float("STICKSIR_MIN_DURATION_SECONDS", 300.0, minimum=1.0)
    default_max_duration = _env_float("STICKSIR_MAX_DURATION_SECONDS", 1800.0, minimum=1.0)
    disk_safety_margin_mb = _env_int("STICKSIR_DISK_SAFETY_MARGIN_MB", 64, minimum=8)

    max_part_bytes = max_part_mb * _MB
    max_job_bytes = max_job_mb * _MB
    disk_safety_margin_bytes = disk_safety_margin_mb * _MB
    download_prefix = "/api/sticksir/download"

    sticksir_jobs: Dict[str, Dict[str, Any]] = {}
    stop_event = threading.Event()
    cleaner_started = False
    cleaner_init_lock = threading.Lock()

    class StickSirMergeRequest(BaseModel):
        expected_clips: Optional[int] = Field(None, ge=1, le=max_clips)
        require_audio: bool = True
        require_1080p: bool = True
        min_duration_seconds: Optional[float] = Field(None, ge=1.0, le=7200.0)
        max_duration_seconds: Optional[float] = Field(None, ge=1.0, le=7200.0)

        @model_validator(mode="after")
        def _validate_bounds(self) -> "StickSirMergeRequest":
            if (
                self.min_duration_seconds is not None
                and self.max_duration_seconds is not None
                and self.max_duration_seconds < self.min_duration_seconds
            ):
                raise ValueError("max_duration_seconds cannot be less than min_duration_seconds.")
            return self

    def _purge_expired_sticksir_jobs() -> int:
        now = time.time()
        purged = 0
        rmtree_targets: List[Path] = []
        batch_tag = uuid.uuid4().hex[:6]
        with jobs_lock:
            for jid in list(sticksir_jobs.keys()):
                job = sticksir_jobs[jid]
                if (
                    job.get("status") == "merging"
                    or prune_stale_tokens(job, "download_tokens", now) > 0
                    or prune_stale_tokens(job, "upload_tokens", now) > 0
                ):
                    continue
                ref = job.get("updated_at")
                if ref is None:
                    ref = job.get("created_at", now)
                if now - float(ref) > job_ttl_seconds:
                    retired = retire_dir_safely(jobs_dir, jid, batch_tag)
                    if retired is not None:
                        rmtree_targets.append(retired)
                    sticksir_jobs.pop(jid, None)
                    purged += 1
            known = set(sticksir_jobs.keys())

        if jobs_dir.exists():
            for entry in jobs_dir.iterdir():
                if entry.is_dir() and entry.name not in known and not entry.name.startswith(".deleting_"):
                    try:
                        if now - entry.stat().st_mtime > job_ttl_seconds:
                            retired = retire_dir_safely(jobs_dir, entry.name, batch_tag)
                            if retired is not None:
                                rmtree_targets.append(retired)
                    except OSError:
                        pass

        for target in rmtree_targets:
            shutil.rmtree(target, ignore_errors=True)
        return purged

    def _cleanup_loop() -> None:
        while not stop_event.wait(300.0):
            try:
                _purge_expired_sticksir_jobs()
            except Exception as exc:
                logger.warning("[sticksir] Cleanup loop error: %s", exc)

    def _ensure_cleanup_thread() -> None:
        nonlocal cleaner_started
        if cleaner_started:
            return
        with cleaner_init_lock:
            if not cleaner_started:
                t = threading.Thread(target=_cleanup_loop, name="sticksir-ttl-cleaner", daemon=True)
                t.start()
                cleaner_started = True

    def _concat_audio_parts_sticksir(
        job_dir: Path, audio_entries: List[Tuple[int, Path]], audio_path: Path
    ) -> None:
        indices = [idx for idx, _ in audio_entries]
        if len(set(indices)) != len(indices):
            raise HTTPException(status_code=422, detail=f"Duplicate audio part indices detected: {indices}")
        if indices != list(range(1, len(indices) + 1)):
            raise HTTPException(status_code=422, detail=f"Audio part sequence has gaps: {indices}")

        ref_sig: Optional[Tuple[Any, ...]] = None
        for _, ap in audio_entries:
            _, _, a_stream = probe_media(ap)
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
                    errors="replace", timeout=ffmpeg_timeout_seconds, stdin=subprocess.DEVNULL,
                )
            except subprocess.TimeoutExpired as exc:
                raise HTTPException(status_code=504, detail="Stick Sir audio concat timed out.") from exc
            if proc.returncode != 0 or not audio_tmp.exists() or audio_tmp.stat().st_size == 0:
                raise HTTPException(status_code=500, detail=f"Audio concat failed: {proc.stderr[-250:]}")
            audio_tmp.replace(audio_path)
        finally:
            audio_txt.unlink(missing_ok=True)
            audio_tmp.unlink(missing_ok=True)

    def _merge_job_sync(job_id: str, req: StickSirMergeRequest) -> Dict[str, Any]:
        job_dir = jobs_dir / job_id
        if not job_dir.exists():
            raise HTTPException(status_code=404, detail="Job folder not found. Upload parts first.")

        now = time.time()
        with jobs_lock:
            job = sticksir_jobs.get(job_id)
            if job and prune_stale_tokens(job, "upload_tokens", now) > 0:
                raise HTTPException(status_code=409, detail="Part upload is currently in progress.")

        # Reuse shared MERGE_LOCK so Stick Sir never runs concurrently with other channels' merges
        acquired = merge_lock.acquire(timeout=120)
        if not acquired:
            raise HTTPException(status_code=429, detail="Merge worker busy, retry shortly.")

        partial_mp4 = job_dir / "final.partial.mp4"
        final_mp4 = job_dir / "final.mp4"
        joined_audio = job_dir / "_audio_joined.m4a"
        clips_txt = job_dir / "clips.txt"
        requested_params = req.model_dump()
        previous_status: Optional[str] = None
        previous_snapshot: Optional[Dict[str, Any]] = None

        try:
            clip_entries: List[Tuple[int, Path]] = []
            audio_part_entries: List[Tuple[int, Path]] = []
            for item in job_dir.iterdir():
                if not item.is_file():
                    continue
                m = clip_pattern.fullmatch(item.name)
                if m and int(m.group(1)) >= 1:
                    clip_entries.append((int(m.group(1)), item))
                    continue
                am = audio_part_pattern.fullmatch(item.name)
                if am and int(am.group(1)) >= 1:
                    audio_part_entries.append((int(am.group(1)), item))
            clip_entries.sort(key=lambda x: x[0])
            audio_part_entries.sort(key=lambda x: x[0])

            # Idempotent retry when inputs were already cleaned and final.mp4 exists
            if not clip_entries and final_mp4.exists():
                with jobs_lock:
                    existing = sticksir_jobs.get(job_id)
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

                out_fmt, out_v, _ = probe_media(final_mp4)
                size_bytes = final_mp4.stat().st_size
                return {
                    "status": "completed",
                    "namespace": NAMESPACE,
                    "job_id": job_id,
                    "download_url": f"{download_prefix}/{job_id}/video",
                    "size_bytes": size_bytes,
                    "size_mb": round(size_bytes / _MB, 2),
                    "duration_seconds": round(float(out_fmt.get("duration") or 0.0), 2),
                    "width": int((out_v or {}).get("width") or 0),
                    "height": int((out_v or {}).get("height") or 0),
                    "sha256": compute_sha256(final_mp4),
                }

            with jobs_lock:
                now_lock = time.time()
                job = sticksir_jobs.setdefault(job_id, new_job_record(job_id, now_lock))
                if prune_stale_tokens(job, "upload_tokens", now_lock) > 0:
                    raise HTTPException(status_code=409, detail="Part upload is currently in progress.")
                previous_status = job.get("status")
                if previous_status == "completed" and final_mp4.exists():
                    previous_snapshot = dict(job)
                job["status"] = "merging"
                job.pop("error", None)
                job["updated_at"] = now_lock

            if not clip_entries:
                raise HTTPException(status_code=400, detail="No clip_NNN.mp4 files uploaded for this job.")
            if len(clip_entries) > max_clips:
                raise HTTPException(
                    status_code=422, detail=f"Too many clips ({len(clip_entries)} > {max_clips} max)."
                )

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
                external_audio_path = joined_audio
            has_external_audio = external_audio_path is not None

            # Estimate peak coexistence disk usage (inputs + output + safety margin)
            input_bytes = sum(p.stat().st_size for _, p in clip_entries)
            if standalone_audio.exists():
                input_bytes += standalone_audio.stat().st_size
            else:
                input_bytes += sum(p.stat().st_size for _, p in audio_part_entries)
            if input_bytes > max_job_bytes:
                raise HTTPException(
                    status_code=413, detail=f"Total input size exceeds STICKSIR_MAX_JOB_MB ({max_job_mb} MB)."
                )
            free_bytes = _disk_free_bytes(jobs_dir)
            extra_audio_join = sum(p.stat().st_size for _, p in audio_part_entries) if (not standalone_audio.exists() and audio_part_entries) else 0
            required_free = input_bytes + extra_audio_join + disk_safety_margin_bytes
            if free_bytes is not None and free_bytes < required_free:
                raise HTTPException(
                    status_code=507,
                    detail=(
                        f"Insufficient temporary storage for merge: need ~{round(required_free / _MB, 1)} MB "
                        f"free (including {disk_safety_margin_mb} MB margin), have {round(free_bytes / _MB, 1)} MB."
                    ),
                )

            if not standalone_audio.exists() and audio_part_entries:
                _concat_audio_parts_sticksir(job_dir, audio_part_entries, joined_audio)

            ref_v_sig: Optional[Tuple[Any, ...]] = None
            ref_a_sig: Optional[Tuple[Any, ...]] = None
            total_video_dur = 0.0
            clips_with_audio = 0

            for _, clip_path in clip_entries:
                fmt, v_stream, a_stream = probe_media(clip_path)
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
                if v_stream.get("codec_name") != "h264":
                    raise HTTPException(
                        status_code=422,
                        detail=f"Unsupported video codec in {clip_path.name}: {v_stream.get('codec_name')} (expected h264).",
                    )
                if v_stream.get("pix_fmt") != "yuv420p":
                    raise HTTPException(
                        status_code=422,
                        detail=f"Unsupported pixel format in {clip_path.name}: {v_stream.get('pix_fmt')} (expected yuv420p).",
                    )
                if ref_v_sig is None:
                    ref_v_sig = v_sig
                elif v_sig != ref_v_sig:
                    raise HTTPException(
                        status_code=422, detail=f"Video stream mismatch in {clip_path.name}: {v_sig} != {ref_v_sig}"
                    )

                v_dur = float(v_stream.get("duration") or fmt.get("duration") or 0.0)
                if not has_external_audio and a_stream is not None:
                    clips_with_audio += 1
                    if a_stream.get("codec_name") != "aac":
                        raise HTTPException(
                            status_code=422,
                            detail=f"Unsupported audio codec in {clip_path.name}: {a_stream.get('codec_name')} (expected aac).",
                        )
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
                            status_code=422, detail=f"Audio stream mismatch in {clip_path.name}: {a_sig} != {ref_a_sig}"
                        )

                total_video_dur += v_dur if has_external_audio else float(fmt.get("duration") or v_dur)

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
                a_fmt, _, a_stream = probe_media(external_audio_path)
                if not a_stream:
                    raise HTTPException(status_code=422, detail=f"{external_audio_path.name} has no audio stream.")
                if a_stream.get("codec_name") != "aac":
                    raise HTTPException(
                        status_code=422,
                        detail=f"Unsupported external audio codec: {a_stream.get('codec_name')} (expected aac).",
                    )
                audio_dur = float(a_fmt.get("duration") or a_stream.get("duration") or 0.0)
                if audio_dur <= 0:
                    raise HTTPException(status_code=422, detail=f"{external_audio_path.name} has zero duration.")
                if total_video_dur > 0 and audio_dur < (total_video_dur - 1.5):
                    raise HTTPException(
                        status_code=422,
                        detail=f"{external_audio_path.name} ({audio_dur:.2f}s) shorter than video ({total_video_dur:.2f}s).",
                    )

            clips_txt.write_text(
                "ffconcat version 1.0\n" + "\n".join(f"file {p.name}" for _, p in clip_entries) + "\n",
                encoding="utf-8",
            )

            cmd = [
                "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                "-f", "concat", "-safe", "1", "-i", clips_txt.name,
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
                    errors="replace", timeout=ffmpeg_timeout_seconds, stdin=subprocess.DEVNULL,
                )
            except subprocess.TimeoutExpired as exc:
                raise HTTPException(status_code=504, detail="FFmpeg merge timed out.") from exc

            if proc.returncode != 0 or not partial_mp4.exists() or partial_mp4.stat().st_size == 0:
                raise HTTPException(status_code=500, detail=f"FFmpeg concat failed: {proc.stderr[-250:]}")

            out_fmt, out_v, out_a = probe_media(partial_mp4)
            out_dur = float(out_fmt.get("duration") or 0.0)
            out_w = int((out_v or {}).get("width") or 0)
            out_h = int((out_v or {}).get("height") or 0)
            if not out_v or (req.require_audio and not out_a) or out_dur <= 0:
                raise HTTPException(status_code=500, detail="Merged MP4 failed output validation.")

            if out_w <= out_h:
                raise HTTPException(status_code=422, detail=f"Invalid Stick Sir landscape orientation ({out_w}x{out_h}).")
            if req.require_1080p and (out_w != 1920 or out_h != 1080):
                raise HTTPException(
                    status_code=422, detail=f"Expected 1920x1080 for Stick Sir, got {out_w}x{out_h}."
                )

            out_v_dur = float(out_v.get("duration") or out_dur)
            if req.require_audio and out_a is not None:
                out_a_dur = float(out_a.get("duration") or out_dur)
                if out_v_dur > 1.5 and abs(out_a_dur - out_v_dur) > max(1.5, 0.02 * out_v_dur):
                    raise HTTPException(
                        status_code=422,
                        detail=f"Merged audio ({out_a_dur:.2f}s) inconsistent with video ({out_v_dur:.2f}s).",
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

            min_dur = req.min_duration_seconds if req.min_duration_seconds is not None else default_min_duration
            max_dur = req.max_duration_seconds if req.max_duration_seconds is not None else default_max_duration
            if max_dur < min_dur:
                raise HTTPException(
                    status_code=422,
                    detail=f"Effective max_duration_seconds ({max_dur}s) is below min_duration_seconds ({min_dur}s).",
                )
            effective_dur = min(out_dur, out_v_dur)
            if effective_dur < min_dur:
                raise HTTPException(
                    status_code=422,
                    detail=f"Stick Sir duration {effective_dur:.1f}s is below {min_dur:.1f}s minimum.",
                )
            if out_dur > max_dur:
                raise HTTPException(
                    status_code=422,
                    detail=f"Stick Sir duration {out_dur:.1f}s exceeds {max_dur:.1f}s maximum.",
                )

            # Atomic replace preserves any prior completed output until this point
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
                "namespace": NAMESPACE,
                "job_id": job_id,
                "download_url": f"{download_prefix}/{job_id}/video",
                "size_bytes": size_bytes,
                "size_mb": round(size_bytes / _MB, 2),
                "duration_seconds": round(out_dur, 2),
                "width": out_w,
                "height": out_h,
                "clips_merged": len(clip_entries),
                "sha256": compute_sha256(final_mp4),
                "merge_params": requested_params,
            }
            with jobs_lock:
                sticksir_jobs[job_id].update(result)
                sticksir_jobs[job_id].pop("error", None)
                sticksir_jobs[job_id].pop("pending_replacement", None)
                sticksir_jobs[job_id]["updated_at"] = time.time()

            logger.info("[sticksir/%s] Merge completed: %s MB (%ss)", job_id, result["size_mb"], result["duration_seconds"])
            return result
        except Exception as exc:
            partial_mp4.unlink(missing_ok=True)
            joined_audio.unlink(missing_ok=True)
            clips_txt.unlink(missing_ok=True)
            with jobs_lock:
                cur = sticksir_jobs.get(job_id)
                if cur and cur.get("status") == "merging":
                    if previous_snapshot is not None and final_mp4.exists():
                        # Restore previous completed metadata since final.mp4 stayed untouched
                        dl = cur.get("download_tokens", {})
                        up = cur.get("upload_tokens", {})
                        previous_snapshot["download_tokens"] = dl
                        previous_snapshot["upload_tokens"] = up
                        previous_snapshot["last_failed_merge_error"] = str(getattr(exc, "detail", exc))[:300]
                        previous_snapshot["updated_at"] = time.time()
                        sticksir_jobs[job_id] = previous_snapshot
                    else:
                        cur.update(
                            status="failed",
                            error=str(getattr(exc, "detail", exc))[:300],
                            updated_at=time.time(),
                        )
            raise
        finally:
            merge_lock.release()

    def _release_download(job_id: str, token: str) -> None:
        with jobs_lock:
            job = sticksir_jobs.get(job_id)
            if job:
                job.get("download_tokens", {}).pop(token, None)

    router = APIRouter(prefix="/api/sticksir", tags=["sticksir"])

    @router.post("/jobs/{job_id}/upload-part")
    async def sticksir_upload_part(
        job_id: str,
        request: Request,
        filename: str = Query(
            ...,
            description="clip_001.mp4..clip_9999.mp4, audio_001.m4a..audio_9999.m4a, or audio_master.m4a",
        ),
        _auth: bool = Depends(verify_api_key),
    ) -> Dict[str, Any]:
        _ensure_cleanup_thread()
        validate_job_id(job_id)
        clean_name = validate_part_filename(filename, allow_audio_parts=True)

        content_len = request.headers.get("content-length")
        if content_len and content_len.isdigit() and int(content_len) > max_part_bytes:
            raise HTTPException(status_code=413, detail=f"Part exceeds {max_part_bytes} byte limit.")

        upload_token = uuid.uuid4().hex
        now = time.time()
        job_dir = jobs_dir / job_id
        dest_path = job_dir / clean_name

        with jobs_lock:
            existing = sticksir_jobs.get(job_id)
            if existing and existing.get("status") == "merging":
                raise HTTPException(status_code=409, detail="Job is currently merging.")
            job = sticksir_jobs.setdefault(job_id, new_job_record(job_id, now))
            prune_stale_tokens(job, "upload_tokens", now)
            job["upload_tokens"][upload_token] = now
            job["updated_at"] = now

        try:
            def _prepare_dir() -> Tuple[int, Optional[int]]:
                job_dir.mkdir(parents=True, exist_ok=True)
                existing_sz = sum(
                    p.stat().st_size
                    for p in job_dir.iterdir()
                    if p.is_file() and p.name != clean_name and p.name != "final.mp4" and not p.name.endswith(".part")
                )
                return existing_sz, _disk_free_bytes(jobs_dir)

            existing_bytes, free_bytes = await run_in_threadpool(_prepare_dir)
            if existing_bytes >= max_job_bytes:
                raise HTTPException(status_code=413, detail=f"Job storage exceeds STICKSIR_MAX_JOB_MB ({max_job_mb} MB).")
            if free_bytes is not None and free_bytes < disk_safety_margin_bytes:
                raise HTTPException(
                    status_code=507,
                    detail=f"Insufficient temporary storage ({round(free_bytes / _MB, 1)} MB free).",
                )

            temp_path = job_dir / f".{clean_name}.{upload_token[:8]}.part"
            total = 0
            fh = await run_in_threadpool(temp_path.open, "wb")
            try:
                async for chunk in request.stream():
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > max_part_bytes:
                        raise HTTPException(status_code=413, detail=f"Part exceeds {max_part_bytes} byte limit.")
                    if existing_bytes + total > max_job_bytes:
                        raise HTTPException(
                            status_code=413, detail=f"Total job size exceeds STICKSIR_MAX_JOB_MB ({max_job_mb} MB)."
                        )
                    await run_in_threadpool(fh.write, chunk)
            finally:
                await run_in_threadpool(fh.close)

            if total == 0:
                temp_path.unlink(missing_ok=True)
                raise HTTPException(status_code=400, detail=f"Uploaded file {clean_name} is empty.")

            def _commit_upload() -> None:
                # Preserve existing completed final.mp4 until replacement merge validates cleanly
                temp_path.replace(dest_path)
                (job_dir / "final.partial.mp4").unlink(missing_ok=True)
                if audio_part_pattern.fullmatch(clean_name):
                    (job_dir / "_audio_joined.m4a").unlink(missing_ok=True)

            await run_in_threadpool(_commit_upload)
            with jobs_lock:
                job = sticksir_jobs.get(job_id)
                if job and job.get("status") != "merging":
                    if job.get("status") == "completed" and (job_dir / "final.mp4").exists():
                        job["pending_replacement"] = True
                    else:
                        job["status"] = "uploading"
                    job["updated_at"] = time.time()
        except Exception:
            for p in job_dir.glob(f".{clean_name}.{upload_token[:8]}.part"):
                p.unlink(missing_ok=True)
            raise
        finally:
            with jobs_lock:
                job = sticksir_jobs.get(job_id)
                if job:
                    job.get("upload_tokens", {}).pop(upload_token, None)
                    job["updated_at"] = time.time()

        logger.info("[sticksir/%s] Received %s (%d bytes)", job_id, clean_name, total)
        return {
            "status": "uploaded",
            "namespace": NAMESPACE,
            "job_id": job_id,
            "filename": clean_name,
            "bytes": total,
        }

    @router.post("/jobs/{job_id}/merge")
    async def sticksir_merge_job(
        job_id: str,
        request: Request,
        _auth: bool = Depends(verify_api_key),
    ) -> Dict[str, Any]:
        _ensure_cleanup_thread()
        validate_job_id(job_id)
        try:
            raw_body = await request.json()
            req = StickSirMergeRequest.model_validate(raw_body)
        except (ValueError, ValidationError) as exc:
            raise HTTPException(status_code=422, detail=f"Invalid Stick Sir merge payload: {exc}") from exc
        return await run_in_threadpool(_merge_job_sync, job_id, req)

    @router.get("/status/{job_id}")
    async def sticksir_job_status(
        job_id: str,
        _auth: bool = Depends(verify_api_key),
    ) -> Dict[str, Any]:
        _ensure_cleanup_thread()
        validate_job_id(job_id)
        await run_in_threadpool(_purge_expired_sticksir_jobs)
        with jobs_lock:
            job = sticksir_jobs.get(job_id)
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
                "namespace": NAMESPACE,
                "job_id": job_id,
                "download_url": f"{download_prefix}/{job_id}/video",
                "size_bytes": size_bytes,
                "size_mb": round(size_bytes / _MB, 2),
            }
        raise HTTPException(status_code=404, detail="Job not found")

    @router.get("/download/{job_id}/video")
    def sticksir_download_video(
        job_id: str,
        _auth: bool = Depends(verify_api_key),
    ) -> FileResponse:
        _ensure_cleanup_thread()
        validate_job_id(job_id)
        final_mp4 = jobs_dir / job_id / "final.mp4"
        token = uuid.uuid4().hex
        now = time.time()
        with jobs_lock:
            if not final_mp4.exists():
                raise HTTPException(status_code=404, detail="Merged video not found or expired.")
            job = sticksir_jobs.setdefault(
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
            prune_stale_tokens(job, "download_tokens", now)
            job.setdefault("download_tokens", {})[token] = now

        return FileResponse(
            final_mp4,
            media_type="video/mp4",
            filename=f"{job_id}.mp4",
            background=BackgroundTask(_release_download, job_id, token),
        )

    @router.delete("/jobs/{job_id}")
    def sticksir_delete_job(
        job_id: str,
        _auth: bool = Depends(verify_api_key),
    ) -> Dict[str, Any]:
        _ensure_cleanup_thread()
        validate_job_id(job_id)
        now = time.time()
        with jobs_lock:
            job = sticksir_jobs.get(job_id)
            if job:
                if job.get("status") == "merging":
                    raise HTTPException(status_code=409, detail="Merge currently in progress.")
                if prune_stale_tokens(job, "upload_tokens", now) > 0:
                    raise HTTPException(status_code=409, detail="Upload currently in progress.")
                if prune_stale_tokens(job, "download_tokens", now) > 0:
                    raise HTTPException(status_code=409, detail="Download currently in progress.")
            sticksir_jobs.pop(job_id, None)
            retired = retire_dir_safely(jobs_dir, job_id, uuid.uuid4().hex[:6])
        if retired is not None:
            shutil.rmtree(retired, ignore_errors=True)
        return {"status": "deleted", "namespace": NAMESPACE, "job_id": job_id}

    @router.get("/diagnostics")
    async def sticksir_diagnostics(
        _auth: bool = Depends(verify_api_key),
    ) -> Dict[str, Any]:
        _ensure_cleanup_thread()
        await run_in_threadpool(_purge_expired_sticksir_jobs)

        ffmpeg_ok = bool(shutil.which("ffmpeg"))
        ffprobe_ok = bool(shutil.which("ffprobe"))

        mem_limit_mb = _parse_cgroup_mem_mb(
            [Path("/sys/fs/cgroup/memory.max"), Path("/sys/fs/cgroup/memory/memory.limit_in_bytes")],
            ignore_huge=True,
        )
        mem_current_mb = _parse_cgroup_mem_mb(
            [Path("/sys/fs/cgroup/memory.current"), Path("/sys/fs/cgroup/memory/memory.usage_in_bytes")],
            ignore_huge=False,
        )
        proc_rss_mb = _read_process_rss_mb()

        disk_total_mb: Optional[float] = None
        disk_used_mb: Optional[float] = None
        disk_avail_mb: Optional[float] = None
        try:
            du = shutil.disk_usage(jobs_dir)
            disk_total_mb = round(du.total / _MB, 2)
            disk_used_mb = round(du.used / _MB, 2)
            disk_avail_mb = round(du.free / _MB, 2)
        except OSError:
            pass

        fs_type, mem_backed = _detect_temp_fs_info(jobs_dir)
        temp_bytes = await run_in_threadpool(_dir_usage_bytes, jobs_dir)
        temp_usage_mb = round(temp_bytes / _MB, 2) if temp_bytes is not None else None

        now = time.time()
        with jobs_lock:
            active_jobs = sum(
                1
                for j in sticksir_jobs.values()
                if j.get("status") in {"uploading", "merging"}
                or prune_stale_tokens(j, "upload_tokens", now) > 0
            )

        return {
            "status": "ok" if (ffmpeg_ok and ffprobe_ok) else "degraded",
            "namespace": NAMESPACE,
            "ffmpeg_available": ffmpeg_ok,
            "ffprobe_available": ffprobe_ok,
            "memory_limit_mb": mem_limit_mb,
            "memory_current_mb": mem_current_mb,
            "process_memory_mb": proc_rss_mb,
            "disk_total_mb": disk_total_mb,
            "disk_used_mb": disk_used_mb,
            "disk_available_mb": disk_avail_mb,
            "temp_fs_type": fs_type,
            "temp_storage_memory_backed": mem_backed,
            "provider_quota_note": (
                "disk_*_mb reflects OS-reported capacity of the filesystem backing STICKSIR_JOBS_DIR, "
                "not any unexposed provider-enforced disk quota."
            ),
            "sticksir_temp_usage_mb": temp_usage_mb,
            "active_jobs": active_jobs,
            "merge_worker_busy": merge_lock.locked(),
            "max_part_mb": max_part_mb,
            "max_job_mb": max_job_mb,
            "max_clips": max_clips,
            "job_ttl_seconds": job_ttl_seconds,
            "ffmpeg_timeout_seconds": ffmpeg_timeout_seconds,
            "min_duration_seconds": default_min_duration,
            "max_duration_seconds": default_max_duration,
            "disk_safety_margin_mb": disk_safety_margin_mb,
        }

    return router
