"""In-app PSARC → sloppak converter (+ optional Demucs stem split).

Exposes a single-worker background job queue over REST + WebSocket:

    POST /api/plugins/sloppak_converter/enqueue   body: {filename, split}
    GET  /api/plugins/sloppak_converter/jobs
    WS   /ws/plugins/sloppak_converter/events

Conversion work happens in a thread pool (not the asyncio loop), streaming
progress back to every connected client via `loop.call_soon_threadsafe`.
"""

from __future__ import annotations

import asyncio
import sys
import time
import traceback
import uuid
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

# lib/ is already on sys.path via server.py, but be defensive for reload cases.
_LIB = Path(__file__).resolve().parents[2] / "lib"
if str(_LIB) not in sys.path:
    sys.path.insert(0, str(_LIB))

from sloppak_convert import (  # noqa: E402
    convert_psarc_to_sloppak,
    split_sloppak_stems,
    demucs_available,
    sanitize_stem,
)


# ── Check demucs availability at module load ─────────────────────────────────

# Print status message about demucs availability
if not demucs_available():
    # Check if demucs server is configured
    _config_dir = Path(os.environ.get("CONFIG_DIR", "/config"))
    _config_path = _config_dir / "config.json"
    _server_url = None
    try:
        if _config_path.exists():
            import json
            _cfg = json.loads(_config_path.read_text())
            _server_url = _cfg.get("demucs_server_url")
    except Exception:
        pass
    
    if _server_url:
        print(f"[sloppak_converter] Local demucs not available — using configured server ({_server_url})")
    else:
        print("[sloppak_converter] Local demucs not available — stem splitting will be skipped. Configure a demucs server in Settings for stem support.")


# ── Module state ──────────────────────────────────────────────────────────────

# {job_id: {...}}
_jobs: dict[str, dict] = {}
_queue: "asyncio.Queue[str]" = None  # type: ignore[assignment]
_ws_clients: set[WebSocket] = set()
_loop: asyncio.AbstractEventLoop | None = None
_worker_task: asyncio.Task | None = None
_context: dict = {}


def _now() -> float:
    return time.time()


def _public_job(job: dict) -> dict:
    """Strip internal fields before pushing to clients."""
    return {k: v for k, v in job.items() if not k.startswith("_")}


async def _broadcast(event: dict) -> None:
    dead = []
    for ws in list(_ws_clients):
        try:
            await ws.send_json(event)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _ws_clients.discard(ws)


def _schedule_broadcast(event: dict) -> None:
    """Thread-safe: enqueue a broadcast onto the event loop."""
    if _loop is None:
        return
    try:
        asyncio.run_coroutine_threadsafe(_broadcast(event), _loop)
    except Exception:
        pass


def _update_job(job_id: str, **fields) -> None:
    job = _jobs.get(job_id)
    if not job:
        return
    job.update(fields)
    _schedule_broadcast({"type": "job_update", "job": _public_job(job)})


def _make_progress_cb(job_id: str):
    """Build a progress_cb closure for sloppak_convert. Called from worker thread."""
    def cb(fraction: float, stage: str, message: str) -> None:
        job = _jobs.get(job_id)
        if not job:
            return
        # Use call_soon_threadsafe to hop back to the loop for broadcast.
        if _loop is None:
            return
        def _apply():
            job["progress"] = float(fraction)
            job["stage"] = stage
            job["message"] = message
            asyncio.create_task(_broadcast({"type": "job_update", "job": _public_job(job)}))
        _loop.call_soon_threadsafe(_apply)
    return cb


# ── Worker ────────────────────────────────────────────────────────────────────

def _run_job_sync(job: dict) -> None:
    """Synchronous body of one conversion job — runs in the thread pool."""
    filename = job["filename"]
    split = bool(job.get("split", False))

    get_dlc = _context.get("get_dlc_dir")
    dlc_root: Path | None = get_dlc() if callable(get_dlc) else None
    if not dlc_root:
        raise RuntimeError("DLC folder is not configured")

    psarc_path = dlc_root / filename
    if not psarc_path.exists():
        raise FileNotFoundError(f"source PSARC not found: {filename}")

    # Generated sloppaks live under DLC_DIR/sloppak/ to keep them separate.
    out_dir = dlc_root / "sloppak"
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = sanitize_stem(psarc_path.stem.replace("_p", "").replace("_m", ""))
    out_path = out_dir / f"{stem}.sloppak"

    progress_cb = _make_progress_cb(job["id"])
    convert_psarc_to_sloppak(psarc_path, out_path, as_dir=False, progress_cb=progress_cb)

    if split:
        if not demucs_available():
            progress_cb(0.9, "packing",
                        "Demucs not installed — skipped stem split")
            job["demucs_skipped"] = True
        else:
            # Split takes up the second half of the progress bar conceptually,
            # but the CLI call is opaque so we just emit stage updates.
            def split_cb(f, s, m):
                # Remap 0..1 onto 0.5..1 so the bar keeps moving.
                progress_cb(0.5 + 0.5 * f, s, m)
            split_sloppak_stems(out_path, progress_cb=split_cb,
                                base_frac=0.0, span_frac=1.0)

    job["output_path"] = str(out_path)


async def _worker_loop() -> None:
    while True:
        job_id = await _queue.get()
        job = _jobs.get(job_id)
        if not job:
            continue
        if job.get("state") == "cancelled":
            continue

        _update_job(job_id, state="running", started_at=_now(),
                    progress=0.0, stage="starting", message="")

        try:
            await asyncio.get_event_loop().run_in_executor(None, _run_job_sync, job)
            _update_job(job_id, state="done", progress=1.0, stage="done",
                        message="Conversion complete", finished_at=_now())
        except Exception as e:
            tb = traceback.format_exc()
            print(f"[sloppak_converter] job {job_id} failed: {tb}")
            _update_job(job_id, state="error", stage="error",
                        message=str(e), finished_at=_now())


# ── FastAPI setup ─────────────────────────────────────────────────────────────

def setup(app: FastAPI, context: dict) -> None:
    global _queue, _loop, _worker_task, _context
    _context = context
    _queue = asyncio.Queue()

    @app.on_event("startup")
    async def _start_worker():
        global _loop, _worker_task
        _loop = asyncio.get_event_loop()
        _worker_task = asyncio.create_task(_worker_loop())
        print("[sloppak_converter] worker started")

    @app.post("/api/plugins/sloppak_converter/enqueue")
    async def enqueue(data: dict):
        filename = data.get("filename", "").strip()
        split = bool(data.get("split", True))
        if not filename:
            return {"error": "filename required"}

        # Refuse if an in-progress job already targets this file.
        for j in _jobs.values():
            if j["filename"] == filename and j["state"] in ("queued", "running"):
                return {"error": "already queued", "job_id": j["id"]}

        job_id = uuid.uuid4().hex[:8]
        job = {
            "id": job_id,
            "filename": filename,
            "split": split,
            "state": "queued",
            "progress": 0.0,
            "stage": "queued",
            "message": "",
            "output_path": "",
            "demucs_skipped": False,
            "created_at": _now(),
            "started_at": None,
            "finished_at": None,
        }
        _jobs[job_id] = job
        await _queue.put(job_id)
        await _broadcast({"type": "job_update", "job": _public_job(job)})
        return {"ok": True, "job_id": job_id}

    @app.get("/api/plugins/sloppak_converter/jobs")
    def list_jobs():
        return {
            "jobs": [_public_job(j) for j in _jobs.values()],
            "demucs_available": demucs_available(),
        }

    @app.delete("/api/plugins/sloppak_converter/jobs/{job_id}")
    def cancel_job(job_id: str):
        job = _jobs.get(job_id)
        if not job:
            return {"error": "not found"}
        if job["state"] == "queued":
            job["state"] = "cancelled"
            _schedule_broadcast({"type": "job_update", "job": _public_job(job)})
            return {"ok": True}
        return {"error": f"cannot cancel job in state {job['state']}"}

    @app.websocket("/ws/plugins/sloppak_converter/events")
    async def events_ws(ws: WebSocket):
        await ws.accept()
        _ws_clients.add(ws)
        try:
            # Send current job snapshot on connect.
            await ws.send_json({
                "type": "snapshot",
                "jobs": [_public_job(j) for j in _jobs.values()],
                "demucs_available": demucs_available(),
            })
            while True:
                # We don't expect messages from the client — just keep alive.
                await ws.receive_text()
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            _ws_clients.discard(ws)
