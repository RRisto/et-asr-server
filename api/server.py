import os
import uuid
import shutil
import asyncio
import traceback
from pathlib import Path
from typing import Optional, List

from fastapi import FastAPI, UploadFile, File, Form
from fastapi.responses import JSONResponse, FileResponse

# --- Host-absolute paths (must match docker-compose mounts 1:1) ---
HOST_WORK  = Path(os.getenv("HOST_WORK", "/workdir"))
HOST_CACHE = Path(os.getenv("HOST_CACHE", "/nxfcache"))
HOST_IN    = Path(os.getenv("HOST_IN", "/data/in"))
HOST_OUT   = Path(os.getenv("HOST_OUT", "/data/out"))

# Use these everywhere
WORK_DIR = HOST_WORK
NXF_HOME = HOST_CACHE
IN_DIR   = HOST_IN
OUT_DIR  = HOST_OUT

REPO_DIR = Path("/repo")  # read-only mount of the ASR repo

# Concurrency control
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "1"))
sema = asyncio.Semaphore(MAX_CONCURRENCY)

app = FastAPI(title="EST ASR Nextflow API (isolated jobs)")

# ensure base dirs exist even if volumes are empty fresh
for p in [IN_DIR, OUT_DIR, WORK_DIR, NXF_HOME]:
    p.mkdir(parents=True, exist_ok=True)

# in-memory job registry
JOBS = {}  # job_id -> dict


def _resolve_result_dirs(job_root: Path) -> List[Path]:
    """
    Interpret RESULT_DIRS env; supports {job_root} placeholder.
    Fallback: <job_root>/results
    """
    raw = os.getenv("RESULT_DIRS", "").split(",")
    out: List[Path] = []
    for s in raw:
        s = s.strip()
        if not s:
            continue
        s = s.replace("{job_root}", str(job_root))
        out.append(Path(s))
    if not out:
        out = [job_root / "results"]
    return out


async def run_nextflow(job_id: str, infile: Path):
    JOBS[job_id]["status"] = "running"

    # Per-job paths (all under host-visible WORK_DIR)
    job_root = WORK_DIR / "jobs" / job_id
    job_work = job_root / "work"
    job_tmp  = job_root / "tmp"
    job_out  = OUT_DIR / job_id
    for p in [job_root, job_work, job_tmp, job_out]:
        p.mkdir(parents=True, exist_ok=True)

    log_file = job_out / "nextflow.log"

    # Build Nextflow command (reads pipeline from /repo; writes to host-visible work dir)
    cmd = [
        "nextflow", "run", str(REPO_DIR / "transcribe.nf"),
        "--in", str(infile),
        "-with-docker", "alumae/est-asr-pipeline:0.1.4",  # <-- force image
        "-work-dir", str(job_work),
        "-resume",
        "-with-report", str(job_out / "report.html"),
        "-with-timeline", str(job_out / "timeline.html"),
        "-with-trace", str(job_out / "trace.txt"),
    ]

    # Environment for the child process
    env = {**os.environ,
           "NXF_HOME": str(NXF_HOME),
           "NXF_TEMP": str(job_tmp),
           "NXF_VER": os.getenv("NXF_VER", "22.10.0"),
           }

    try:
        async with sema:
            with open(log_file, "wb") as lf:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    cwd=str(job_root),  # writable CWD that exists on host at same path
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                    env=env,
                )
                # stream stdout in binary chunks (avoid readline size limits)
                while True:
                    chunk = await proc.stdout.read(65536)
                    if not chunk:
                        break
                    lf.write(chunk)
                    lf.flush()
                rc = await proc.wait()

        JOBS[job_id]["return_code"] = rc
        JOBS[job_id]["status"] = "succeeded" if rc == 0 else "failed"
    except Exception:
        tb = traceback.format_exc().encode("utf-8", errors="ignore")
        job_out.mkdir(parents=True, exist_ok=True)
        with open(log_file, "ab") as lf:
            lf.write(b"\n[wrapper error]\n")
            lf.write(tb)
        JOBS[job_id]["return_code"] = -1
        JOBS[job_id]["status"] = "failed"
    finally:
        JOBS[job_id]["log"] = str(log_file)

    # Collect artifacts from configured dirs (if they exist)
    artifacts: List[str] = []
    for base in _resolve_result_dirs(job_root):
        if base.is_dir():
            for p in base.rglob("*"):
                if p.is_file():
                    rel = p.relative_to(base)
                    dest = job_out / base.name / rel
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        shutil.copy2(p, dest)
                        artifacts.append(str(dest))
                    except Exception:
                        # ignore copy errors but continue
                        pass
    JOBS[job_id]["artifacts"] = artifacts


@app.post("/transcribe")
async def transcribe(file: Optional[UploadFile] = File(None),
                     url: Optional[str] = Form(None)):
    """
    Minimal: upload a file via multipart/form-data ("file").
    URL ingest omitted for simplicity.
    """
    if not file:
        return JSONResponse({"error": "Provide multipart form-data with 'file'."}, status_code=400)

    job_id = str(uuid.uuid4())
    job_in_dir = IN_DIR / job_id
    job_in_dir.mkdir(parents=True, exist_ok=True)

    dst = job_in_dir / file.filename
    with open(dst, "wb") as f:
        shutil.copyfileobj(file.file, f)

    JOBS[job_id] = {
        "status": "queued",
        "infile": str(dst),
        "outdir": str(OUT_DIR / job_id),
        "artifacts": [],
    }

    asyncio.create_task(run_nextflow(job_id, dst))
    return {"job_id": job_id, "status": "queued"}


@app.get("/jobs/{job_id}")
def job_status(job_id: str):
    job = JOBS.get(job_id)
    if not job:
        return JSONResponse({"error": "not found"}, status_code=404)
    return job


@app.get("/jobs/{job_id}/log")
def job_log(job_id: str):
    job = JOBS.get(job_id)
    if not job or not job.get("log"):
        return JSONResponse({"error": "log not available"}, status_code=404)
    return FileResponse(job["log"], media_type="text/plain")


@app.get("/jobs/{job_id}/files")
def list_files(job_id: str):
    job = JOBS.get(job_id)
    if not job:
        return JSONResponse({"error": "not found"}, status_code=404)
    outdir = Path(job["outdir"])
    if not outdir.exists():
        return {"files": []}
    files = [str(p) for p in outdir.rglob("*") if p.is_file()]
    return {"files": files}


@app.get("/download")
def download(path: str):
    """
    Download any file inside HOST_OUT (validated).
    Usage: /download?path=/absolute/host/out/path/...
    """
    p = Path(path).resolve()
    base = OUT_DIR.resolve()
    # must be inside out dir and a file
    if not str(p).startswith(str(base)) or not p.is_file():
        return JSONResponse({"error": "invalid path"}, status_code=400)
    return FileResponse(str(p))
