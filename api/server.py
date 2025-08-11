import os
import uuid
import shutil
import asyncio
from pathlib import Path
from typing import Optional, List

from fastapi import FastAPI, UploadFile, File, Form
from fastapi.responses import JSONResponse, FileResponse

REPO_DIR = Path("/repo")                 # the ASR repo mount
IN_DIR   = Path("/data/in")
OUT_DIR  = Path("/data/out")
WORK_DIR = Path("/workdir")
NXF_HOME = Path("/nxfcache")

RESULT_DIRS = [Path(p) for p in os.getenv("RESULT_DIRS", "/repo/results,/repo/out").split(",") if p]
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "1"))

app = FastAPI(title="EST ASR Nextflow API (minimal)")

# in-memory job registry
JOBS = {}  # job_id -> dict

# simple concurrency gate
sema = asyncio.Semaphore(MAX_CONCURRENCY)

def _safe_rel(p: Path) -> str:
    try:
        return str(p.relative_to("/"))
    except Exception:
        return str(p)

async def run_nextflow(job_id: str, infile: Path):
    JOBS[job_id]["status"] = "running"
    outdir = OUT_DIR / job_id
    outdir.mkdir(parents=True, exist_ok=True)
    log_file = outdir / "nextflow.log"

    cmd = [
        "nextflow", "run", str(REPO_DIR / "transcribe.nf"),
        "--in", str(infile),
        "-with-docker",
        "-work-dir", str(WORK_DIR),
        "-resume",
    ]

    # run with limited concurrency
    async with sema:
        with open(log_file, "wb") as lf:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                # cwd=str(REPO_DIR),
                cwd=str(WORK_DIR),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                env={**os.environ, "NXF_HOME": str(NXF_HOME)}
            )
            async for chunk in proc.stdout:
                lf.write(chunk)
            rc = await proc.wait()

    JOBS[job_id]["return_code"] = rc
    JOBS[job_id]["log"] = str(log_file)
    JOBS[job_id]["status"] = "succeeded" if rc == 0 else "failed"

    # collect artifacts from known result dirs if present
    artifacts: List[str] = []
    for base in RESULT_DIRS:
        if base.is_dir():
            for p in base.rglob("*"):
                if p.is_file():
                    # copy each file to job-specific outdir, preserve subdirs
                    rel = p.relative_to(base)
                    dest = outdir / base.name / rel
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        shutil.copy2(p, dest)
                        artifacts.append(str(dest))
                    except Exception:
                        pass
    JOBS[job_id]["artifacts"] = artifacts

@app.post("/transcribe")
async def transcribe(file: Optional[UploadFile] = File(None),
                     url: Optional[str] = Form(None)):
    """
    Upload a file or (later) pass a URL. For minimal demo, upload only.
    """
    if not file:
        return JSONResponse({"error": "Provide multipart form-data with 'file'."}, status_code=400)

    job_id = str(uuid.uuid4())
    job_dir = IN_DIR / job_id
    job_dir.mkdir(parents=True, exist_ok=True)

    dst = job_dir / file.filename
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
    Download any file inside /data/out (validated).
    Usage: /download?path=/data/out/<job_id>/...
    """
    p = Path(path).resolve()
    base = OUT_DIR.resolve()
    if not str(p).startswith(str(base)) or not p.is_file():
        return JSONResponse({"error": "invalid path"}, status_code=400)
    return FileResponse(str(p))
