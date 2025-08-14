import os, uuid, shutil, asyncio, traceback
from pathlib import Path
from typing import Optional, List
from fastapi import FastAPI, UploadFile, File, Form
from fastapi.responses import JSONResponse, FileResponse

REPO_DIR = Path("/repo")  # read-only code
HOST_IN = Path(os.getenv("HOST_IN", "/data/in"))
HOST_OUT = Path(os.getenv("HOST_OUT", "/data/out"))
HOST_WORK = Path(os.getenv("HOST_WORK", "/workdir"))
HOST_CACHE = Path(os.getenv("HOST_CACHE", "/nxfcache"))

IN_DIR, OUT_DIR, WORK_DIR, NXF_HOME = HOST_IN, HOST_OUT, HOST_WORK, HOST_CACHE

MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "1"))
app = FastAPI(title="EST ASR Nextflow API")
JOBS = {}
sema = asyncio.Semaphore(MAX_CONCURRENCY)

for p in [IN_DIR, OUT_DIR, WORK_DIR, NXF_HOME]:
    p.mkdir(parents=True, exist_ok=True)


def _resolve_result_dirs(job_root: Path) -> List[Path]:
    raw = os.getenv("RESULT_DIRS", "").split(",")
    out: List[Path] = []
    for s in raw:
        s = s.strip()
        if not s:
            continue
        out.append(Path(s.replace("{job_root}", str(job_root))))
    return out or [job_root / "results"]


async def run_nextflow(job_id: str, infile: Path):
    JOBS[job_id]["status"] = "running"

    # build paths (you already have these in your code)
    host_job_root = HOST_WORK / "jobs" / job_id
    host_job_work = host_job_root / "work"
    host_job_tmp = host_job_root / "tmp"
    host_job_out = HOST_OUT / job_id

    job_root = HOST_WORK / "jobs" / job_id  # inside API container this is same path
    job_out = HOST_OUT / job_id

    # ensure dirs
    for p in [job_root, job_out, host_job_work, host_job_tmp, host_job_out]:
        p.mkdir(parents=True, exist_ok=True)

    log_file = job_out / "nextflow.log"
    host_infile = HOST_IN / Path(infile).relative_to(HOST_IN)

    cmd = [
        "nextflow", "run", str(REPO_DIR / "transcribe.nf"),
        "--in", str(host_infile),
        "-profile", "docker",
        "-work-dir", str(host_job_work),
        "-resume",
        "-with-report", str(host_job_out / "report.html"),
        "-with-timeline", str(host_job_out / "timeline.html"),
        "-with-trace", str(host_job_out / "trace.txt"),
    ]

    env = {
        **os.environ,
        "NXF_HOME": str(HOST_CACHE),
        "NXF_TEMP": str(host_job_tmp),
        "NXF_VER": os.getenv("NXF_VER", "22.10.0"),
    }
    # only pass NXF_DOCKER_OPTS through if explicitly set in the env (avoid duplicate /repo mounts)
    if "NXF_DOCKER_OPTS" in os.environ:
        env["NXF_DOCKER_OPTS"] = os.environ["NXF_DOCKER_OPTS"]

    try:
        async with sema:
            with open(log_file, "wb") as lf:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    cwd=str(job_root),  # <— IMPORTANT: writable CWD, so .nextflow/* is allowed
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                    env=env,
                )
                while True:
                    chunk = await proc.stdout.read(65536)
                    if not chunk:
                        break
                    lf.write(chunk); lf.flush()
                rc = await proc.wait()

        JOBS[job_id]["return_code"] = rc
        JOBS[job_id]["status"] = "succeeded" if rc == 0 else "failed"
    except Exception:
        with open(log_file, "ab") as lf:
            lf.write(b"\n[wrapper error]\n")
            lf.write(traceback.format_exc().encode())
        JOBS[job_id]["return_code"] = -1
        JOBS[job_id]["status"] = "failed"
    finally:
        JOBS[job_id]["log"] = str(log_file)
    # collect artifacts from this job's result dirs into the job's OUT dir
    artifacts: List[str] = []
    try:
        # explicit result dirs + auto-discover any ".../results" under this job
        bases: List[Path] = [b for b in _resolve_result_dirs(job_root) if b.is_dir()]
        for p in job_root.rglob("results"):
            if p.is_dir() and p not in bases:
                bases.append(p)

        dest_base = job_out / "results"
        #clear previous results to avoid stale files on retries
        shutil.rmtree(dest_base, ignore_errors=True)
        dest_base.mkdir(parents=True, exist_ok=True)

        for base in bases:
            for src in base.rglob("*"):
                if not src.is_file():
                    continue
                rel = src.relative_to(base)  # path inside the "results" dir
                parts = rel.parts
                # Drop the first segment (e.g., file_id/) if present
                rel = Path(*parts[1:]) if len(parts) >= 2 else Path(src.name)

                dst = dest_base / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                try:
                    shutil.copy2(src, dst)
                    artifacts.append(str(dst))
                except Exception:
                    pass
    finally:
        JOBS[job_id]["artifacts"] = artifacts


@app.post("/transcribe")
async def transcribe(file: Optional[UploadFile] = File(None),
                     url: Optional[str] = Form(None)):
    if not file:
        return JSONResponse({"error": "Provide multipart form-data with 'file'."}, status_code=400)
    job_id = str(uuid.uuid4())
    job_in = IN_DIR / job_id
    job_in.mkdir(parents=True, exist_ok=True)
    dst = job_in / file.filename
    with open(dst, "wb") as f:
        shutil.copyfileobj(file.file, f)
    JOBS[job_id] = {"status": "queued", "infile": str(dst), "outdir": str(OUT_DIR / job_id), "artifacts": []}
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
    files = [str(p) for p in outdir.rglob("*") if p.is_file()] if outdir.exists() else []
    return {"files": files}


@app.get("/download")
def download(job_id: str, file: str):
    # The base directory for the job's results
    base = (HOST_OUT / job_id / "results").resolve()

    # The requested file inside results/
    p = (base / file).resolve()

    # Security check: must be inside the base results dir
    if not str(p).startswith(str(base)) or not p.is_file():
        return JSONResponse({"error": "invalid path"}, status_code=400)

    return FileResponse(str(p))
