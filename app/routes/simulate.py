from fastapi import APIRouter, Request
import asyncio, random, time
from datetime import datetime
from ..logging_utils import get_job_logger

router = APIRouter(prefix="/simulate", tags=["simulate"])

def _ts() -> str:
    return datetime.now().strftime("%H:%M:%S")

async def _sim_job(app, job_id: str, run_id: str, duration: float, min_delay: float, max_delay: float, error_rate: float):
    logger = get_job_logger(job_id, run_id)
    seq = 0
    started = time.time()
    steps = ["EXTRACT", "TRANSFORM", "LOAD", "SUMMARY"]

    logger.info(f"🚀 Start job {job_id}", extra={"step": "START", "seq": seq}); seq += 1
    while time.time() - started < duration:
        step = random.choice(steps[:-1])
        msg_pool = {
            "EXTRACT": [
                "📥 Fetch batch size=1000",
                "🔎 Query executed in 0.23s",
                f"📊 Rows fetched: {random.randint(500, 2000)}",
            ],
            "TRANSFORM": [
                "🧹 Deduplicate ext_id",
                "🧪 Validate schema, normalize unicode",
                "🔁 Mapping columns ...",
            ],
            "LOAD": [
                "☁️ Bulk API v2 upsert ...",
                "📦 Uploading batch ...",
                f"📈 Progress {random.randint(1, 100)}%",
            ],
        }
        logger.info(random.choice(msg_pool[step]), extra={"step": step, "seq": seq}); seq += 1

        r = random.random()
        if r < error_rate:
            logger.error(f"❌ Error: DUPLICATE_VALUE ext_id={random.randint(1000,9999)}", extra={"step": step, "seq": seq}); seq += 1
        elif r < error_rate * 2:
            logger.warning("⚠️ Skipped: oversize file > 2GB", extra={"step": step, "seq": seq}); seq += 1

        await asyncio.sleep(random.uniform(min_delay, max_delay))

    logger.info("🟢 Overall: COMPLETED with warnings", extra={"step": "SUMMARY", "seq": seq})

@router.post("/start")
async def start(request: Request, jobs: int = 5, duration: float = 15.0, min_delay: float = 0.1, max_delay: float = 0.6, error_rate: float = 0.05):
    app = request.app
    results = []
    for i in range(jobs):
        job_id = f"job-{i+1:03d}"
        run_id = datetime.utcnow().strftime("%Y%m%d%H%M%S") + f"-{i+1:03d}"
        task = app.state.loop.create_task(_sim_job(app, job_id, run_id, duration, min_delay, max_delay, error_rate))
        app.state.job_tasks[job_id] = task
        results.append({"job_id": job_id, "run_id": run_id})
    return {"started": results, "count": len(results)}

@router.post("/stop/{job_id}")
async def stop(request: Request, job_id: str):
    app = request.app
    task = app.state.job_tasks.get(job_id)
    if task and not task.done():
        task.cancel()
        return {"stopped": job_id}
    return {"stopped": False, "detail": "not found or already finished"}

@router.post("/stop-all")
async def stop_all(request: Request):
    app = request.app
    stopped = []
    for job_id, task in list(app.state.job_tasks.items()):
        if task and not task.done():
            task.cancel()
            stopped.append(job_id)
    return {"stopped": stopped}

@router.get("/list")
async def list_jobs(request: Request):
    app = request.app
    data = []
    for job_id, task in app.state.job_tasks.items():
        data.append({"job_id": job_id, "done": task.done(), "cancelled": task.cancelled() if task.done() else False})
    return {"jobs": data}
