from fastapi import APIRouter
import asyncio
from datetime import datetime
import logging

logger = logging.getLogger("log_stream")
router = APIRouter()

def _hdr(title: str) -> str:
    line = "─" * 60
    return f"\n{line}\n🧩 {title}\n{line}"

def _ts() -> str:
    return datetime.now().strftime("%H:%M:%S")

@router.get("/demo/quick")
async def demo_quick():
    """Emit a fast ETL demo log burst (single job-style)."""
    job_id, run_id = "demo-quick", "run-quick"
    extra = {"job_id": job_id, "run_id": run_id}
    logger.info(_hdr("ETL JOB START"), extra=extra)
    logger.info(f"{_ts()}  🚀 Starting job: migrateExcel2SF_ContentVersion.json | Job: content_migration", extra=extra)

    extra_step = {**extra, "step": "EXTRACT"}
    logger.info(_hdr("STEP 1/3 — EXTRACT"), extra=extra_step)
    logger.info(f"{_ts()}  📥 Extract from PostgreSQL: public.content_items batch=1000", extra=extra_step)
    logger.info(f"{_ts()}  📊 Fetched: 3,200 rows in 1.42s", extra=extra_step)

    extra_step = {**extra, "step": "TRANSFORM"}
    logger.info(_hdr("STEP 2/3 — TRANSFORM"), extra=extra_step)
    logger.info(f"{_ts()}  🧹 Deduplicate by ext_id → 3,056 rows", extra=extra_step)

    extra_step = {**extra, "step": "LOAD"}
    logger.info(_hdr("STEP 3/3 — LOAD"), extra=extra_step)
    logger.info(f"{_ts()}  📈 Success: 3,052 • Failed: 4", extra=extra_step)

    logger.error(f"{_ts()}  ❌ DUPLICATE_VALUE: Duplicate external id 3467", extra=extra_step)

    extra_step = {**extra, "step": "SUMMARY"}
    logger.info(_hdr("SUMMARY"), extra=extra_step)
    logger.info("🟢 Overall: COMPLETED with warnings", extra=extra_step)
    return {"status": "ok"}

@router.post("/demo/run")
async def demo_run():
    """Emit logs with small delays (single job)."""
    job_id, run_id = "demo-run", "run-rt"
    seq = 0
    def ex(step):
        nonlocal seq
        seq += 1
        return {"job_id": job_id, "run_id": run_id, "step": step, "seq": seq}

    logger.info("🚀 Start demo-run", extra=ex("START"))
    await asyncio.sleep(0.2)
    logger.info("📥 Extracting ...", extra=ex("EXTRACT"))
    await asyncio.sleep(0.2)
    logger.info("🧹 Transform ...", extra=ex("TRANSFORM"))
    await asyncio.sleep(0.2)
    logger.info("☁️ Loading ...", extra=ex("LOAD"))
    await asyncio.sleep(0.2)
    logger.info("✅ Done", extra=ex("SUMMARY"))
    return {"status": "ok"}
