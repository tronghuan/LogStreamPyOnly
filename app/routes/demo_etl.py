import logging
from fastapi import APIRouter
import asyncio
from datetime import datetime

logger = logging.getLogger("log_stream")
router = APIRouter()

def _hdr(title: str) -> str:
    line = "─" * 60
    return f"\n{line}\n🧩 {title}\n{line}"

def _ts() -> str:
    return datetime.now().strftime("%H:%M:%S")

@router.get("/demo/quick")
async def demo_quick():
    """Emit a fast ETL demo log burst (with emoji)."""
    logger.info(_hdr("ETL JOB START"))
    logger.info(f"{_ts()}  🚀 Starting job: migrateExcel2SF_ContentVersion.json | Job: content_migration")

    # Step 1: Extract
    logger.info(_hdr("STEP 1/3 — EXTRACT"))
    logger.info(f"{_ts()}  📥 Extract from PostgreSQL: schema=public, table=content_items, batch_size=1000")
    logger.info(f"{_ts()}  🔎 Query: SELECT id, ext_id, title, file_path, owner_email, updated_at FROM public.content_items WHERE is_active = true")
    logger.info(f"{_ts()}  📊 Fetched: 3,200 rows in 1.42s")
    logger.info(f"{_ts()}  ⚠️ Warning: 12 rows missing owner_email → fallback to 'noreply@example.com'")

    # Step 2: Transform
    logger.info(_hdr("STEP 2/3 — TRANSFORM"))
    logger.info(f"{_ts()}  🧪 Normalize titles, infer mime-type, validate file paths")
    logger.info(f"{_ts()}  🧹 Deduplicate by ext_id (keep latest updated_at)")
    logger.info(f"{_ts()}  🔁 Result after dedup: 3,056 rows (removed 144 duplicates)")
    logger.info(f"{_ts()}  ✅ Data quality checks passed: required fields ✓ (ext_id, title, file_path)")
    logger.info(f"{_ts()}  🧯 Fixup: 7 rows had invalid unicode → normalized (NFC)")

    # Step 3: Load
    logger.info(_hdr("STEP 3/3 — LOAD (Salesforce ContentVersion)"))
    logger.info(f"{_ts()}  ☁️ Bulk API v2 • Operation=upsert • ExternalId=TSSF01_TswebPropertyId__c")
    logger.info(f"{_ts()}  📦 Creating job and uploading batches (size=10,000) …")
    logger.info(f"{_ts()}  ⏳ Batch 1/1 queued")
    logger.info(f"{_ts()}  🔄 Job state: UploadComplete → InProgress → Complete")
    logger.info(f"{_ts()}  📈 Success: 3,052 • Failed: 4")

    # Errors & warnings
    logger.error(f"{_ts()}  ❌ DUPLICATE_VALUE: Duplicate external id specified: 3467:TSSF01_TswebPropertyId__c")
    logger.error(f"{_ts()}  ❌ REQUIRED_FIELD_MISSING: file path not found for ext_id=9012")
    logger.warning(f"{_ts()}  ⚠️ Skipped 2 rows: oversized (> 2GB) — consider chunking or external storage")

    # Summary
    logger.info(_hdr("SUMMARY"))
    logger.info("📚 Step Summary:")
    logger.info("  • Extract : 3,200 rows")
    logger.info("  • Transform: 3,056 rows (deduped)")
    logger.info("  • Load    : success=3,052, failed=4, skipped=2 (oversize)")
    logger.info("🟢 Overall: COMPLETED with warnings")
    logger.info("⏱️ Elapsed: 00:00:07.1")
    logger.info("🏁 Done. ✅\n")
    return {"status": "ok", "emitted": "quick"}

@router.post("/demo/run")
async def demo_run():
    """Emit ETL logs with small delays so the web UI shows real-time scrolling."""
    lines = []

    async def _log(line: str, level: str = "info", delay: float = 0.35):
        if level == "error":
            logger.error(line)
        elif level == "warning":
            logger.warning(line)
        else:
            logger.info(line)
        lines.append(line)
        await asyncio.sleep(delay)

    await _log(_hdr("ETL JOB START")); await _log(f"{_ts()}  🚀 Starting job: excel_to_salesforce")

    # Extract
    await _log(_hdr("STEP 1/3 — EXTRACT"))
    await _log(f"{_ts()}  📥 Reading Excel config: ./configs/migrateExcel2SF_ContentVersion.xlsx")
    await _log(f"{_ts()}  🔎 Sheet: Items — columns=[ext_id, title, file_path, owner_email, updated_at]")
    await _log(f"{_ts()}  📊 Parsed rows: 1,250")
    await _log(f"{_ts()}  ⚠️ Missing owner_email: 5 rows", level="warning")

    # Transform
    await _log(_hdr("STEP 2/3 — TRANSFORM"))
    await _log(f"{_ts()}  🧪 Normalize title (strip, title-case), validate paths, compute sha1")
    await _log(f"{_ts()}  🧹 Deduplicate by ext_id — removed 23 duplicates")
    await _log(f"{_ts()}  ✅ Valid rows: 1,227")

    # Load
    await _log(_hdr("STEP 3/3 — LOAD"))
    await _log(f"{_ts()}  ☁️ Salesforce Bulk API v2 upsert by TSSF01_TswebPropertyId__c")
    await _log(f"{_ts()}  ⏳ Uploading batch 1/1 …")
    await _log(f"{_ts()}  🛰️ Polling job status … InProgress → Complete")
    await _log(f"{_ts()}  📈 Success: 1,224 • Failed: 3")
    await _log(f"{_ts()}  ❌ DUPLICATE_VALUE at ext_id=3467", level="error")
    await _log(f"{_ts()}  ❌ REQUIRED_FIELD_MISSING at ext_id=9012 (file_path)", level="error")
    await _log(f"{_ts()}  ⚠️ Skipped 1 row (oversize)", level="warning")

    # Summary
    await _log(_hdr("SUMMARY"))
    await _log("📚 Step Summary:")
    await _log("  • Extract : 1,250")
    await _log("  • Transform: 1,227")
    await _log("  • Load    : success=1,224, failed=3, skipped=1")
    await _log("🟢 Overall: COMPLETED with warnings")
    await _log("🏁 Done. ✅")

    return {"status": "ok", "emitted": len(lines)}
