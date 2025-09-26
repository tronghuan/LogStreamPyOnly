import logging
from typing import Dict, Any

class JobLoggerAdapter(logging.LoggerAdapter):
    """Attach job/run metadata to each record via logging 'extra'."""
    def process(self, msg, kwargs):
        extra = kwargs.get("extra") or {}
        merged = {**self.extra, **extra}
        kwargs["extra"] = merged
        return msg, kwargs

def get_job_logger(job_id: str, run_id: str) -> JobLoggerAdapter:
    base = logging.getLogger("log_stream")
    return JobLoggerAdapter(base, {"job_id": job_id, "run_id": run_id})
