#!/usr/bin/env bash
set -euo pipefail

PROJECT="LogStreamPyOnly"
mkdir -p "$PROJECT/app/routes" "$PROJECT/app/static"

# requirements
cat > "$PROJECT/requirements.txt" <<'EOF'
fastapi
uvicorn[standard]
EOF

# run.sh
cat > "$PROJECT/run.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
EOF
chmod +x "$PROJECT/run.sh"

# __init__.py
: > "$PROJECT/app/__init__.py"
: > "$PROJECT/app/routes/__init__.py"

# ws_logging.py
cat > "$PROJECT/app/ws_logging.py" <<'EOF'
import asyncio
import logging
import json
from typing import List, Callable, Optional
from datetime import datetime
from fastapi import WebSocket

class WebSocketBroadcaster:
    """Manage a set of WebSocket connections and broadcast messages to all."""
    def __init__(self) -> None:
        self._connections: List[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._connections.append(ws)

    async def disconnect(self, ws: WebSocket) -> None:
        try:
            self._connections.remove(ws)
        except ValueError:
            pass

    async def broadcast_text(self, text: str) -> None:
        tasks = [asyncio.create_task(self._safe_send(ws, text)) for ws in list(self._connections)]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _safe_send(self, ws: WebSocket, text: str) -> None:
        try:
            await ws.send_text(text)
        except Exception:
            try:
                self._connections.remove(ws)
            except ValueError:
                pass

broadcaster = WebSocketBroadcaster()

class WebSocketJsonLogHandler(logging.Handler):
    """Forward log records as JSON to WS; works across threads/loops."""
    def __init__(self, loop_getter: Callable[[], Optional[asyncio.AbstractEventLoop]]):
        super().__init__()
        self._loop_getter = loop_getter

    def emit(self, record: logging.LogRecord) -> None:
        payload = {
            "ts": datetime.utcnow().isoformat(timespec="milliseconds") + "Z",
            "level": record.levelname,
            "msg": self.format(record),
            "job_id": getattr(record, "job_id", None),
            "run_id": getattr(record, "run_id", None),
            "step": getattr(record, "step", None),
            "seq": getattr(record, "seq", None),
        }
        text = json.dumps(payload, ensure_ascii=False)

        # If we're in a running loop, schedule directly
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(broadcaster.broadcast_text(text))
            return
        except RuntimeError:
            pass

        # Otherwise push to captured main loop
        loop = self._loop_getter()
        if loop and not loop.is_closed():
            asyncio.run_coroutine_threadsafe(broadcaster.broadcast_text(text), loop)
EOF

# logging_utils.py
cat > "$PROJECT/app/logging_utils.py" <<'EOF'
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
EOF

# main.py
cat > "$PROJECT/app/main.py" <<'EOF'
import os, sys, logging, asyncio
from fastapi import FastAPI, WebSocket
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from .ws_logging import WebSocketJsonLogHandler, broadcaster
from .routes.demo_etl import router as etl_demo_router
from .routes.simulate import router as simulate_router

# Ensure UTF-8 for emoji
os.environ.setdefault("PYTHONUTF8", "1")
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

app = FastAPI(title="LogStream (Python only)")

@app.on_event("startup")
async def _capture_loop():
    app.state.loop = asyncio.get_running_loop()
    app.state.job_tasks = {}  # job_id -> asyncio.Task

# Serve static UI
static_dir = os.path.join(os.path.dirname(__file__), "static")
app.mount("/static", StaticFiles(directory=static_dir), name="static")

# Logger setup
logger = logging.getLogger("log_stream")
logger.setLevel(logging.INFO)
console = logging.StreamHandler()
console.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
logger.addHandler(console)

# JSON WS handler
ws_handler = WebSocketJsonLogHandler(lambda: getattr(app.state, "loop", None))
ws_handler.setFormatter(logging.Formatter("%(message)s"))
logger.addHandler(ws_handler)

# Routers
app.include_router(etl_demo_router)
app.include_router(simulate_router)

@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    with open(os.path.join(static_dir, "index.html"), "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.websocket("/ws/logs")
async def logs_ws(ws: WebSocket):
    await broadcaster.connect(ws)
    try:
        while True:
            await asyncio.sleep(3600)  # keep-alive
    finally:
        await broadcaster.disconnect(ws)
EOF

# demo_etl.py
cat > "$PROJECT/app/routes/demo_etl.py" <<'EOF'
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
EOF

# simulate.py
cat > "$PROJECT/app/routes/simulate.py" <<'EOF'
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
EOF

# index.html
cat > "$PROJECT/app/static/index.html" <<'EOF'
<!doctype html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0"/>
    <title>LogStream (Python only)</title>
    <link rel="stylesheet" href="/static/style.css" />
  </head>
  <body>
    <div class="container">
      <header>
        <h1>LogStream (Python only)</h1>
        <div class="actions">
          <button id="btnQuick">Emit Quick Logs</button>
          <button id="btnRun">Emit Real-time Logs</button>
          <button id="btnStartSim">Start N Jobs</button>
          <button id="btnStopAll">Stop All</button>
          <label class="toggle">
            <input type="checkbox" id="autoScroll" checked />
            <span>Auto-scroll</span>
          </label>
          <label class="toggle">
            <input type="checkbox" id="pause" />
            <span>Pause</span>
          </label>
        </div>
      </header>

      <section class="filters">
        <label>Filter job:</label>
        <select id="jobFilter">
          <option value="__ALL__">All jobs</option>
        </select>
      </section>

      <div id="logContainer" class="log-container" aria-live="polite"></div>
    </div>

    <script>
      const logContainer = document.getElementById('logContainer');
      const btnQuick = document.getElementById('btnQuick');
      const btnRun = document.getElementById('btnRun');
      const btnStartSim = document.getElementById('btnStartSim');
      const btnStopAll = document.getElementById('btnStopAll');
      const autoScroll = document.getElementById('autoScroll');
      const pause = document.getElementById('pause');
      const jobFilter = document.getElementById('jobFilter');

      let knownJobs = new Set();
      const maxLines = 5000; // ring buffer size

      function hashColor(str) {
        let h = 0;
        for (let i = 0; i < str.length; i++) h = (h * 31 + str.charCodeAt(i)) >>> 0;
        const hue = h % 360;
        return `hsl(${hue}, 70%, 60%)`;
      }

      function addJobOption(jobId) {
        if (!jobId || knownJobs.has(jobId)) return;
        knownJobs.add(jobId);
        const opt = document.createElement('option');
        opt.value = jobId;
        opt.textContent = jobId;
        jobFilter.appendChild(opt);
      }

      function appendRow(row) {
        const selected = jobFilter.value;
        if (selected !== '__ALL__' && row.job_id !== selected) return;

        const line = document.createElement('div');
        line.className = 'log-row';

        const badge = document.createElement('span');
        badge.className = 'job-badge';
        badge.textContent = row.job_id || '—';
        badge.style.background = row.job_id ? hashColor(row.job_id) : '#555';

        const ts = document.createElement('span');
        ts.className = 'ts';
        ts.textContent = row.ts || '';

        const level = document.createElement('span');
        level.className = 'level ' + (row.level || 'INFO').toLowerCase();
        level.textContent = row.level || '';

        const step = document.createElement('span');
        step.className = 'step';
        step.textContent = row.step || '';

        const msg = document.createElement('span');
        msg.className = 'msg';
        msg.textContent = row.msg || '';

        line.appendChild(badge);
        line.appendChild(ts);
        line.appendChild(level);
        line.appendChild(step);
        line.appendChild(msg);
        logContainer.appendChild(line);

        while (logContainer.children.length > maxLines) {
          logContainer.removeChild(logContainer.firstChild);
        }

        if (autoScroll.checked) {
          logContainer.scrollTop = logContainer.scrollHeight;
        }
      }

      function handleFrame(data) {
        if (pause.checked) return;
        let row = null;
        try {
          row = JSON.parse(data);
        } catch {
          row = { ts: new Date().toISOString(), level: 'INFO', msg: data };
        }
        if (row.job_id) addJobOption(row.job_id);
        appendRow(row);
      }

      const wsProto = location.protocol === 'https:' ? 'wss' : 'ws';
      const ws = new WebSocket(`${wsProto}://${location.host}/ws/logs`);
      ws.onmessage = (e) => handleFrame(e.data);
      ws.onclose = () => appendRow({ts:new Date().toISOString(), level:'WARN', msg:'WebSocket closed'});

      btnQuick.onclick = async () => {
        await fetch('/demo/quick');
        appendRow({ ts:new Date().toISOString(), level:'INFO', msg:'➡️ Triggered /demo/quick' });
      };
      btnRun.onclick = async () => {
        await fetch('/demo/run', { method: 'POST' });
        appendRow({ ts:new Date().toISOString(), level:'INFO', msg:'➡️ Triggered /demo/run' });
      };
      btnStartSim.onclick = async () => {
        const q = new URLSearchParams({ jobs: 5, duration: 15, min_delay: 0.1, max_delay: 0.6, error_rate: 0.05 });
        await fetch(`/simulate/start?${q.toString()}`, { method: 'POST' });
        appendRow({ ts:new Date().toISOString(), level:'INFO', msg:'➡️ Start simulate 5 jobs (15s)' });
      };
      btnStopAll.onclick = async () => {
        await fetch('/simulate/stop-all', { method: 'POST' });
        appendRow({ ts:new Date().toISOString(), level:'INFO', msg:'🛑 Stop all jobs' });
      };
    </script>
  </body>
</html>
EOF

# style.css
cat > "$PROJECT/app/static/style.css" <<'EOF'
:root {
  --bg: #0b0b0b;
  --pane: #111;
  --border: #2a2a2a;
  --text: #e6e6e6;
  --accent: #6ee7b7;
  --info: #60a5fa;
  --warn: #f59e0b;
  --error: #ef4444;
  --muted: #9ca3af;
}

* { box-sizing: border-box; }
body { margin: 0; background: var(--bg); color: var(--text); font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace, "Segoe UI Emoji", "Apple Color Emoji", "Noto Color Emoji"; }
.container { max-width: 1200px; margin: 0 auto; padding: 16px; }
header { display: flex; align-items: center; justify-content: space-between; margin-bottom: 8px; }
h1 { margin: 0; font-size: 20px; color: var(--accent); }
.actions { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
button { background: #1f2937; color: var(--text); border: 1px solid var(--border); padding: 8px 12px; border-radius: 8px; cursor: pointer; }
button:hover { background: #374151; }
.toggle { display: inline-flex; gap: 6px; align-items: center; color: #bbb; }
.filters { margin: 6px 0 10px; display: flex; gap: 12px; align-items: center; color: var(--muted); }

.log-container { background: var(--pane); border: 1px solid var(--border); border-radius: 10px; padding: 8px; height: 70vh; overflow-y: auto; }

.log-row { display: grid; grid-template-columns: 120px 190px 80px 120px 1fr; gap: 8px; align-items: baseline; border-bottom: 1px dashed #1f2937; padding: 2px 0; }
.job-badge { color: #0b0b0b; padding: 2px 6px; border-radius: 6px; font-weight: 700; text-align: center; }
.ts { color: #9ca3af; }
.level { font-weight: 700; }
.level.info { color: var(--info); }
.level.warning { color: var(--warn); }
.level.error { color: var(--error); }
.step { color: #a7f3d0; }
.msg { white-space: pre-wrap; }
EOF

# README
cat > "$PROJECT/README.md" <<'EOF'
# LogStream (Python-only, multi-job)

Stream log ETL theo thời gian thực lên trình duyệt **chỉ với Python** (FastAPI + WebSocket + HTML/JS thuần).
Hỗ trợ **nhiều job đồng thời**, JSON log, filter theo job, auto-scroll, pause, ring buffer.

## Cài `uv` (nếu chưa có)
Cách nhanh:
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.cargo/bin:$PATH"
uv --version
EOF