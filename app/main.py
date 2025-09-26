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
