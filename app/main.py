# app/main.py
import os, sys, logging, asyncio
from fastapi import FastAPI, WebSocket
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles


from .ws_logging import WebSocketLogHandler, broadcaster
from .routes.demo_etl import router as etl_demo_router

# Ensure UTF-8 for emoji
os.environ.setdefault("PYTHONUTF8", "1")
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass


app = FastAPI(title="LogStream (Python only)")

# Lưu event loop chính khi app start
@app.on_event("startup")
async def _capture_loop():
    app.state.loop = asyncio.get_running_loop()

app.mount("/static", StaticFiles(directory=os.path.join(os.path.dirname(__file__), "static")), name="static")

# Logger
logger = logging.getLogger("log_stream")
logger.setLevel(logging.INFO)
console = logging.StreamHandler()
console.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
logger.addHandler(console)


# Handler WS dùng loop đã lưu (an toàn cross-thread)
ws_handler = WebSocketLogHandler(lambda: getattr(app.state, "loop", None))
ws_handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
logger.addHandler(ws_handler)

# Include demo routes that emit logs
app.include_router(etl_demo_router)

@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    with open(os.path.join(os.path.dirname(__file__), "static", "index.html"), "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.websocket("/ws/logs")
async def logs_ws(ws: WebSocket):
    await broadcaster.connect(ws)
    try:
        # Không cần chờ client gửi gì; giữ kết nối và để handler broadcast
        while True:
            await asyncio.sleep(3600)
    finally:
        await broadcaster.disconnect(ws)