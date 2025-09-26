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
