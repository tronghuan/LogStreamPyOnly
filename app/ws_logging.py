# app/ws_logging.py
import asyncio
import logging
from typing import List, Callable, Optional
from fastapi import WebSocket

class WebSocketBroadcaster:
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
        tasks = [asyncio.create_task(self._safe_send(ws, text))
                 for ws in list(self._connections)]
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

class WebSocketLogHandler(logging.Handler):
    """Forward log records to WS; chạy được cả khi không nằm trong running loop."""
    def __init__(self, loop_getter: Callable[[], Optional[asyncio.AbstractEventLoop]]):
        super().__init__()
        self._loop_getter = loop_getter

    def emit(self, record: logging.LogRecord) -> None:
        msg = self.format(record)
        # Nếu đang ở trong running loop -> create_task
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(broadcaster.broadcast_text(msg))
            return
        except RuntimeError:
            pass
        # Nếu KHÔNG có running loop (vd: gọi từ thread khác) -> schedule vào main loop đã lưu
        loop = self._loop_getter()
        if loop and not loop.is_closed():
            asyncio.run_coroutine_threadsafe(broadcaster.broadcast_text(msg), loop)
