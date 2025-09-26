# LogStream (Python-only, multi-job)

Stream log ETL theo thời gian thực lên trình duyệt **chỉ với Python** (FastAPI + WebSocket + HTML/JS thuần).
Hỗ trợ **nhiều job đồng thời**, JSON log, filter theo job, auto-scroll, pause, ring buffer.

## Cài `uv` (nếu chưa có)
Cách nhanh:
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.cargo/bin:$PATH"
uv --version
