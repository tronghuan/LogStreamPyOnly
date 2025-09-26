# LogStream (Python-only)

Dự án demo **chỉ dùng Python** (không cần Vue) để stream log theo thời gian thực lên trình duyệt bằng **FastAPI + WebSocket**. Giao diện HTML/CSS/JS thuần được phục vụ trực tiếp từ backend.

## 1) Cài đặt `uv` (nếu chưa có)

### Cách nhanh (script chính thức)
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
# có thể cần thêm vào PATH nếu chưa sẵn:
export PATH="$HOME/.cargo/bin:$PATH"
uv --version
```

### Hoặc qua pipx
```bash
sudo apt update && sudo apt install -y pipx
pipx ensurepath
pipx install uv
uv --version
```

## 2) Cài dependencies và chạy

```bash
cd LogStreamPyOnly
uv pip install -r requirements.txt
chmod +x run.sh
./run.sh
```
Server chạy tại: http://localhost:8000

## 3) Dùng thử

Mở http://localhost:8000 để xem UI console.

- Gửi log nhanh:
  ```bash
  curl "http://localhost:8000/demo/quick"
  ```
- Gửi log có delay (thấy real-time rõ rệt):
  ```bash
  curl -X POST "http://localhost:8000/demo/run"
  ```

Emoji ✅🔥⚠️… hiển thị đầy đủ nhờ UTF-8 end-to-end.

## 4) Cấu trúc thư mục

```
LogStreamPyOnly/
├── app/
│   ├── __init__.py
│   ├── main.py            # FastAPI app + /ws/logs + serve UI
│   ├── ws_logging.py      # WebSocket broadcaster + logging handler
│   ├── routes/
│   │   └── demo_etl.py    # Routes phát log ETL demo
│   └── static/
│       ├── index.html     # UI: auto-scroll, nút trigger demo
│       └── style.css
├── requirements.txt
└── run.sh
```

## 5) Ghi chú
- **Auto-scroll** luôn đẩy xuống cuối khi có log mới.
- An toàn XSS: UI chèn log bằng `textContent` (không render HTML).
- Có thể đổi WebSocket thành SSE nếu muốn, nhưng WS thuận tiện hơn cho tương lai 2 chiều.
