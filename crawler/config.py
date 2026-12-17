"""config.py - nạp biến môi trường từ file .env dùng chung cho các script."""
import os
from pathlib import Path

from crawler.paths import ENV_FILE


def load_env(path: Path = ENV_FILE) -> None:
    """Đọc file .env (KEY=VALUE) và nạp vào os.environ nếu biến chưa được thiết lập."""
    if not path.exists():
        return
    with open(path, encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            if line.startswith("export "):
                line = line[7:].strip()
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                value = value[1:-1]
            if key:
                os.environ.setdefault(key, value)


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(
            f"Thiếu biến môi trường {name}. Hãy khai báo trong file .env (tham khảo .env.example)."
        )
    return value


load_env()
PRODUCT_API_URL = require_env("PRODUCT_API_URL")
