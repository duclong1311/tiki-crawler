"""observability.py - logging chuẩn (console + RotatingFileHandler) và cảnh báo Webhook (Telegram/Discord/Slack)."""
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import sys
from urllib import error as urlerror
from urllib import request as urlrequest

LOG_MAX_BYTES = 10 * 1024 * 1024  # 10 MB mỗi file log
LOG_BACKUP_COUNT = 5              # giữ tối đa 5 file xoay vòng (~60 MB)
ALERT_TIMEOUT = 10                # giây timeout gửi webhook


def setup_logging(log_dir: Path, name: str = "crawl", log_filename: str = "crawl.log") -> logging.Logger:
    """Cấu hình logger ghi song song ra stdout và file xoay vòng RotatingFileHandler."""
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(name)
    level_name = os.environ.get("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    logger.setLevel(level)
    logger.propagate = False

    # Xóa handler cũ nếu gọi lại (ví dụ trong unit test hoặc đổi thư mục OUT_DIR)
    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(level)
    stream_handler.setFormatter(fmt)
    logger.addHandler(stream_handler)

    file_handler = RotatingFileHandler(
        log_dir / log_filename,
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    file_handler.setLevel(level)
    file_handler.setFormatter(fmt)
    logger.addHandler(file_handler)

    return logger


def _post_json(url: str, payload: dict) -> None:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urlrequest.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json", "User-Agent": "crawl-monitor/1.0"},
        method="POST",
    )
    with urlrequest.urlopen(req, timeout=ALERT_TIMEOUT) as resp:
        resp.read()


def send_alert(title: str, message: str, level: str = "WARNING", logger: logging.Logger | None = None) -> int:
    """
    Gửi cảnh báo tới các kênh đã cấu hình trong .env (Telegram / Discord / Slack).
    Trả về số kênh gửi thành công; không bao giờ làm sập tiến trình crawl nếu webhook lỗi.
    """
    sent = 0
    tg_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    discord_url = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    slack_url = os.environ.get("SLACK_WEBHOOK_URL", "").strip() or os.environ.get("ALERT_WEBHOOK_URL", "").strip()

    channels: list[tuple[str, str, dict]] = []
    if tg_token and tg_chat:
        channels.append((
            "Telegram",
            f"https://api.telegram.org/bot{tg_token}/sendMessage",
            {"chat_id": tg_chat, "text": f"[{level}] {title}\n{message}"},
        ))
    if discord_url:
        channels.append((
            "Discord",
            discord_url,
            {"content": f"**[{level}] {title}**\n{message}"},
        ))
    if slack_url:
        channels.append((
            "Slack/Webhook",
            slack_url,
            {"text": f"*[{level}] {title}*\n{message}"},
        ))

    for name, url, payload in channels:
        try:
            _post_json(url, payload)
            sent += 1
        except (urlerror.URLError, TimeoutError, OSError) as e:
            if logger is not None:
                logger.warning("Không gửi được cảnh báo %s: %s", name, e)
    return sent
