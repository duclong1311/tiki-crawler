"""Gửi thử 1 cảnh báo thật tới các kênh đã cấu hình trong .env (Telegram / Discord / Slack).

Chạy (từ thư mục project2-tiki-crawler):  python -m scripts.send_test_alert
"""
import crawler.config  # noqa: F401 - nạp biến môi trường từ .env
from crawler import observability
from crawler.paths import LOG_DIR


def main():
    log = observability.setup_logging(LOG_DIR)
    sent = observability.send_alert("Test cảnh báo", "Xin chào từ crawler", "INFO", log)
    if sent:
        log.info("Số kênh gửi thành công: %d", sent)
    else:
        log.warning("Không gửi được kênh nào. Kiểm tra biến webhook trong .env hoặc lỗi phía trên.")


if __name__ == "__main__":
    main()
