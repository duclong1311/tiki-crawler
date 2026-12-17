"""paths.py - toàn bộ đường dẫn của dự án tập trung một chỗ (không phụ thuộc .env)."""
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_DIR / ".env"

DATA_DIR = PROJECT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"          # file gốc nhận vào: products-*.xlsx
INTERIM_DIR = DATA_DIR / "interim"  # đã làm sạch: ids-*.csv, rejected-*.csv
OUTPUT_DIR = DATA_DIR / "output"    # kết quả crawl: batch_*, meta.json, dlq.jsonl, request_log.csv
REPORTS_DIR = DATA_DIR / "reports"  # báo cáo phụ: rate-test.csv

LOG_DIR = PROJECT_DIR / "logs"      # crawl.log (xoay vòng)
