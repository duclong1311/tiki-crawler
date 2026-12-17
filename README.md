# Tiki Product Crawler

Crawl thông tin chi tiết sản phẩm theo danh sách ID với tốc độ ổn định, lưu theo lô nén `.jsonl.gz`, hỗ trợ chạy tiếp (`resume`), khóa đơn tiến trình (`flock`), thoát êm (`SIGTERM`), hàng đợi chạy bù lỗi (DLQ), tự phục hồi khi rớt mạng qua đêm, logging xoay vòng và cảnh báo Webhook.

## Cấu trúc dự án

```
tiki-crawler/
├── crawler/                 # Package chính
│   ├── paths.py             # Tập trung toàn bộ đường dẫn dự án
│   ├── config.py            # Nạp biến môi trường từ .env
│   ├── models.py            # Kiểu phân loại kết quả (Kind)
│   ├── observability.py     # Logging xoay vòng + cảnh báo Telegram/Discord/Slack
│   ├── clean_data.py        # Làm sạch Excel -> danh sách ID chuẩn
│   └── crawl.py             # Crawler chính (resume, DLQ, flock, SIGTERM, gzip, auto-recovery)
├── scripts/                 # Công cụ phụ trợ
│   ├── rate_test.py         # Dò ngưỡng tốc độ chạy bền an toàn
│   ├── benchmark.py         # Đo độ trễ phản hồi API
│   └── send_test_alert.py   # Gửi thử cảnh báo Webhook thật
├── tests/                   # Unit test + dữ liệu mẫu (fixtures/)
├── data/                    # KHÔNG commit lên Git
│   ├── raw/                 # products-*.xlsx (đầu vào gốc)
│   ├── interim/             # ids-*.csv, rejected-*.csv
│   ├── output/              # batch_*.jsonl(.gz), meta.json, dlq.jsonl, request_log.csv
│   └── reports/             # rate-test.csv
├── logs/                    # crawl.log xoay vòng (KHÔNG commit)
├── .env.example             # Mẫu cấu hình -> copy thành .env
└── requirements.txt
```

## Cài đặt

```bash
git clone git@github.com:duclong1311/tiki-crawler.git
cd tiki-crawler
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # điền PRODUCT_API_URL (và webhook nếu muốn nhận cảnh báo)
```

## Sử dụng

Chạy từ thư mục gốc của repo:

```bash
# 1. Làm sạch file Excel trong data/raw/ -> data/interim/
python -m crawler.clean_data products-400001-600000.xlsx

# 2. Chạy crawler (tự chạy tiếp từ vị trí đã dừng)
python -m crawler.crawl
RATE=1.2 python -m crawler.crawl          # tùy chỉnh tốc độ (req/s)
IDS_FILE=ids-0-600000.csv python -m crawler.crawl
python -m crawler.crawl --retry-dlq       # chạy bù các ID lỗi tạm thời trong DLQ

# 3. Công cụ phụ trợ
python -m scripts.rate_test --rates 1.2,1.3 --reqs 300
python -m scripts.send_test_alert

# 4. Chạy unit test
python -m unittest discover -s tests -v
```
