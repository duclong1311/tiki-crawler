"""rate_test.py - dò ngưỡng tốc độ chạy bền (sustained rate) an toàn, tự dừng ngay khi phát hiện chặn mềm."""
import argparse
from collections import deque
import csv
from pathlib import Path
import statistics
import time
from curl_cffi import requests

from crawler.config import PRODUCT_API_URL
from crawler.crawl import classify
from crawler.models import Kind
from crawler.paths import INTERIM_DIR, REPORTS_DIR

DEFAULT_IDS_FILE = INTERIM_DIR / "ids-0-200000.csv"
DEFAULT_OUT_FILE = REPORTS_DIR / "rate-test.csv"
DEFAULT_RATES = [1.2, 1.3, 1.4, 1.5]
DEFAULT_REQS_PER_STEP = 250   # ~3-3.5 phút/bậc để đo tốc độ bền vững, không chỉ burst vài giây
DEFAULT_COOLDOWN = 180        # giây nghỉ giữa các bậc để tránh dính án phạt từ bậc trước
BASELINE_N = 20
WINDOW = 10


def parse_args():
    p = argparse.ArgumentParser(description="Dò tốc độ crawl bền vững an toàn cho API.")
    p.add_argument(
        "--rates",
        default=",".join(str(r) for r in DEFAULT_RATES),
        help="Danh sách bậc req/s cách nhau bởi dấu phẩy (mặc định: 1.2,1.3,1.4,1.5)",
    )
    p.add_argument(
        "--reqs",
        type=int,
        default=DEFAULT_REQS_PER_STEP,
        help=f"Số request mỗi bậc (mặc định: {DEFAULT_REQS_PER_STEP})",
    )
    p.add_argument(
        "--cooldown",
        type=int,
        default=DEFAULT_COOLDOWN,
        help=f"Số giây nghỉ giữa các bậc (mặc định: {DEFAULT_COOLDOWN})",
    )
    p.add_argument("--input", type=Path, default=DEFAULT_IDS_FILE, help="File CSV chứa cột id")
    p.add_argument("--out", type=Path, default=DEFAULT_OUT_FILE, help="File CSV ghi kết quả đo")
    args = p.parse_args()
    rates = [float(x.strip()) for x in args.rates.split(",") if x.strip()]
    if not rates or any(r <= 0 for r in rates):
        raise SystemExit("Danh sách --rates phải chứa các số dương.")
    if args.reqs <= 0 or args.cooldown < 0:
        raise SystemExit("--reqs phải > 0 và --cooldown phải >= 0.")
    return rates, args.reqs, args.cooldown, args.input, args.out


def load_ids(path: Path):
    with open(path, encoding="utf-8-sig") as f:
        return [row["id"] for row in csv.DictReader(f)]


def main():
    rates, reqs_per_step, cooldown, ids_file, out_file = parse_args()
    ids = iter(load_ids(ids_file))

    print(f"Cấu hình: rates={rates} | {reqs_per_step} req/bậc | nghỉ {cooldown}s giữa các bậc")
    print(f"Ghi log ra: {out_file}\n")

    passed_rates = []
    stop_reason = None
    first_headers = True
    baseline_lat, baseline_blen = [], []
    lat_baseline, blen_baseline = None, None

    out_file.parent.mkdir(parents=True, exist_ok=True)
    with open(out_file, "w", newline="", encoding="utf-8") as log:
        w = csv.writer(log)
        w.writerow(["rate", "i", "id", "status", "kind", "why", "latency", "body_len", "content_type", "retry_after"])

        try:
            with requests.Session(impersonate="chrome") as s:
                for step_idx, rate in enumerate(rates):
                    interval = 1 / rate
                    next_t = time.perf_counter()
                    counts = {"ok": 0, "not_found": 0, "blocked": 0, "error": 0}
                    step_ok_lats, step_ok_blens = [], []
                    recent_lat, recent_blen = deque(maxlen=WINDOW), deque(maxlen=WINDOW)
                    consecutive_errors = 0

                    print(f"--- Bậc {rate:g} req/s ({reqs_per_step} req, dự kiến ~{reqs_per_step / rate:.0f}s) ---")
                    step_passed = True

                    for i in range(reqs_per_step):
                        try:
                            pid = next(ids)
                        except StopIteration:
                            stop_reason = "Hết danh sách ID đầu vào"
                            step_passed = False
                            break

                        now = time.perf_counter()
                        wait = next_t - now
                        if wait > 0:
                            time.sleep(wait)
                        next_t = max(next_t, now) + interval

                        t0 = time.perf_counter()
                        r = None
                        try:
                            r = s.get(PRODUCT_API_URL.format(pid), timeout=15)
                            dt = time.perf_counter() - t0
                            kind, _, why, retryable = classify(r, pid)
                        except Exception as e:  # noqa: BLE001 - lỗi mạng/timeout
                            dt = time.perf_counter() - t0
                            kind, why, retryable = Kind.ERROR, type(e).__name__, True

                        status = r.status_code if r is not None else ""
                        ctype = r.headers.get("content-type", "") if r is not None else ""
                        blen = len(r.content) if r is not None else 0
                        retry_after = r.headers.get("retry-after", "") if r is not None else ""

                        if first_headers and r is not None:
                            limit_hdrs = {
                                k: v for k, v in r.headers.items()
                                if "limit" in k.lower() or "retry" in k.lower()
                            }
                            if limit_hdrs:
                                print("Rate headers:", limit_hdrs)
                            first_headers = False

                        w.writerow([
                            rate, i, pid, status, str(kind), why,
                            f"{dt:.3f}", blen, ctype, retry_after,
                        ])
                        log.flush()
                        counts[str(kind)] += 1

                        if kind == Kind.BLOCKED:
                            stop_reason = (
                                f"Bị chặn ở bậc {rate:g}, req #{i} (id={pid}, {why}, "
                                f"body={blen}B, ctype={ctype!r}, retry-after={retry_after!r})"
                            )
                            step_passed = False
                            break

                        if kind == Kind.ERROR and not retryable:
                            stop_reason = (
                                f"Phản hồi bất thường (nghi chặn mềm) ở bậc {rate:g}, req #{i} "
                                f"(id={pid}, {why}, body={blen}B, ctype={ctype!r})"
                            )
                            step_passed = False
                            break

                        if kind == Kind.ERROR:
                            consecutive_errors += 1
                            if consecutive_errors >= 3:
                                stop_reason = f"3 lỗi mạng/5xx liên tiếp ở bậc {rate:g}, req #{i} ({why})"
                                step_passed = False
                                break
                        else:
                            consecutive_errors = 0

                        if kind == Kind.OK:
                            step_ok_lats.append(dt)
                            step_ok_blens.append(blen)
                            if lat_baseline is None:
                                baseline_lat.append(dt)
                                baseline_blen.append(blen)
                                if len(baseline_lat) == BASELINE_N:
                                    lat_baseline = statistics.median(baseline_lat)
                                    blen_baseline = statistics.median(baseline_blen)
                            else:
                                recent_lat.append(dt)
                                recent_blen.append(blen)
                                if len(recent_lat) == WINDOW:
                                    med_lat = statistics.median(recent_lat)
                                    med_blen = statistics.median(recent_blen)
                                    if lat_baseline > 0.02 and med_lat < 0.5 * lat_baseline:
                                        stop_reason = (
                                            f"Nghi chặn mềm ở bậc {rate:g}, req #{i}: "
                                            f"độ trễ tụt {lat_baseline:.3f}s -> {med_lat:.3f}s"
                                        )
                                        step_passed = False
                                        break
                                    if blen_baseline >= 1000 and med_blen < 500:
                                        stop_reason = (
                                            f"Nghi chặn mềm ở bậc {rate:g}, req #{i}: "
                                            f"body tụt {blen_baseline:.0f}B -> {med_blen:.0f}B"
                                        )
                                        step_passed = False
                                        break

                        if (i + 1) % 50 == 0:
                            print(f"  [{i + 1}/{reqs_per_step}] ok={counts['ok']} 404={counts['not_found']} err={counts['error']}")

                    med_l = f"{statistics.median(step_ok_lats):.3f}s" if step_ok_lats else "N/A"
                    med_b = f"{statistics.median(step_ok_blens):.0f}B" if step_ok_blens else "N/A"
                    print(f"Kết quả bậc {rate:g}: ok={counts['ok']}, 404={counts['not_found']}, "
                          f"med_lat={med_l}, med_body={med_b}")

                    if not step_passed:
                        print("DỪNG:", stop_reason)
                        break

                    passed_rates.append(rate)
                    if step_idx < len(rates) - 1 and cooldown > 0:
                        print(f"Đạt bậc {rate:g} req/s -> nghỉ {cooldown}s trước bậc tiếp theo...\n")
                        time.sleep(cooldown)
        except KeyboardInterrupt:
            stop_reason = "Người dùng dừng (Ctrl+C)"

    print("\n=== Tóm tắt Rate Test ===")
    print("Các bậc đạt an toàn:", passed_rates or "Không có")
    if passed_rates:
        print(f"Ngưỡng cao nhất đạt ổn định: {max(passed_rates):g} req/s")
    if stop_reason:
        print("Lý do dừng:", stop_reason)


if __name__ == "__main__":
    main()
