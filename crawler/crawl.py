"""crawl.py - lấy thông tin sản phẩm Tiki: tốc độ cố định, lưu theo lô, chạy tiếp được."""
import argparse
from collections import deque
from contextlib import contextmanager
import fcntl
from pathlib import Path
from crawler.config import PRODUCT_API_URL
from crawler.models import Kind
from crawler.observability import send_alert, setup_logging
from crawler.paths import INTERIM_DIR, LOG_DIR, OUTPUT_DIR
import csv
import gzip
import hashlib
import json
import logging
import os
import re
import signal
import statistics
import time
from curl_cffi import requests

IDS_FILE = INTERIM_DIR / os.environ.get("IDS_FILE", "ids-0-600000.csv")
OUT_DIR = OUTPUT_DIR
URL = PRODUCT_API_URL
RATE = float(os.environ.get("RATE", 1))   # request/giây (có thể chỉnh qua biến môi trường)
BATCH_PRODUCTS = int(os.environ.get("BATCH_PRODUCTS", 1000))   # số SẢN PHẨM ok mỗi file
MAX_BATCH_LINES = BATCH_PRODUCTS * 2      # giới hạn tổng số dòng/file (tránh gom quá lâu nếu toàn 404)
GZIP_OUTPUT = os.environ.get("GZIP_OUTPUT", "1").strip().lower() not in ("0", "false", "no")
GZIP_LEVEL = int(os.environ.get("GZIP_LEVEL", 6))
ID_FIELD = "id"                           # trường định danh trong JSON, kiểm tra theo JSON thật
MAX_RETRY = 2                             # thử lại cho lỗi tạm thời (mạng, 5xx)
RECOVERY_BASE_WAIT = float(os.environ.get("RECOVERY_BASE_WAIT", 180))  # 3 phút cho lần tự phục hồi đầu
RECOVERY_MAX_WAIT = float(os.environ.get("RECOVERY_MAX_WAIT", 900))    # tối đa 15 phút mỗi lần chờ
MAX_RECOVERY_ROUNDS = int(os.environ.get("MAX_RECOVERY_ROUNDS", 8))    # tối đa 8 vòng phục hồi liên tiếp
BASELINE_N, WINDOW = 30, 20               # theo dõi độ trễ/kích thước response ok để phát hiện chặn mềm
FILE_RE = re.compile(r"batch_(\d+)_end(\d+)\.jsonl(?:\.gz)?")
BACKFILL_RE = re.compile(r"backfill_(\d+)\.jsonl(?:\.gz)?")
DLQ_NAME = "dlq.jsonl"
log = logging.getLogger("crawl")

# ---------- nạp toàn bộ ID từ IDS_FILE (data/interim/) vào một danh sách ids trong RAM ----------
def load_ids():
    with open(IDS_FILE, encoding="utf-8-sig") as f:
        return [row["id"] for row in csv.DictReader(f)]

# ---------- Bảo đảm mảng ID hôm nay y hệt mảng ids hôm qua ----------
def check_meta(ids):
    fp = {"count": len(ids), "sha1": hashlib.sha1("\n".join(ids).encode()).hexdigest()}
    path = OUT_DIR / "meta.json"
    if path.exists():
        with open(path, encoding="utf-8") as f:
            if json.load(f) != fp:
                raise SystemExit(f"{IDS_FILE.name} đã khác lần chạy trước. Dừng để khỏi lẫn dữ liệu.")
    else:
        tmp = OUT_DIR / "meta.json.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(fp, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

# ---------- đọc đầu vào, kiểm tra, tìm điểm chạy tiếp ----------
# Tên file batch_00007_end0006543.jsonl nghĩa là: file thứ 7, đã xử lý xong ID thứ 0..6542.
def resume_point():
    n_files, end = 0, 0
    for name in os.listdir(OUT_DIR):
        m = FILE_RE.fullmatch(name)
        if m:
            n_files = max(n_files, int(m.group(1)))
            end = max(end, int(m.group(2)))
    return n_files, end

# ---------- Dead-Letter Queue (lưu & chạy bù ID lỗi) ----------
def append_dlq(entries, dlq_path: Path | None = None):
    """Nối các bản ghi lỗi vào dlq.jsonl và ép xuống đĩa trước khi chốt batch."""
    if not entries:
        return
    path = dlq_path or (OUT_DIR / DLQ_NAME)
    with open(path, "a", encoding="utf-8") as f:
        for entry in entries:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
    n = len(entries)
    entries.clear()
    log.warning("Đã đưa %d ID lỗi vào DLQ (%s)", n, path.name)


def load_dlq(dlq_path: Path | None = None):
    """Đọc dlq.jsonl, lọc trùng theo requested_id (giữ bản ghi mới nhất)."""
    path = dlq_path or (OUT_DIR / DLQ_NAME)
    if not path.exists():
        return []
    by_id = {}
    with open(path, encoding="utf-8") as f:
        for raw in f:
            raw = raw.strip()
            if not raw:
                continue
            entry = json.loads(raw)
            by_id[str(entry["requested_id"])] = entry
    return list(by_id.values())


def save_dlq(entries, dlq_path: Path | None = None):
    """Ghi đè dlq.jsonl nguyên tử (chỉ giữ lại các ID chưa chạy bù thành công)."""
    path = dlq_path or (OUT_DIR / DLQ_NAME)
    tmp = path.with_name(f"{path.name}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        for entry in entries:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def next_backfill_index():
    n = 0
    for name in os.listdir(OUT_DIR):
        m = BACKFILL_RE.fullmatch(name)
        if m:
            n = max(n, int(m.group(1)))
    return n


def _write_jsonl_tmp(tmp: Path, lines, compress: bool) -> int:
    """Ghi buffer xuống file tạm (.jsonl hoặc .jsonl.gz), đóng gói xong mới fsync để không bao giờ hỏng nén."""
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    with open(tmp, "wb") as raw:
        if compress:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=GZIP_LEVEL, mtime=0) as gz:
                gz.write(payload)
        else:
            raw.write(payload)
        raw.flush()
        os.fsync(raw.fileno())
    return tmp.stat().st_size


def _format_size(n_bytes: int) -> str:
    if n_bytes >= 1024 * 1024:
        return f"{n_bytes / (1024 * 1024):.2f} MB"
    return f"{n_bytes / 1024:.1f} KB"


def flush_backfill(lines, n_backfill):
    """Ghi nguyên tử dữ liệu chạy bù ra backfill_XXXXX.jsonl(.gz) (không đụng resume_point của batch_*)."""
    if not lines:
        return n_backfill
    n_backfill += 1
    ext = ".jsonl.gz" if GZIP_OUTPUT else ".jsonl"
    name = f"backfill_{n_backfill:05d}{ext}"
    final = OUT_DIR / name
    tmp = OUT_DIR / f"{name}.tmp"
    n_written = len(lines)
    size_bytes = _write_jsonl_tmp(tmp, lines, compress=GZIP_OUTPUT)
    os.replace(tmp, final)
    lines.clear()
    log.info("Đã ghi chạy bù %s (%d dòng, %s)", final.name, n_written, _format_size(size_bytes))
    return n_backfill


# ---------- ghi file an toàn ----------
def flush(lines, n_files, end_pos, dlq_entries=None):
    """Ghi buffer xuống đĩa: đẩy DLQ trước (write-ahead), viết file tạm nén/thô, fsync, rồi mới đổi tên."""
    if not lines:
        return n_files
    n_files += 1
    ext = ".jsonl.gz" if GZIP_OUTPUT else ".jsonl"
    name = f"batch_{n_files:05d}_end{end_pos:07d}{ext}"
    final = OUT_DIR / name
    tmp = OUT_DIR / f"{name}.tmp"
    n_written = len(lines)
    size_bytes = _write_jsonl_tmp(tmp, lines, compress=GZIP_OUTPUT)
    if dlq_entries:
        append_dlq(dlq_entries)
    os.replace(tmp, final)
    lines.clear()
    log.info("Đã ghi %s (%d dòng, %s)", final.name, n_written, _format_size(size_bytes))
    return n_files


# ---------- gọi API và phân loại ----------
def classify(r, pid):
    """Trả về (loại, dữ liệu, lý do, có_thể_thử_lại): ok | not_found | blocked | error"""
    code = r.status_code
    if code == 404:
        return Kind.NOT_FOUND, None, "HTTP 404", False
    if code in (403, 429):
        return Kind.BLOCKED, None, f"HTTP {code}", False
    if code >= 500:
        return Kind.ERROR, None, f"HTTP {code}", True
    if code != 200:
        return Kind.ERROR, None, f"HTTP {code}", False
    if "application/json" not in r.headers.get("content-type", "").lower():
        return Kind.BLOCKED, None, "non_json", False  # 200 nhưng không phải JSON: nghi HTML/captcha
    try:
        data = r.json()
    except ValueError:
        return Kind.BLOCKED, None, "invalid_json", False
    if not isinstance(data, dict):
        return Kind.ERROR, None, "unexpected_json", False
    got_id = data.get(ID_FIELD)
    if str(got_id) != str(pid):
        return Kind.ERROR, None, f"id_mismatch:{got_id}", False
    return Kind.OK, data, "HTTP 200", False


def fetch(session, pid):
    """Lỗi tạm thời (mạng, 5xx) thì thử lại; bị chặn hoặc lỗi cố định thì trả về ngay."""
    r, dt, why, retryable = None, 0.0, "", False
    for attempt in range(MAX_RETRY + 1):
        t0 = time.perf_counter()
        try:
            r = session.get(URL.format(pid), timeout=15)
            dt = time.perf_counter() - t0
            kind, data, why, retryable = classify(r, pid)
        except Exception as e:                 # noqa: BLE001 - mạng/timeout
            dt = time.perf_counter() - t0
            r, kind, data, why, retryable = None, Kind.ERROR, None, type(e).__name__, True
        if not (kind == Kind.ERROR and retryable):
            return kind, data, r, dt, why, retryable
        if attempt < MAX_RETRY:
            if not _interruptible_sleep(5 * (attempt + 1)):      # chờ 5s, 10s (thức dậy ngay nếu có SIGTERM)
                return Kind.ERROR, None, r, dt, why, True
    return Kind.ERROR, None, r, dt, why, True


# ---------- bắt tín hiệu dừng êm (graceful shutdown) ----------
_shutdown_reason: str | None = None


@contextmanager
def install_signal_handlers():
    """Bắt SIGTERM (kill/systemd/docker/tắt máy) bằng cờ an toàn để không ngắt ngang lúc đang flush()."""
    global _shutdown_reason
    _shutdown_reason = None
    prev_term = signal.getsignal(signal.SIGTERM)

    def _handle_term(signum, _frame):
        global _shutdown_reason
        if _shutdown_reason is None:
            sig_name = signal.Signals(signum).name
            _shutdown_reason = f"Nhận tín hiệu dừng ({sig_name})"

    signal.signal(signal.SIGTERM, _handle_term)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        _shutdown_reason = None


def _interruptible_sleep(seconds: float) -> bool:
    """Ngủ từng lát ngắn để thức dậy ngay khi có SIGTERM. Trả False nếu đã có yêu cầu dừng."""
    deadline = time.perf_counter() + seconds
    while True:
        if _shutdown_reason is not None:
            return False
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            return True
        time.sleep(min(remaining, 0.2))


# ---------- khóa đơn tiến trình ----------
@contextmanager
def acquire_lock(lock_path: Path):
    """Khóa độc quyền theo OUT_DIR bằng fcntl.flock (kernel tự nhả nếu tiến trình chết đột ngột)."""
    f = open(lock_path, "a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            f.seek(0)
            info = f.read().strip().replace("\n", ", ")
            detail = f" ({info})" if info else ""
            raise SystemExit(
                f"Đang có tiến trình crawl khác giữ khóa {lock_path}{detail}. "
                "Dừng để tránh ghi đè dữ liệu và nhân đôi tốc độ gọi API."
            ) from None
        f.seek(0)
        f.truncate()
        f.write(f"pid={os.getpid()}\nstarted={time.strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.flush()
        yield
    finally:
        try:
            fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        f.close()


# ---------- chương trình chính ----------
def parse_args():
    p = argparse.ArgumentParser(description="Crawl sản phẩm theo tốc độ cố định, có resume và DLQ.")
    p.add_argument(
        "--retry-dlq",
        action="store_true",
        help="Chạy bù các ID lỗi tạm thời (retryable=true) trong data/output/dlq.jsonl.",
    )
    p.add_argument(
        "--retry-all-dlq",
        action="store_true",
        help="Chạy bù toàn bộ ID trong data/output/dlq.jsonl (gồm cả lỗi không tạm thời).",
    )
    return p.parse_args()


def main():
    args = parse_args()
    if RATE <= 0:
        raise SystemExit("RATE phải lớn hơn 0.")
    os.makedirs(OUT_DIR, exist_ok=True)
    setup_logging(LOG_DIR)
    with install_signal_handlers(), acquire_lock(OUT_DIR / ".crawl.lock"):
        if args.retry_dlq or args.retry_all_dlq:
            _retry_dlq(include_permanent=args.retry_all_dlq)
        else:
            _run()


def _recovery_wait_seconds(recovery_round: int) -> float:
    return min(RECOVERY_BASE_WAIT * (2 ** (recovery_round - 1)), RECOVERY_MAX_WAIT)


def _retry_dlq(include_permanent: bool = False):
    dlq_path = OUT_DIR / DLQ_NAME
    all_entries = load_dlq(dlq_path)
    if include_permanent:
        targets, untouched = all_entries, []
    else:
        targets = [e for e in all_entries if e.get("retryable", True)]
        untouched = [e for e in all_entries if not e.get("retryable", True)]

    if not targets:
        log.info("DLQ (%s) không có ID nào cần chạy bù.", dlq_path.name)
        return

    log.info(
        "Chạy bù DLQ: %d ID | giữ nguyên %d ID | tốc độ %g req/s | nén=%s",
        len(targets), len(untouched), RATE, "gzip" if GZIP_OUTPUT else "plain",
    )
    log_path = os.path.join(OUT_DIR, "request_log.csv")
    new_log = not os.path.exists(log_path) or os.path.getsize(log_path) == 0

    interval = 1 / RATE
    n_backfill = next_backfill_index()
    recovered_lines, n_products = [], 0
    still_failed = []
    counts = {"ok": 0, "not_found": 0, "error": 0}
    consecutive_transient_err = 0
    recovery_round = 0
    stop_reason = None
    alert_level = None
    processed = 0
    next_t = time.perf_counter()

    with open(log_path, "a", newline="", encoding="utf-8") as reqlog:
        w = csv.writer(reqlog)
        if new_log:
            w.writerow(["time", "pos", "id", "kind", "why", "latency", "content_type", "body_len"])

        s = requests.Session(impersonate="chrome")
        try:
            while processed < len(targets):
                if _shutdown_reason is not None:
                    stop_reason = _shutdown_reason
                    alert_level = "WARNING"
                    break

                entry = targets[processed]
                pid = str(entry["requested_id"])
                orig_pos = entry.get("pos", -1)

                now = time.perf_counter()
                if next_t > now and not _interruptible_sleep(next_t - now):
                    stop_reason = _shutdown_reason
                    alert_level = "WARNING"
                    break
                next_t = max(next_t, now) + interval

                kind, data, r, dt, why, retryable = fetch(s, pid)
                ctype = r.headers.get("content-type", "") if r is not None else ""
                blen = len(r.content) if r is not None else 0
                w.writerow([time.strftime("%Y-%m-%d %H:%M:%S"), orig_pos, pid, kind, why, f"{dt:.3f}", ctype, blen])
                reqlog.flush()

                if _shutdown_reason is not None and kind == Kind.ERROR and retryable:
                    stop_reason = _shutdown_reason
                    alert_level = "WARNING"
                    break

                if kind == Kind.BLOCKED:
                    stop_reason = f"Nghi bị chặn khi chạy bù DLQ ở ID {pid} ({why}, {ctype})"
                    alert_level = "ERROR"
                    if r is not None:
                        with open(os.path.join(OUT_DIR, f"blocked_{pid}.html"), "wb") as bf:
                            bf.write(r.content[:5000])
                        log.error("retry-after: %s", r.headers.get("retry-after"))
                    break

                processed += 1
                if kind == Kind.OK:
                    recovered_lines.append(
                        json.dumps({"status": "ok", "requested_id": pid, "data": data, "backfill": True}, ensure_ascii=False)
                    )
                    n_products += 1
                    counts["ok"] += 1
                    consecutive_transient_err = 0
                    if recovery_round > 0:
                        log.info("DLQ đã tự phục hồi kết nối sau %d lần chờ.", recovery_round)
                        send_alert("DLQ tự phục hồi kết nối", f"Tiếp tục chạy bù ({processed}/{len(targets)})", "INFO", log)
                        recovery_round = 0
                elif kind == Kind.NOT_FOUND:
                    recovered_lines.append(
                        json.dumps({"status": "not_found", "requested_id": pid, "backfill": True}, ensure_ascii=False)
                    )
                    counts["not_found"] += 1
                    consecutive_transient_err = 0
                    if recovery_round > 0:
                        log.info("DLQ đã tự phục hồi kết nối sau %d lần chờ.", recovery_round)
                        send_alert("DLQ tự phục hồi kết nối", f"Tiếp tục chạy bù ({processed}/{len(targets)})", "INFO", log)
                        recovery_round = 0
                else:
                    counts["error"] += 1
                    still_failed.append({
                        "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                        "pos": orig_pos,
                        "requested_id": pid,
                        "error": why,
                        "retryable": retryable,
                        "attempts": entry.get("attempts", 1) + 1,
                    })
                    if retryable:
                        consecutive_transient_err += 1
                        if consecutive_transient_err >= 3:
                            # Lùi 3 ID lỗi mạng để thử lại sau khi ngủ backoff
                            del still_failed[-consecutive_transient_err:]
                            processed -= consecutive_transient_err
                            counts["error"] -= consecutive_transient_err
                            consecutive_transient_err = 0
                            n_backfill = flush_backfill(recovered_lines, n_backfill)
                            n_products = 0
                            save_dlq(untouched + still_failed + targets[processed:], dlq_path)

                            recovery_round += 1
                            if recovery_round > MAX_RECOVERY_ROUNDS:
                                stop_reason = (
                                    f"Vượt quá {MAX_RECOVERY_ROUNDS} lần tự phục hồi lỗi mạng khi chạy bù DLQ "
                                    f"(gần nhất: {why})"
                                )
                                alert_level = "ERROR"
                                break

                            wait_s = _recovery_wait_seconds(recovery_round)
                            log.warning(
                                "3 lỗi tạm thời liên tiếp trong DLQ (%s). Lưu tiến độ và chờ %.0fs để tự phục hồi (%d/%d)...",
                                why, wait_s, recovery_round, MAX_RECOVERY_ROUNDS,
                            )
                            if recovery_round == 1:
                                send_alert(
                                    "DLQ tạm nghỉ do lỗi mạng/5xx",
                                    f"Lỗi gần nhất: {why}. Chờ {wait_s:.0f}s rồi tự chạy tiếp.",
                                    "WARNING",
                                    log,
                                )
                            s.close()
                            if not _interruptible_sleep(wait_s):
                                stop_reason = _shutdown_reason
                                alert_level = "WARNING"
                                break
                            s = requests.Session(impersonate="chrome")
                            next_t = time.perf_counter()
                            continue
                    else:
                        consecutive_transient_err = 0

                if consecutive_transient_err == 0 and (
                    n_products >= BATCH_PRODUCTS or len(recovered_lines) >= MAX_BATCH_LINES
                ):
                    n_backfill = flush_backfill(recovered_lines, n_backfill)
                    n_products = 0
                    save_dlq(untouched + still_failed + targets[processed:], dlq_path)

                if processed % 100 == 0:
                    log.info(
                        "[DLQ %d/%d] ok=%d 404=%d lỗi=%d",
                        processed, len(targets), counts["ok"], counts["not_found"], counts["error"],
                    )
        except KeyboardInterrupt:
            stop_reason = "Người dùng dừng (Ctrl+C)"
        finally:
            s.close()
            if consecutive_transient_err > 0 and stop_reason is not None:
                del still_failed[-consecutive_transient_err:]
                processed -= consecutive_transient_err
                counts["error"] -= consecutive_transient_err
            # Ghi backfill trước rồi mới cập nhật lại dlq.jsonl để không bao giờ mất ID
            n_backfill = flush_backfill(recovered_lines, n_backfill)
            remaining = untouched + still_failed + targets[processed:]
            save_dlq(remaining, dlq_path)

    log.info("=== Kết thúc chạy bù DLQ ===")
    log.info("Lý do: %s", stop_reason or "hoàn tất")
    log.info("Đã xử lý %d/%d | lần chạy này: %s | còn lại trong DLQ: %d", processed, len(targets), counts, len(remaining))
    if stop_reason is None:
        send_alert(
            "Hoàn tất chạy bù DLQ",
            f"Đã xử lý {processed}/{len(targets)} | {counts} | còn lại: {len(remaining)}",
            "INFO",
            log,
        )
    elif alert_level is not None:
        send_alert(
            "Chạy bù DLQ dừng bất thường",
            f"Lý do: {stop_reason}\nTiến độ: {processed}/{len(targets)} | còn lại: {len(remaining)}",
            alert_level,
            log,
        )


def _run():
    ids = load_ids()
    check_meta(ids)
    n_files, pos = resume_point()
    log.info(
        "Tổng %d ID | đã xử lý %d | còn %d | tốc độ %g req/s | nén=%s",
        len(ids), pos, len(ids) - pos, RATE, "gzip" if GZIP_OUTPUT else "plain",
    )
    if pos >= len(ids):
        log.info("Đã xong toàn bộ.")
        return

    log_path = os.path.join(OUT_DIR, "request_log.csv")
    new_log = not os.path.exists(log_path) or os.path.getsize(log_path) == 0

    interval = 1 / RATE
    lines, dlq_entries, n_products = [], [], 0  # buffer trong RAM
    counts = {"ok": 0, "not_found": 0, "error": 0}
    baseline_lat, baseline_blen = [], []
    lat_baseline, blen_baseline = None, None
    recent_lat, recent_blen = deque(maxlen=WINDOW), deque(maxlen=WINDOW)
    consecutive_transient_err = 0
    consecutive_permanent_err = 0
    recovery_round = 0
    stop_reason = None
    alert_level = None
    next_t = time.perf_counter()

    with open(log_path, "a", newline="", encoding="utf-8") as reqlog:
        w = csv.writer(reqlog)
        if new_log:
            w.writerow(["time", "pos", "id", "kind", "why", "latency", "content_type", "body_len"])

        s = requests.Session(impersonate="chrome")
        try:
            while pos < len(ids):
                if _shutdown_reason is not None:
                    stop_reason = _shutdown_reason
                    alert_level = "WARNING"
                    break

                pid = ids[pos]

                now = time.perf_counter()      # giữ nhịp đều
                if next_t > now and not _interruptible_sleep(next_t - now):
                    stop_reason = _shutdown_reason
                    alert_level = "WARNING"
                    break
                next_t = max(next_t, now) + interval

                kind, data, r, dt, why, retryable = fetch(s, pid)
                ctype = r.headers.get("content-type", "") if r is not None else ""
                blen = len(r.content) if r is not None else 0
                w.writerow([time.strftime("%Y-%m-%d %H:%M:%S"), pos, pid, kind, why, f"{dt:.3f}", ctype, blen])
                reqlog.flush()

                if _shutdown_reason is not None and kind == Kind.ERROR and retryable:
                    stop_reason = _shutdown_reason
                    alert_level = "WARNING"
                    break

                if kind == Kind.BLOCKED:          # DỪNG NGAY, ID này chưa tính là đã xử lý
                    stop_reason = f"Nghi bị chặn ở ID {pid} ({why}, {ctype})"
                    alert_level = "ERROR"
                    if r is not None:
                        with open(os.path.join(OUT_DIR, f"blocked_{pid}.html"), "wb") as bf:
                            bf.write(r.content[:5000])
                        log.error("retry-after: %s", r.headers.get("retry-after"))
                    break

                if kind == Kind.OK:
                    lines.append(json.dumps({"status": "ok", "requested_id": pid, "data": data}, ensure_ascii=False))
                    n_products += 1
                elif kind == Kind.NOT_FOUND:
                    lines.append(json.dumps({"status": "not_found", "requested_id": pid}, ensure_ascii=False))
                else:
                    lines.append(json.dumps({"status": "error", "requested_id": pid, "error": why}, ensure_ascii=False))
                    dlq_entries.append({
                        "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                        "pos": pos,
                        "requested_id": pid,
                        "error": why,
                        "retryable": retryable,
                        "attempts": 1,
                    })
                counts[str(kind)] += 1
                pos += 1

                # Lỗi tạm thời (mạng/5xx) liên tiếp -> lùi pos, flush an toàn, ngủ backoff rồi tự chạy tiếp
                if kind == Kind.ERROR and retryable:
                    consecutive_transient_err += 1
                    consecutive_permanent_err = 0
                    if consecutive_transient_err >= 3:
                        del lines[-consecutive_transient_err:]
                        pos -= consecutive_transient_err
                        counts["error"] -= consecutive_transient_err
                        dlq_entries[:] = [e for e in dlq_entries if e["pos"] < pos]
                        consecutive_transient_err = 0

                        n_files = flush(lines, n_files, pos, dlq_entries)
                        n_products = 0

                        recovery_round += 1
                        if recovery_round > MAX_RECOVERY_ROUNDS:
                            stop_reason = (
                                f"Vượt quá {MAX_RECOVERY_ROUNDS} lần tự phục hồi lỗi mạng/5xx liên tiếp "
                                f"(gần nhất: {why})"
                            )
                            alert_level = "ERROR"
                            break

                        wait_s = _recovery_wait_seconds(recovery_round)
                        log.warning(
                            "3 ID liên tiếp lỗi tạm thời (%s) tại pos=%d. Đã flush dữ liệu, "
                            "chờ %.0fs rồi tự chạy tiếp (lần %d/%d)...",
                            why, pos, wait_s, recovery_round, MAX_RECOVERY_ROUNDS,
                        )
                        if recovery_round == 1:
                            send_alert(
                                "Crawler tạm nghỉ do rớt mạng/5xx",
                                f"Vị trí: {pos}/{len(ids)} | Lỗi: {why}\nSẽ chờ {wait_s:.0f}s rồi tự phục hồi.",
                                "WARNING",
                                log,
                            )
                        s.close()
                        if not _interruptible_sleep(wait_s):
                            stop_reason = _shutdown_reason
                            alert_level = "WARNING"
                            break
                        s = requests.Session(impersonate="chrome")
                        next_t = time.perf_counter()
                        continue
                elif kind == Kind.ERROR:
                    consecutive_transient_err = 0
                    consecutive_permanent_err += 1
                    if consecutive_permanent_err >= 10:
                        stop_reason = f"10 ID liên tiếp lỗi phản hồi không hợp lệ (gần nhất: {why})"
                        alert_level = "ERROR"
                        break
                else:
                    consecutive_transient_err = 0
                    consecutive_permanent_err = 0
                    if recovery_round > 0:
                        log.info("Kết nối đã tự phục hồi sau %d lần chờ, tiếp tục tại pos=%d.", recovery_round, pos)
                        send_alert(
                            "Crawler đã tự phục hồi kết nối",
                            f"Tiếp tục bình thường tại vị trí {pos}/{len(ids)}.",
                            "INFO",
                            log,
                        )
                        recovery_round = 0

                if kind == Kind.OK:               # chỉ theo dõi response 200 ok để tránh nhiễu từ 404
                    if lat_baseline is None:
                        baseline_lat.append(dt)
                        baseline_blen.append(blen)
                        if len(baseline_lat) == BASELINE_N:
                            lat_baseline = statistics.median(baseline_lat)
                            blen_baseline = statistics.median(baseline_blen)
                            baseline_lat.clear()
                            baseline_blen.clear()
                    else:
                        recent_lat.append(dt)
                        recent_blen.append(blen)
                        if len(recent_lat) == WINDOW:
                            med_lat = statistics.median(recent_lat)
                            med_blen = statistics.median(recent_blen)
                            if lat_baseline > 0.02 and med_lat < 0.5 * lat_baseline:
                                stop_reason = (f"Độ trễ tụt từ {lat_baseline:.3f}s xuống "
                                               f"{med_lat:.3f}s: nghi chặn mềm")
                                alert_level = "ERROR"
                                break
                            if blen_baseline >= 1000 and med_blen < 500:
                                stop_reason = (f"Kích thước body tụt từ {blen_baseline:.0f}B xuống "
                                               f"{med_blen:.0f}B: nghi chặn mềm")
                                alert_level = "ERROR"
                                break

                if consecutive_transient_err == 0 and (
                    n_products >= BATCH_PRODUCTS or len(lines) >= MAX_BATCH_LINES
                ):
                    n_files = flush(lines, n_files, pos, dlq_entries)
                    n_products = 0

                if pos % 100 == 0:
                    log.info(
                        "[%d/%d] ok=%d 404=%d lỗi=%d",
                        pos, len(ids), counts["ok"], counts["not_found"], counts["error"],
                    )
        except KeyboardInterrupt:
            stop_reason = "Người dùng dừng (Ctrl+C)"
        finally:
            s.close()
            # Nếu dừng giữa chừng ngay sau 1-2 lỗi tạm thời ở cuối buffer -> lùi pos để lần sau gọi lại trực tiếp
            if consecutive_transient_err > 0 and stop_reason is not None:
                del lines[-consecutive_transient_err:]
                pos -= consecutive_transient_err
                counts["error"] -= consecutive_transient_err
                dlq_entries[:] = [e for e in dlq_entries if e["pos"] < pos]
            n_files = flush(lines, n_files, pos, dlq_entries)   # lưu nốt phần dở dang + DLQ

    pending_dlq = [e for e in load_dlq() if e.get("retryable", True)]
    log.info("=== Kết thúc ===")
    log.info("Lý do: %s", stop_reason or "hoàn tất")
    log.info("Đã xử lý %d/%d | lần chạy này: %s", pos, len(ids), counts)
    if pending_dlq:
        log.warning(
            "DLQ hiện có %d ID lỗi tạm thời -> chạy 'python -m crawler.crawl --retry-dlq' để crawl bù.",
            len(pending_dlq),
        )
    if stop_reason:
        log.info("Chạy lại đúng lệnh này để tiếp tục.")

    if stop_reason is None:
        send_alert(
            "Hoàn tất crawl dữ liệu",
            f"Đã xử lý {pos}/{len(ids)} | phiên này: {counts} | DLQ chờ bù: {len(pending_dlq)}",
            "INFO",
            log,
        )
    elif alert_level is not None:
        send_alert(
            "Crawler đã dừng",
            f"Lý do: {stop_reason}\nTiến độ: {pos}/{len(ids)} | phiên này: {counts}",
            alert_level,
            log,
        )


if __name__ == "__main__":
    main()