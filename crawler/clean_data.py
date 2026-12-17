"""clean_data.py - làm sạch file Excel ID sản phẩm: data/raw/*.xlsx -> data/interim/ids-*.csv + rejected-*.csv.

Chạy (từ thư mục project2-tiki-crawler):
    python -m crawler.clean_data products-400001-600000.xlsx
"""
from pathlib import Path
import sys

import pandas as pd

from crawler.paths import INTERIM_DIR, RAW_DIR

FILE_NAME = "products-400001-600000.xlsx"


def make_output_paths(src: Path) -> tuple[Path, Path]:
    stem = src.stem
    suffix = stem.removeprefix("products") if stem.startswith("products") else f"-{stem}"
    return INTERIM_DIR / f"ids{suffix}.csv", INTERIM_DIR / f"rejected{suffix}.csv"


def resolve_input(raw_name: str) -> Path:
    src = Path(raw_name)
    if src.is_absolute() or src.exists():
        return src
    return RAW_DIR / src


def main():
    src = resolve_input(sys.argv[1] if len(sys.argv) > 1 else FILE_NAME)
    out_ids, out_rejected = make_output_paths(src)
    INTERIM_DIR.mkdir(parents=True, exist_ok=True)

    df = pd.read_excel(src, dtype=str, keep_default_na=False)  # Đọc nguyên bản
    ids = df["id"].str.strip().str.replace(r"\.0$", "", regex=True)  # Chuẩn hóa
    valid = ids.str.fullmatch(r"[1-9][0-9]*")  # Lấy dữ liệu hợp lệ
    clean = ids[valid].drop_duplicates()  # Lọc trùng

    clean.to_frame("id").to_csv(out_ids, index=False)
    df[~valid].to_csv(out_rejected, index_label="row_index")

    print("Đầu vào      :", src)
    print("Đầu ra sạch  :", out_ids)
    print("Đầu ra loại  :", out_rejected)
    print("Tổng số dòng :", len(df))
    print("Không hợp lệ :", (~valid).sum())
    print("Trùng        :", valid.sum() - len(clean))
    print("Sạch         :", len(clean))


if __name__ == "__main__":
    main()
