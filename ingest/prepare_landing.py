"""Split the UCI Online Retail II workbook into monthly landing files, like a source system's daily/monthly extract.

data/raw/online_retail_II.xlsx (2 sheets) -> data/landing/<YYYY-MM>/order_lines.csv.gz + data/landing/manifest.json

Values are kept as delivered (strings, no cleaning): cleaning belongs in the staging layer, where it is tested.
Each row records which sheet ("extract") it came from, because the two sheets overlap in December 2010.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from pathlib import Path

import pandas as pd

COLUMNS = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", default="data/raw/online_retail_II.xlsx")
    ap.add_argument("--out", default="data/landing")
    args = ap.parse_args()

    out = Path(args.out)
    sheets = pd.read_excel(args.xlsx, sheet_name=None, dtype=str)  # every value as text, as delivered
    frames = []
    for sheet, df in sheets.items():
        df = df[COLUMNS].copy()
        df["source_extract"] = sheet
        frames.append(df)
    allrows = pd.concat(frames, ignore_index=True)
    month = pd.to_datetime(allrows["InvoiceDate"]).dt.strftime("%Y-%m")

    manifest = {
        "source": Path(args.xlsx).name,
        "source_sha256": sha256(Path(args.xlsx)),
        "sheets": {s: int(len(d)) for s, d in sheets.items()},
        "months": {},
    }
    for m, part in allrows.groupby(month, sort=True):
        d = out / m
        d.mkdir(parents=True, exist_ok=True)
        f = d / "order_lines.csv.gz"
        with gzip.open(f, "wt", encoding="utf-8", newline="") as g:
            part.to_csv(g, index=False)
        manifest["months"][m] = {"file": f"{m}/order_lines.csv.gz", "rows": int(len(part)), "sha256": sha256(f)}
        print(f"{m}: {len(part):>7,} rows")

    manifest["total_rows"] = int(len(allrows))
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(f"total {len(allrows):,} rows in {len(manifest['months'])} monthly files")


if __name__ == "__main__":
    main()
