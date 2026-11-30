"""Re-load one already-loaded month after the full backfill and show nothing changes (rows, revenue, SCD2)."""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ingest.snowflake_load import connect, load_month  # noqa: E402

MONTH = sys.argv[1] if len(sys.argv) > 1 else "2010-11"
STATE = """select (select count(*) from RETAIL.RAW.ORDER_LINES),
                  (select count(*) from RETAIL.MARTS.FCT_ORDER_LINES),
                  (select to_varchar(sum(line_amount)) from RETAIL.MARTS.FCT_ORDER_LINES),
                  (select count(*) from RETAIL.SNAPSHOTS.SNAP_PRODUCT)"""


def state():
    with connect("TRANSFORMER", "TRANSFORM_WH") as c:
        return dict(
            zip(
                ["raw_rows", "fact_rows", "net_revenue", "snapshot_rows"],
                c.cursor().execute(STATE).fetchone(),
                strict=True,
            )
        )


before = state()
load = load_month(MONTH, ROOT / "data" / "landing")
dbt = subprocess.run(
    [sys.argv[2] if len(sys.argv) > 2 else "dbt", "build", "--profiles-dir", ".", "--fail-fast"],
    cwd=ROOT / "dbt",
    capture_output=True,
    text=True,
)
after = state()
result = {
    "month_reloaded": MONTH,
    "load": load,
    "dbt_build_ok": dbt.returncode == 0,
    "before": before,
    "after": after,
    "identical": before == after,
}
(ROOT / "results").mkdir(exist_ok=True)
(ROOT / "results" / "idempotency_check.json").write_text(json.dumps(result, indent=2))
print(json.dumps(result, indent=2))
