"""Collect the numbers reported in the README straight from Snowflake, dbt and Airflow -> results/summary.json."""

import json
import sqlite3
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ingest.snowflake_load import connect  # noqa: E402

Q = {
    "raw_rows": "select count(*) from RETAIL.RAW.ORDER_LINES",
    "raw_months": "select count(distinct _batch_month) from RETAIL.RAW.ORDER_LINES",
    "overlap_rows_removed": "select (select count(*) from RETAIL.RAW.ORDER_LINES)"
    " - (select count(*) from RETAIL.STAGING.STG_ORDER_LINES)",
    "staging_rows": "select count(*) from RETAIL.STAGING.STG_ORDER_LINES",
    "exact_duplicate_lines": "select count_if(is_exact_duplicate) from RETAIL.STAGING.STG_ORDER_LINES",
    "fact_rows": "select count(*) from RETAIL.MARTS.FCT_ORDER_LINES",
    "lines_without_customer_pct": "select round(100 * count_if(customer_id is null) / count(*), 1)"
    " from RETAIL.MARTS.FCT_ORDER_LINES",
    "cancellation_lines": "select count_if(is_cancellation) from RETAIL.MARTS.FCT_ORDER_LINES",
    "non_product_lines": "select count_if(line_type = 'non_product') from RETAIL.MARTS.FCT_ORDER_LINES",
    "customers": "select count(*) from RETAIL.MARTS.DIM_CUSTOMER",
    "products": "select count(distinct stock_code) from RETAIL.MARTS.DIM_PRODUCT",
    "product_versions": "select count(*) from RETAIL.MARTS.DIM_PRODUCT",
    "products_with_history": "select count(*) from (select stock_code from RETAIL.MARTS.DIM_PRODUCT"
    " group by 1 having count(*) > 1)",
    "net_revenue_gbp": "select round(sum(line_amount), 2) from RETAIL.MARTS.FCT_ORDER_LINES",
}


def snowflake_numbers() -> dict:
    out = {}
    with connect("TRANSFORMER", "TRANSFORM_WH") as c:
        cur = c.cursor()
        for k, q in Q.items():
            v = cur.execute(q).fetchone()[0]
            out[k] = float(v) if hasattr(v, "as_tuple") else v
    return out


def dbt_numbers() -> dict:
    rr = json.loads((ROOT / "results" / "dbt_build_run_results.json").read_text())
    kinds = {}
    for r in rr["results"]:
        kind = r["unique_id"].split(".")[0]
        kinds.setdefault(kind, {}).setdefault(r["status"], 0)
        kinds[kind][r["status"]] += 1
    return {"last_invocation": rr["metadata"]["invocation_id"], "elapsed_s": round(rr["elapsed_time"], 1), **kinds}


def airflow_numbers() -> dict:
    db = sqlite3.connect(ROOT / "airflow" / "airflow_home" / "airflow.db")
    runs = db.execute(
        "select substr(logical_date,1,7), state, (julianday(end_date)-julianday(start_date))*86400 "
        "from dag_run where dag_id='retail_elt_monthly' order by logical_date"
    ).fetchall()
    tries = db.execute(
        "select task_id, max(try_number) from task_instance where dag_id='retail_elt_monthly' group by 1"
    ).fetchall()
    durations = [d for _, s, d in runs if s == "success" and d]
    return {
        "runs": len(runs),
        "succeeded": sum(1 for _, s, _ in runs if s == "success"),
        "first_month": runs[0][0] if runs else None,
        "last_month": runs[-1][0] if runs else None,
        "run_seconds_median": round(statistics.median(durations), 1) if durations else None,
        "run_seconds_max": round(max(durations), 1) if durations else None,
        "max_try_number_by_task": dict(tries),
    }


if __name__ == "__main__":
    summary = {"snowflake": snowflake_numbers(), "dbt": dbt_numbers(), "airflow": airflow_numbers()}
    (ROOT / "results").mkdir(exist_ok=True)
    (ROOT / "results" / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps(summary, indent=2, default=str))
