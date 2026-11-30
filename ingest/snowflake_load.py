"""Idempotent monthly load into RETAIL.RAW.ORDER_LINES (runs as role LOADER on LOAD_WH).

Re-running a month replaces exactly that month: DELETE + COPY in one transaction, so a retry or a backfill
never duplicates rows and readers never see a half-loaded month. The row count is reconciled against the
landing manifest before the transaction commits.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import snowflake.connector

DDL = [
    "CREATE FILE FORMAT IF NOT EXISTS RETAIL.RAW.CSV_GZ TYPE = CSV COMPRESSION = GZIP "
    "FIELD_OPTIONALLY_ENCLOSED_BY = '\"' SKIP_HEADER = 1 EMPTY_FIELD_AS_NULL = TRUE "
    "ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE ENCODING = 'UTF8'",
    "CREATE STAGE IF NOT EXISTS RETAIL.RAW.LANDING FILE_FORMAT = RETAIL.RAW.CSV_GZ",
    """CREATE TABLE IF NOT EXISTS RETAIL.RAW.ORDER_LINES (
        invoice          VARCHAR,
        stock_code       VARCHAR,
        description      VARCHAR,
        quantity         VARCHAR,
        invoice_date     VARCHAR,
        price            VARCHAR,
        customer_id      VARCHAR,
        country          VARCHAR,
        source_extract   VARCHAR,
        _source_file     VARCHAR,
        _file_row_number NUMBER,
        _batch_month     VARCHAR,
        _loaded_at       TIMESTAMP_LTZ
    )""",
]

COPY = """
COPY INTO RETAIL.RAW.ORDER_LINES
FROM (
    SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9,
           METADATA$FILENAME, METADATA$FILE_ROW_NUMBER, '{month}', CURRENT_TIMESTAMP()
    FROM @RETAIL.RAW.LANDING/{month}/
)
FILE_FORMAT = (FORMAT_NAME = 'RETAIL.RAW.CSV_GZ')
ON_ERROR = ABORT_STATEMENT
FORCE = TRUE
"""


def connect(role: str = "LOADER", warehouse: str = "LOAD_WH"):
    """Session with exactly one functional role.

    New Snowflake users default to DEFAULT_SECONDARY_ROLES = ('ALL'), which silently adds every granted role to
    the session (a REPORTER session could then read RAW and see unmasked IDs). Secondary roles are switched off.
    """
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ.get("SNOWFLAKE_USER", "SVC_PIPELINE"),
        private_key_file=os.path.expanduser(os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH", "~/.snowflake/rsa_key.p8")),
        authenticator="SNOWFLAKE_JWT",
        login_timeout=60,  # without these a dropped connection hangs the task forever
        network_timeout=300,
        role=role,
        warehouse=warehouse,
        database="RETAIL",
        schema="RAW",
        session_parameters={"QUERY_TAG": f"retail-elt:{role.lower()}"},
    )
    conn.cursor().execute("USE SECONDARY ROLES NONE")
    return conn


def load_month(month: str, landing: Path) -> dict:
    """Load one YYYY-MM partition. Returns {'month', 'rows_expected', 'rows_loaded'}."""
    if not re.fullmatch(r"\d{4}-\d{2}", month):  # inlined into COPY/PUT, so validate strictly
        raise ValueError(f"bad month {month!r}")
    manifest = json.loads((landing / "manifest.json").read_text())
    if month not in manifest["months"]:
        return {"month": month, "rows_expected": 0, "rows_loaded": 0, "skipped": "no source file for month"}
    entry = manifest["months"][month]
    local = (landing / entry["file"]).resolve()

    with connect() as conn, conn.cursor() as cur:
        for stmt in DDL:
            cur.execute(stmt)
        cur.execute(f"PUT 'file://{local}' @RETAIL.RAW.LANDING/{month}/ AUTO_COMPRESS = FALSE OVERWRITE = TRUE")
        cur.execute("BEGIN")
        try:
            cur.execute("DELETE FROM RETAIL.RAW.ORDER_LINES WHERE _batch_month = %(month)s", {"month": month})
            cur.execute(COPY.format(month=month))
            loaded = cur.execute(
                "SELECT COUNT(*) FROM RETAIL.RAW.ORDER_LINES WHERE _batch_month = %(month)s", {"month": month}
            ).fetchone()[0]
            if loaded != entry["rows"]:
                raise RuntimeError(f"{month}: loaded {loaded} rows, manifest says {entry['rows']}")
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise
    return {"month": month, "rows_expected": entry["rows"], "rows_loaded": loaded}


if __name__ == "__main__":
    import sys

    print(load_month(sys.argv[1], Path(sys.argv[2] if len(sys.argv) > 2 else "data/landing")))
