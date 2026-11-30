"""Drop everything the pipeline builds (raw data, staging, snapshots, marts) so a backfill starts from zero.
Infrastructure (warehouses, roles, grants, masking policy) stays: that is Terraform's."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingest.snowflake_load import connect  # noqa: E402

with connect("TRANSFORMER", "TRANSFORM_WH") as c:
    cur = c.cursor()
    cur.execute("DROP SEMANTIC VIEW IF EXISTS RETAIL.MARTS.SV_RETAIL_SALES")
    for schema in ("MARTS", "SNAPSHOTS", "STAGING"):
        for name, kind in cur.execute(
            "SELECT table_name, table_type FROM RETAIL.INFORMATION_SCHEMA.TABLES WHERE table_schema = %s", (schema,)
        ).fetchall():
            cur.execute(f"DROP {'VIEW' if kind == 'VIEW' else 'TABLE'} IF EXISTS RETAIL.{schema}.{name}")
            print("dropped", schema, name)
with connect("LOADER", "LOAD_WH") as c:
    c.cursor().execute("DROP TABLE IF EXISTS RETAIL.RAW.ORDER_LINES")
    c.cursor().execute("REMOVE @RETAIL.RAW.LANDING")
    print("dropped RAW.ORDER_LINES and staged files")
