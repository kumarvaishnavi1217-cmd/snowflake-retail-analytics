"""MCP server: governed retail metrics for AI agents.

An LLM agent (Claude Desktop, Claude Code, any MCP client) gets two tools:

* list_metrics   -> the metrics and dimensions defined in the semantic view RETAIL.MARTS.SV_RETAIL_SALES
* query_metrics  -> metrics grouped by dimensions, with optional filters

The agent never writes SQL. Every metric/dimension name is checked against the semantic view's own catalog,
filter values are type-checked and escaped, the query runs as the read-only REPORTER role (customer IDs masked,
no access to RAW/STAGING), with a statement timeout and a row cap. Each call is audit-logged (stderr) and the
response includes the exact query that ran.
"""

from __future__ import annotations

import datetime as dt
import logging
import re
import sys
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

SEMANTIC_VIEW = "RETAIL.MARTS.SV_RETAIL_SALES"
MAX_ROWS = 1000
STATEMENT_TIMEOUT_S = 30
OPS = {"=", "!=", ">", ">=", "<", "<=", "in"}

log = logging.getLogger("retail-mcp")
logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(asctime)s %(name)s %(message)s")


# ---------------------------------------------------------------- catalog & query building (pure, unit-tested)
@dataclass
class Catalog:
    metrics: dict[str, str] = field(default_factory=dict)  # "lines.net_revenue" -> description
    dimensions: dict[str, str] = field(default_factory=dict)  # "lines.country" -> description

    @classmethod
    def from_describe(cls, rows: list[tuple]) -> Catalog:
        """Build from DESCRIBE SEMANTIC VIEW rows: (object_kind, object_name, parent_entity, property, value)."""
        cat = cls()
        for kind, name, parent, prop, value in rows:
            if kind not in ("METRIC", "DIMENSION") or not name:
                continue
            key = f"{parent}.{name}".lower() if parent else name.lower()
            target = cat.metrics if kind == "METRIC" else cat.dimensions
            target.setdefault(key, "")
            if prop == "COMMENT" and value:
                target[key] = value
        return cat


class QueryError(ValueError):
    """Invalid request from the agent; the message is returned to it so it can correct itself."""


def _resolve(name: str, allowed: dict[str, str], kind: str) -> str:
    n = name.strip().lower()
    if n in allowed:
        return n
    # allow the short name when it is unambiguous ("net_revenue" -> "lines.net_revenue")
    matches = [k for k in allowed if k.split(".", 1)[-1] == n]
    if len(matches) == 1:
        return matches[0]
    raise QueryError(f"unknown {kind} {name!r}; valid {kind}s: {sorted(allowed)}")


def _literal(value) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, Decimal)):
        return repr(float(value)) if isinstance(value, float) else str(value)
    if isinstance(value, str):
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            dt.date.fromisoformat(value)  # validates
            return f"'{value}'::date"
        return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
    raise QueryError(f"unsupported filter value {value!r}")


def build_query(
    catalog: Catalog,
    metrics: list[str],
    dimensions: list[str] | None = None,
    filters: list[dict] | None = None,
    order_by: str | None = None,
    descending: bool = True,
    limit: int = 100,
) -> str:
    if not metrics:
        raise QueryError("at least one metric is required")
    ms = [_resolve(m, catalog.metrics, "metric") for m in metrics]
    ds = [_resolve(d, catalog.dimensions, "dimension") for d in (dimensions or [])]

    where = []
    for f in filters or []:
        dim = _resolve(str(f.get("dimension", "")), catalog.dimensions, "dimension")
        op = str(f.get("op", "=")).lower()
        if op not in OPS:
            raise QueryError(f"unsupported operator {op!r}; use one of {sorted(OPS)}")
        value = f.get("value")
        if op == "in":
            if not isinstance(value, list) or not value:
                raise QueryError("'in' needs a non-empty list value")
            where.append(f"{dim} IN ({', '.join(_literal(v) for v in value)})")
        else:
            where.append(f"{dim} {op} {_literal(value)}")

    limit = max(1, min(int(limit), MAX_ROWS))
    sql = f"SELECT * FROM SEMANTIC_VIEW(\n  {SEMANTIC_VIEW}"
    if ds:
        sql += f"\n  DIMENSIONS {', '.join(ds)}"
    sql += f"\n  METRICS {', '.join(ms)}"
    if where:
        sql += f"\n  WHERE {' AND '.join(where)}"
    sql += "\n)"
    if order_by:
        col = _resolve(order_by, {**catalog.metrics, **catalog.dimensions}, "column").split(".", 1)[-1]
        sql += f"\nORDER BY {col} {'DESC' if descending else 'ASC'} NULLS LAST"
    elif ds:
        sql += "\nORDER BY " + ", ".join(d.split(".", 1)[-1] for d in ds)
    sql += f"\nLIMIT {limit}"
    return sql


def _jsonable(v):
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    return v


# ---------------------------------------------------------------- Snowflake access (REPORTER only)
class Warehouse:
    def __init__(self):
        self._conn = None
        self._catalog: Catalog | None = None

    def conn(self):
        if self._conn is None or self._conn.is_closed():
            sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
            from ingest.snowflake_load import connect

            self._conn = connect("REPORTER", "REPORTING_WH")
            self._conn.cursor().execute(f"ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = {STATEMENT_TIMEOUT_S}")
            self._conn.cursor().execute("ALTER SESSION SET QUERY_TAG = 'retail-mcp'")
        return self._conn

    def catalog(self) -> Catalog:
        if self._catalog is None:
            rows = self.conn().cursor().execute(f"DESCRIBE SEMANTIC VIEW {SEMANTIC_VIEW}").fetchall()
            self._catalog = Catalog.from_describe([tuple(r[:5]) for r in rows])
        return self._catalog

    def run(self, sql: str) -> dict:
        cur = self.conn().cursor()
        cur.execute(sql)
        cols = [c[0].lower() for c in cur.description]
        rows = [dict(zip(cols, map(_jsonable, r), strict=True)) for r in cur.fetchall()]
        return {"columns": cols, "rows": rows, "row_count": len(rows), "query_id": cur.sfqid}


# ---------------------------------------------------------------- MCP server
def create_server(warehouse: Warehouse | None = None):
    from mcp.server import MCPServer

    wh = warehouse or Warehouse()
    server = MCPServer(
        name="retail-metrics",
        instructions=(
            "Governed retail sales metrics (UCI Online Retail II, Dec 2009 - Dec 2011, GBP). "
            "Call list_metrics first, then query_metrics. Do not invent metric names."
        ),
    )

    @server.tool()
    def list_metrics() -> dict:
        """List the metrics and dimensions you can query, with their definitions."""
        cat = wh.catalog()
        log.info("audit tool=list_metrics")
        return {"semantic_view": SEMANTIC_VIEW, "metrics": cat.metrics, "dimensions": cat.dimensions}

    @server.tool()
    def query_metrics(
        metrics: list[str],
        dimensions: list[str] | None = None,
        filters: list[dict] | None = None,
        order_by: str | None = None,
        descending: bool = True,
        limit: int = 100,
    ) -> dict:
        """Compute metrics, optionally grouped by dimensions.

        metrics: e.g. ["net_revenue", "orders"]. dimensions: e.g. ["month", "country"].
        filters: e.g. [{"dimension": "country", "op": "=", "value": "Germany"},
                       {"dimension": "month", "op": ">=", "value": "2011-01-01"}]. ops: = != > >= < <= in.
        """
        try:
            sql = build_query(wh.catalog(), metrics, dimensions, filters, order_by, descending, limit)
        except QueryError as e:
            log.info("audit tool=query_metrics rejected=%s", e)
            return {"error": str(e)}
        result = wh.run(sql)
        log.info(
            "audit tool=query_metrics query_id=%s rows=%s sql=%s",
            result["query_id"],
            result["row_count"],
            sql.replace("\n", " "),
        )
        return {"sql": sql, **result}

    return server


def main() -> None:
    create_server().run("stdio")


if __name__ == "__main__":
    main()
