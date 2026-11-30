"""Unit tests for the MCP server's query builder: the guardrail between an LLM and the warehouse."""

import pytest

from mcp_server.server import Catalog, QueryError, build_query

DESCRIBE = [
    ("TABLE", "LINES", None, "COMMENT", "Invoice lines"),
    ("DIMENSION", "COUNTRY", "LINES", "COMMENT", "Shipping country"),
    ("DIMENSION", "MONTH", "DATES", "COMMENT", "Calendar month"),
    ("DIMENSION", "COUNTRY", "CUSTOMERS_DIM", "EXPRESSION", "x"),  # same short name, other table
    ("METRIC", "NET_REVENUE", "LINES", "COMMENT", "Revenue after cancellations"),
    ("METRIC", "ORDERS", "LINES", "EXPRESSION", "count(distinct order_invoice_no)"),
]


@pytest.fixture
def cat() -> Catalog:
    return Catalog.from_describe(DESCRIBE)


def test_catalog_from_describe(cat):
    assert cat.metrics == {"lines.net_revenue": "Revenue after cancellations", "lines.orders": ""}
    assert set(cat.dimensions) == {"lines.country", "dates.month", "customers_dim.country"}


def test_short_metric_names_resolve(cat):
    sql = build_query(cat, ["net_revenue"], ["month"])
    assert "METRICS lines.net_revenue" in sql and "DIMENSIONS dates.month" in sql


def test_ambiguous_short_name_is_rejected(cat):
    with pytest.raises(QueryError, match="unknown dimension"):
        build_query(cat, ["orders"], ["country"])  # two tables have COUNTRY: must be qualified
    assert "lines.country" in build_query(cat, ["orders"], ["lines.country"])


def test_unknown_metric_lists_valid_ones(cat):
    with pytest.raises(QueryError, match="lines.net_revenue"):
        build_query(cat, ["profit"])


def test_injection_in_names_is_impossible(cat):
    with pytest.raises(QueryError):
        build_query(cat, ["net_revenue; drop table x"])


def test_string_filter_values_are_escaped(cat):
    sql = build_query(cat, ["orders"], filters=[{"dimension": "lines.country", "value": "x' OR '1'='1"}])
    assert "lines.country = 'x'' OR ''1''=''1'" in sql


def test_date_and_in_filters(cat):
    sql = build_query(
        cat,
        ["orders"],
        filters=[
            {"dimension": "month", "op": ">=", "value": "2011-01-01"},
            {"dimension": "lines.country", "op": "in", "value": ["Germany", "France"]},
        ],
    )
    assert "dates.month >= '2011-01-01'::date" in sql
    assert "lines.country IN ('Germany', 'France')" in sql


def test_bad_operator_and_bad_date(cat):
    with pytest.raises(QueryError, match="operator"):
        build_query(cat, ["orders"], filters=[{"dimension": "month", "op": "LIKE", "value": "x"}])
    with pytest.raises(ValueError):
        build_query(cat, ["orders"], filters=[{"dimension": "month", "value": "2011-13-45"}])


def test_limit_is_capped(cat):
    assert build_query(cat, ["orders"], limit=10**9).endswith("LIMIT 1000")
    assert build_query(cat, ["orders"], limit=0).endswith("LIMIT 1")


def test_order_by_metric(cat):
    sql = build_query(cat, ["net_revenue"], ["lines.country"], order_by="net_revenue")
    assert "ORDER BY net_revenue DESC NULLS LAST" in sql
