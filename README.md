# Retail Analytics Platform: Airflow, Snowflake, dbt, MCP

[![ci](../../actions/workflows/ci.yml/badge.svg)](../../actions/workflows/ci.yml)

An end-to-end ELT platform on **Snowflake**. **Airflow** ingests monthly extracts. **dbt** builds a tested star
schema with SCD type 2 history. **Terraform** provisions warehouses, roles and a masking policy as code. A
Snowflake **semantic view** defines the business metrics once, and an **MCP server** lets AI agents query those
governed metrics without writing SQL.

The source is the public [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) dataset:
**1,067,371 invoice lines** from a UK online retailer, December 2009 to December 2011. All figures below were
measured on a Snowflake trial account (AWS eu-central-1, X-Small warehouses). The raw outputs are in
[`results/`](results/).

```mermaid
flowchart LR
  X[monthly extract files<br/>csv.gz + manifest] -->|Airflow: load_raw<br/>role LOADER| R[(RAW)]
  R -->|dbt: staging<br/>role TRANSFORMER| S[(STAGING)]
  S -->|dbt snapshot| H[(SNAPSHOTS<br/>SCD2 product history)]
  S --> M[(MARTS<br/>star schema)]
  H --> M
  M --> V[semantic view<br/>SV_RETAIL_SALES]
  V -->|role REPORTER<br/>masked customer IDs| A[MCP server] --> L[AI agent / Claude]
```

## Results

### Pipeline

| | |
|---|---|
| Airflow backfill | **25 of 25 monthly runs succeeded** (2009-12 → 2011-12), strictly sequential. Median run 36 s (load, `dbt build`, semantic view). |
| Rows | raw **1,067,371** → staging **1,044,848** → fact **1,033,036** |
| dbt | 6 models, 1 snapshot, **29 data tests, all passing** ([run results](results/dbt_build_run_results.json)) |
| Star schema | `fct_order_lines` plus `dim_date`, `dim_customer` (5,942 customers) and `dim_product` (SCD2: 19,627 versions of 4,707 products; 3,247 products changed description or list price at least once) |
| Idempotency | After the full backfill, 2010-11 was re-loaded and rebuilt. Raw rows, fact rows, net revenue (£18,855,533.68) and SCD2 versions were all **identical** ([check](results/idempotency_check.json)). |
| Infrastructure | 38 Snowflake resources in Terraform. A second `plan` shows no drift. |

### What the data-quality rules caught

| Finding | Rows | Handling |
|---|---:|---|
| The source workbook delivers 1–9 December 2010 in **both** sheets | 22,523 | Each invoice is kept once. A test recomputes the overlap from raw and reconciles it. |
| Exact duplicate lines (same invoice, product, quantity, time, price, customer) | 11,812 | Flagged in staging and excluded from the fact |
| Lines with no customer ID (guest checkouts) | 22.8% | Kept in the fact with a NULL customer key |
| Cancellation lines (invoice `C…`) | 19,104 | Kept. Net revenue = gross − cancelled. |
| Postage, fees and manual adjustments (non-product stock codes) | 5,980 | Counted as revenue, kept out of the product dimension |

### Governance, verified

Measured with the pipeline's own connections ([check](results/governance_check.json)):

| Check | `TRANSFORMER` | `REPORTER` |
|---|---|---|
| `customer_id` value | `14911` | `5d617fdadd041ca7…` (SHA-256) |
| Distinct customers | 5,942 | **5,942**: the hash keeps counts and joins correct |
| Can read `RAW` | yes | **no** |

### MCP agent, end to end

[`tests/live/test_mcp_end_to_end.py`](tests/live/test_mcp_end_to_end.py) starts the MCP server over stdio, as
Claude Desktop does. It then discovers the tools, lists the metrics, and runs
`query_metrics(metrics=["net_revenue", "orders", "customers"], dimensions=["lines.country"])`:

| country | net_revenue (£) | orders | customers |
|---|---:|---:|---:|
| United Kingdom | 15,986,060.32 | 41,793 | 5,410 |
| EIRE | 609,953.78 | 626 | 5 |
| Netherlands | 548,330.70 | 229 | 23 |

The same test asks for a metric that doesn't exist (`profit`). The server rejects it and lists the valid metrics.

## How it works

**Ingestion** ([`ingest/`](ingest/), [`airflow/dags/retail_elt.py`](airflow/dags/retail_elt.py))
- `prepare_landing.py` splits the workbook into 25 monthly `csv.gz` extracts and a manifest of row counts and
  SHA-256 hashes. Values stay text: cleaning happens in dbt, where it is tested.
- The DAG runs `load_raw → dbt_build → publish_semantic_view` once per month (`@monthly`, `catchup`,
  `max_active_runs=1`, retries and execution timeouts).
- `load_raw` does `PUT`, then `DELETE` the month and `COPY … FORCE` inside one transaction. It commits only if the
  loaded row count equals the manifest, so a retry or re-run of any month replaces it exactly.

**Transformation** ([`dbt/`](dbt/))
- `stg_order_lines`: typing, overlap removal, duplicate flag, cancellation and line-type rules.
- `snap_product`: SCD2 snapshot (check strategy on description and list price, business-time validity).
- `fct_order_lines`: incremental `delete+insert` by month, with an as-of join to the product version valid at
  invoice time.
- Tests: keys, relationships and accepted values, plus four custom tests:
  - raw → staging row reconciliation;
  - staging → fact row and revenue reconciliation per month;
  - SCD2 versions contiguous with exactly one current version;
  - every product sale resolves to a version.

**Platform as code** ([`infra/`](infra/), Terraform / OpenTofu)
- Warehouses `LOAD_WH`, `TRANSFORM_WH` and `REPORTING_WH` (X-Small, auto-suspend 60 s).
- Database `RETAIL` with schemas `RAW`, `STAGING`, `SNAPSHOTS`, `MARTS` and `GOVERNANCE`.
- Roles `LOADER`, `TRANSFORMER` and `REPORTER` with least-privilege and future grants. Roles and grants are managed
  by `SECURITYADMIN`, objects by `SYSADMIN`.
- Masking policy `MP_CUSTOMER_ID`, attached by dbt post-hooks.
- Key-pair authentication for a `TYPE = SERVICE` user. No passwords, and no credentials in the repo.

**Semantic layer and MCP** ([`dbt/macros/create_semantic_view.sql`](dbt/macros/create_semantic_view.sql),
[`mcp_server/server.py`](mcp_server/server.py))
- Metrics: `net_revenue`, `gross_revenue`, `cancelled_revenue`, `units_sold`, `orders`, `customers`,
  `avg_order_value`, `cancellation_rate`, by month, quarter, year, weekday, country, cohort and product.
- The MCP tools are `list_metrics` and `query_metrics`. Guardrails:
  - the agent never writes SQL;
  - names are checked against the semantic view's own catalog;
  - filter values are type-checked and escaped;
  - queries run as `REPORTER`, with a 30 s timeout and a 1,000-row cap;
  - every call is audit-logged with its Snowflake query ID.

More detail, including the design decisions, is in [docs/DESIGN.md](docs/DESIGN.md).

## Problems found while building it

Each of these was caught by a test or a check and is fixed in the code:

1. **SCD2 history silently corrupted on re-runs.** Product attributes first came from `MODE()`, which breaks ties
   arbitrarily. On a second build over unchanged data, the snapshot closed versions for 51 products without
   opening new ones. `assert_scd2_versions_are_contiguous` failed. The attributes now use a deterministic ranking.
2. **Secondary roles bypassed the access model.** New Snowflake users default to
   `DEFAULT_SECONDARY_ROLES = ('ALL')`. A `REPORTER` session could read `RAW` and saw unmasked customer IDs. Every
   pipeline session now runs `USE SECONDARY ROLES NONE`, and the check above re-verifies it.
3. **An Airflow task hung for 27 minutes.** In run 2011-02, `load_raw` hung inside the Snowflake connector while
   running in Airflow's forked worker process. The same load from a plain shell took 8.5 s. 2011-03 hung the same
   way before the fix was in place. The task now runs in its own process, as the dbt tasks do, with connection and
   execution timeouts. Those two months succeeded on retry (tries 3 and 2), and the remaining 10 months ran first
   time.

## Run it

```bash
cp .env.example .env                      # Snowflake account, service user, key path
pip install -e ".[dev]"

# 1. platform (once)
cd infra && tofu init && tofu apply       # or terraform; needs organization_name / account_name variables

# 2. data
python ingest/prepare_landing.py          # data/raw/online_retail_II.xlsx -> data/landing/

# 3. orchestration: 25 monthly runs via catchup
source airflow/env.sh && airflow standalone
airflow dags unpause retail_elt_monthly

# 4. results
python scripts/collect_results.py
RUN_LIVE=1 pytest tests/live -s
```

**Use the metrics from Claude Desktop.** Add this to `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "retail-metrics": {
      "command": "/path/to/python",
      "args": ["-m", "mcp_server.server"],
      "cwd": "/path/to/snowflake-retail-analytics",
      "env": {
        "SNOWFLAKE_ACCOUNT": "ORG-ACCOUNT",
        "SNOWFLAKE_USER": "SVC_PIPELINE",
        "SNOWFLAKE_PRIVATE_KEY_PATH": "/path/to/rsa_key.p8"
      }
    }
  }
}
```

## CI

GitHub Actions runs three jobs, none of which needs warehouse credentials:
- ruff and the unit tests (MCP query builder, loader input validation);
- `dbt parse --warn-error`;
- `tofu fmt` and `validate`.

The warehouse-level checks are the dbt tests, which run in every Airflow run, plus the live MCP test.

## Limitations

- Airflow ran locally with `airflow standalone` (SQLite, LocalExecutor). Production would use Postgres for the
  metadata database and a managed or Kubernetes deployment.
- CI doesn't connect to Snowflake. Running `dbt build` in CI against a separate CI database would be the next step.
- The source is a static historical dataset, replayed month by month. The landing step stands in for an upstream
  system dropping files.
- The failure callback only logs. In production it would post to Slack or PagerDuty.

## License

MIT. The dataset is CC BY 4.0 (Chen, D. (2012). Online Retail II. UCI Machine Learning Repository,
https://doi.org/10.24432/C5CG6D) and is not redistributed here.
