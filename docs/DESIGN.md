# Design notes

## Layers

| Layer | Schema | Built by (role) | Contents |
|---|---|---|---|
| Raw | `RAW` | Airflow `load_raw` (`LOADER`) | `ORDER_LINES`: every delivered line as text, plus load metadata (`_source_file`, `_file_row_number`, `_batch_month`, `_loaded_at`) |
| Staging | `STAGING` | dbt (`TRANSFORMER`) | `stg_order_lines`: typed and cleaned; `int_product_attributes`: snapshot input |
| History | `SNAPSHOTS` | dbt snapshot (`TRANSFORMER`) | `snap_product`: SCD2 history of product description and list price |
| Marts | `MARTS` | dbt (`TRANSFORMER`) | star schema + semantic view `SV_RETAIL_SALES` |

Raw keeps values exactly as delivered. All parsing and business rules live in staging, where they are tested, so a
rule change is a code change with a reviewable diff, and raw can always be re-transformed.

## Star schema

```
                 dim_date (date_day)
                        │
dim_customer ── fct_order_lines ── dim_product (product_sk, SCD2: valid_from / valid_to)
 (customer_id)   grain: one invoice line
```

* **fct_order_lines**: one row per invoice line. Measures: `quantity`, `unit_price`, `line_amount`, plus
  `gross_amount` / `cancelled_amount` (sales and cancellations split so they can be summed without CASE logic).
  Degenerate dimensions: `invoice_no`, `country`, `line_type`, `is_cancellation`.
* **dim_product (SCD2)**: one row per product version. The fact joins the version valid at invoice time
  (`invoice_ts >= valid_from and invoice_ts < valid_to`), so last year's revenue is reported under last year's
  description and price. The first version is open to the past (`1900-01-01`), so no historical line misses a
  version; later versions start at the business time the change was first seen (`updated_at = last_seen_ts`),
  not the time the job ran.
* **dim_customer**: registered customers with cohort month and primary country. Guest checkouts have no
  customer id (they stay in the fact with a NULL key; the share is reported in the README).
* **dim_date**: generated calendar for the source period.

## Business rules (staging)

| Rule | Why |
|---|---|
| The workbook's two sheets both contain 2010-12-01..09. Each invoice is kept from the earlier extract only. | Otherwise December 2010 revenue is counted twice. The rule is reconciled against raw by a test that recomputes the overlap independently. |
| Exact duplicate lines (same invoice, product, description, quantity, timestamp, price, customer) are flagged in staging and excluded from the fact. | They are scanner/export duplicates; keeping the flag makes the exclusion auditable instead of silent. |
| Invoices starting with `C` are cancellations (negative quantities). | Net revenue = sales + cancellations; both are kept, split into `gross_amount` and `cancelled_amount`. |
| Stock codes that are not 5 digits (+ optional letter suffix) are `non_product` lines: postage, fees, manual adjustments. | They are revenue but not products; the product dimension and SCD2 history only track real products. |
| Product attributes for SCD2 = most frequent value in the product's latest month, ties broken by value. | `MODE()` breaks ties arbitrarily. That produced fake "changes" on re-runs of unchanged data and corrupted the SCD2 history; the contiguity test caught it (see below). |

## Orchestration and idempotency

* One Airflow run per month (`@monthly`, `catchup=True`, `max_active_runs=1`). The backfill replays history in order,
  which is what makes the SCD2 history correct.
* `load_raw` is idempotent: `DELETE` the month + `COPY ... FORCE=TRUE` inside one transaction, and the loaded row
  count must equal the manifest count before `COMMIT`. A retry or a re-run of any month replaces it exactly.
* `fct_order_lines` is incremental with `delete+insert` on `batch_month`: re-loaded months are replaced as a whole.
  A reconciliation test compares every month of the fact with staging (row count and revenue), so a dropped or
  double-inserted month fails the run.
* Retries (2, 30 s apart) and a failure callback; `dbt build --fail-fast` stops the run on the first failing test,
  so bad data does not reach the marts.

## Access control and governance

Infrastructure as code (`infra/`, Terraform / OpenTofu, provider `snowflakedb/snowflake` 2.x):

| Role | Warehouse | Can |
|---|---|---|
| `LOADER` | `LOAD_WH` | write `RAW` only |
| `TRANSFORMER` | `TRANSFORM_WH` | read `RAW`, build `STAGING` / `SNAPSHOTS` / `MARTS`, apply the masking policy |
| `REPORTER` | `REPORTING_WH` | read `MARTS` (tables, views, semantic views) only |

* One warehouse per workload (X-Small, auto-suspend 60 s): cost is attributable per stage and BI queries never
  queue behind loads.
* Roles and grants are managed by `SECURITYADMIN`, objects by `SYSADMIN`; functional roles roll up to `SYSADMIN`.
* **Masking policy** `GOVERNANCE.MP_CUSTOMER_ID`: `customer_id` is returned as SHA-256 for every role except
  `TRANSFORMER`. Hashing (instead of `'***'`) keeps joins and `COUNT(DISTINCT customer_id)` correct for reporting.
* **Secondary roles.** New Snowflake users default to `DEFAULT_SECONDARY_ROLES = ('ALL')`, which silently adds every
  granted role to a session. Verified on this account: a `REPORTER` session could read `RAW` and saw unmasked IDs.
  Every pipeline session now runs `USE SECONDARY ROLES NONE`, and the README shows the re-check.
* Authentication is key-pair only (a `TYPE = SERVICE` user with no password). No credentials are in the repo:
  connection details come from environment variables (`.env.example`).

## Semantic layer and the MCP agent

`SV_RETAIL_SALES` is a Snowflake semantic view: tables, relationships, facts, dimensions and metrics with
descriptions, defined once. Metrics: `net_revenue`, `gross_revenue`, `cancelled_revenue`, `units_sold`, `orders`,
`customers`, `avg_order_value`, `cancellation_rate`.

The MCP server (`mcp_server/server.py`) exposes it to AI agents with two tools, `list_metrics` and
`query_metrics`. Guardrails:

* the agent never writes SQL; it names metrics, dimensions and filters;
* every name is checked against the semantic view's own catalog (`DESCRIBE SEMANTIC VIEW`), so the agent cannot
  invent metrics or reach other tables;
* filter values are type-checked and escaped, operators are an allow-list;
* queries run as `REPORTER` (masked IDs, no raw data), with a 30 s statement timeout and a 1,000-row cap;
* every call is audit-logged with its Snowflake query id, and the response includes the exact query that ran.

## A bug the tests caught

The first version derived product attributes with `MODE()`. On the second `dbt build` over unchanged data,
`assert_scd2_versions_are_contiguous` failed for 51 products: `MODE()` had picked a different value on a tie, the
snapshot closed the old version, and no new version was inserted because the business timestamp had not moved.
The fix is a deterministic ranking; after it, two consecutive builds on the same data produce identical snapshots
(3,001 rows for 3,001 products in that test).
