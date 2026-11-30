"""retail_elt_monthly: monthly ELT for the retail analytics platform.

    load_raw  ->  dbt_build  ->  publish_semantic_view

* load_raw: the month's extract -> RETAIL.RAW.ORDER_LINES (role LOADER). DELETE + COPY in one transaction,
  reconciled against the landing manifest, so retries and backfills are idempotent. Runs as its own process
  (like the dbt tasks): inside Airflow's forked worker the Snowflake connector hung intermittently on macOS.
* dbt_build: staging -> SCD2 snapshot -> star schema, with all data tests (role TRANSFORMER). A failing test
  fails the run, so bad data never reaches the marts unnoticed.
* publish_semantic_view: refreshes the governed metric layer that REPORTER and the MCP agent query.

Runs are strictly sequential (max_active_runs=1): the product SCD2 history is built month by month, so a
backfill replays history in order. The month processed is the run's logical month.
"""

from __future__ import annotations

import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

REPO = Path(os.environ.get("RETAIL_REPO", Path(__file__).resolve().parents[2]))
DBT_BIN = os.environ.get("DBT_BIN", "dbt")
PYTHON = os.environ.get("PIPELINE_PYTHON", "python")
DBT = f"cd {REPO / 'dbt'} && {DBT_BIN} --no-use-colors"

log = logging.getLogger(__name__)


def alert_on_failure(context) -> None:
    """Failure hook. Here it logs; in production this posts to Slack / PagerDuty."""
    ti = context["task_instance"]
    log.error(
        "ALERT retail_elt_monthly: task %s failed for %s (try %s): %s",
        ti.task_id,
        context["logical_date"].strftime("%Y-%m"),
        ti.try_number,
        context.get("exception"),
    )


@dag(
    dag_id="retail_elt_monthly",
    schedule="@monthly",
    start_date=pendulum.datetime(2009, 12, 1, tz="UTC"),
    end_date=pendulum.datetime(2011, 12, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "on_failure_callback": alert_on_failure,
    },
    tags=["retail", "snowflake", "dbt"],
    doc_md=__doc__,
)
def retail_elt_monthly():
    load_raw = BashOperator(
        task_id="load_raw",
        bash_command=(
            f"cd {REPO} && {PYTHON} -m ingest.snowflake_load {{{{ logical_date.strftime('%Y-%m') }}}} data/landing"
        ),
        execution_timeout=timedelta(minutes=10),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --profiles-dir . --fail-fast",
        execution_timeout=timedelta(minutes=20),
    )

    publish_semantic_view = BashOperator(
        task_id="publish_semantic_view",
        bash_command=f"{DBT} run-operation create_semantic_view --profiles-dir .",
    )

    load_raw >> dbt_build >> publish_semantic_view


retail_elt_monthly()
