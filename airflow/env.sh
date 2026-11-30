# source this before running Airflow locally
REPO="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")/.." && pwd)"
export AIRFLOW_HOME="$REPO/airflow/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$REPO/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=True
export RETAIL_REPO="$REPO"
export DBT_BIN="${DBT_BIN:-$HOME/miniforge3/envs/sfde/bin/dbt}"
set -a; [ -f "$REPO/.env" ] && . "$REPO/.env"; set +a
export PATH="$HOME/miniforge3/envs/airflow/bin:$PATH"
# macOS: standard settings against fork-related deadlocks in forked Python workers
export NO_PROXY="*"
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export PIPELINE_PYTHON="${PIPELINE_PYTHON:-$HOME/miniforge3/envs/sfde/bin/python}"
