#!/usr/bin/env bash
# À sourcer dans un terminal dédié. Aucun secret métier n'est lu ici.
export NYC_PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export AIRFLOW_VENV="${AIRFLOW_VENV:-$HOME/opt/nyc-airflow-venv}"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.local/share/nyc-airflow}"
export AIRFLOW__CORE__DAGS_FOLDER="$NYC_PROJECT_ROOT/orchestration/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8080
export PATH="$AIRFLOW_VENV/bin:$PATH"
