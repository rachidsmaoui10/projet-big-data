#!/usr/bin/env bash
# Environnement distinct du ML : contraintes officielles Apache Airflow.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source orchestration/env.sh
version=3.4.1
python3.12 -m venv "$AIRFLOW_VENV"
"$AIRFLOW_VENV/bin/python" -m pip install --no-cache-dir \
    "apache-airflow==$version" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-$version/constraints-3.12.txt"
"$AIRFLOW_VENV/bin/python" -m pip check
"$AIRFLOW_VENV/bin/airflow" version
