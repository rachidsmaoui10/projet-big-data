#!/usr/bin/env bash
# Une étape du DAG ; aucun secret dans les arguments Airflow.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

usage() {
    echo "Usage : $0 zones|direct|spark YYYY-MM | verify YYYY-MM UUID" >&2
    exit 2
}

[[ $# -ge 2 ]] || usage
step="$1"
month="$2"
[[ "$month" =~ ^[0-9]{4}-(0[1-9]|1[0-2])$ ]] || usage
# Les dimensions du warehouse couvrent 2009 à 2035.
year="${month:0:4}"
(( 10#$year >= 2009 && 10#$year <= 2035 )) || usage
uuid_re='^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
case "$step" in
    zones|direct|spark) [[ $# -eq 2 ]] || usage ;;
    verify) [[ $# -eq 3 && "$3" =~ $uuid_re ]] || usage ;;
    *) usage ;;
esac
[[ -f .env ]] || { echo "Configuration .env absente." >&2; exit 1; }

# La configuration reste chargée par le processus exécutant le traitement.
set -a
source .env
set +a

case "$step" in
    zones)
        cd spark_data_integration
        export REFERENCE_DIR="$root/data/external"
        exec sbt -batch "run download-zones"
        ;;
    direct)
        cd spark_data_integration
        exec sbt -batch "run direct $month"
        ;;
    spark)
        # Le pipeline publie faits et agrégats dans la même transaction.
        # Son UUID de succès sert de contrat entre les deux tâches.
        out="$(mktemp -t nyc-etl.XXXXXXXX)"
        trap 'rm -f -- "$out"' EXIT
        bash scripts/run_spark.sh run "$month" 2>&1 | tee "$out"
        run_id="$(sed -nE 's/.*ETL run_id=([0-9a-f-]{36}), statut=SUCCESS.*/\1/p' "$out")"
        if [[ ! "$run_id" =~ $uuid_re ]]; then
            echo "UUID ETL de succès absent ou ambigu." >&2
            exit 1
        fi
        # BashOperator pousse uniquement cette dernière ligne dans XCom.
        printf '%s\n' "$run_id"
        ;;
    verify)
        : "${POSTGRES_USER:?POSTGRES_USER manquant}"
        : "${POSTGRES_DB:?POSTGRES_DB manquant}"
        exec docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
            -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 \
            -v "month=$month-01" -v "run_id=$3" \
            < orchestration/verify_publication.sql
        ;;
esac
