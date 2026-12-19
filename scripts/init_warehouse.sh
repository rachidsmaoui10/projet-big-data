#!/usr/bin/env bash
# Initialisation du Data Warehouse a partir du depot, sans COPY serveur.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
root=$PWD
[[ -f .env ]] || { echo "Fichier .env absent." >&2; exit 1; }
set -a
source .env
set +a
: "${POSTGRES_USER:?POSTGRES_USER manquant}"
: "${POSTGRES_DB:?POSTGRES_DB manquant}"
# La collecte verifie aussi l'empreinte distante si le CSV existe deja.
echo "Verification / collecte du referentiel TLC (exercice 1)."
(
    cd spark_data_integration
    REFERENCE_DIR="$root/data/external" sbt -batch "run download-zones"
)
# Validation avant toute modification SQL. Le referentiel est petit.
insertion="$(python3 scripts/render_warehouse_insertion.py)"
psql_dw() {
    docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
        -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 "$@"
}
psql_dw < spark_data_integration_exercice3/creation.sql
printf '%s\n' "$insertion" | psql_dw
psql_dw -c "SELECT count(*) AS zones FROM dw.dim_zone;"
echo "Data Warehouse initialise."
