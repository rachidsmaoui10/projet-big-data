#!/usr/bin/env bash
# Execute la suite Spark/JDBC sur PostgreSQL reel, dans une base jetable.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
root=$PWD
[[ -f .env ]] || { echo "Fichier .env absent." >&2; exit 1; }
set -a
source .env
set +a
: "${POSTGRES_USER:?POSTGRES_USER manquant}"
: "${POSTGRES_DB:?POSTGRES_DB manquant}"
command -v sbt >/dev/null || { echo "sbt absent." >&2; exit 1; }

test_db="nyc_dw_it_$(date +%s)_$$"
[[ "$test_db" != "$POSTGRES_DB" && "$test_db" =~ ^nyc_dw_it_[0-9]+_[0-9]+$ ]]
psql_admin() {
    docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
        -d postgres -v ON_ERROR_STOP=1 "$@"
}
psql_test() {
    docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
        -d "$test_db" -v ON_ERROR_STOP=1 "$@"
}

writer="${NYC_WAREHOUSE_STAGE_WRITER:-jdbc}"
[[ "$writer" == jdbc || "$writer" == copy ]] || {
    echo "Writer invalide : jdbc ou copy." >&2; exit 2;
}
echo "Base de test isolee : $test_db (writer=$writer)"
# Le trap n'est arme qu'apres creation reussie de NOTRE base.
psql_admin -c "CREATE DATABASE \"$test_db\";"
cleanup() {
    local code=$?
    trap - EXIT
    if ! psql_admin -c "DROP DATABASE \"$test_db\";"; then
        echo "Nettoyage a verifier : $test_db" >&2
        if [[ "$code" == 0 ]]; then code=1; fi
    fi
    exit "$code"
}
trap cleanup EXIT
psql_test < "$root/spark_data_integration_exercice3/creation.sql"
psql_test < "$root/spark_data_integration_exercice3/tests/warehouse_fixture.sql"

(
    cd "$root/spark_data_integration_exercice2"
    NYC_RUN_INTEGRATION_TESTS=1 POSTGRES_DB="$test_db" NYC_WAREHOUSE_STAGE_WRITER="$writer" \
        sbt -batch "testOnly fr.cytech.integration.WarehouseIntegrationSpec"
)
echo "Tests d'integration termines."
