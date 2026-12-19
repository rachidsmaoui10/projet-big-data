#!/usr/bin/env bash
# Migration complete sur une base ephemere, jamais sur la base metier.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
[[ -f .env ]] || { echo "Fichier .env absent." >&2; exit 1; }
set -a
source .env
set +a
: "${POSTGRES_USER:?POSTGRES_USER manquant}"
: "${POSTGRES_DB:?POSTGRES_DB manquant}"
test_db="nyc_dw_partition_it_$(date +%s)_$$"
[[ "$test_db" != "$POSTGRES_DB" && "$test_db" =~ ^nyc_dw_partition_it_[0-9]+_[0-9]+$ ]]
psql_admin() {
    docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
        -d postgres -v ON_ERROR_STOP=1 "$@"
}
psql_test() {
    docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
        -d "$test_db" -v ON_ERROR_STOP=1 "$@"
}
psql_admin -c "CREATE DATABASE \"$test_db\";"
cleanup() {
    local code=$?
    trap - EXIT
    if ! psql_admin -c "DROP DATABASE \"$test_db\";"; then
        echo "Base temporaire a verifier : $test_db" >&2
        code=1
    fi
    exit "$code"
}
trap cleanup EXIT
sql=spark_data_integration_exercice3
migration="$sql/migrations/005_fact_trip_partition.sql"
psql_test < "$sql/tests/warehouse_pre_partition.sql"
psql_test < "$sql/tests/warehouse_fixture.sql"
psql_test < "$sql/tests/partition_seed.sql"

# Une vue externe rendrait le renommage dangereux : la migration doit refuser.
psql_test -c "CREATE VIEW dw.migration_guard_test AS SELECT trip_id FROM dw.fact_trip;"
if psql_test < "$migration"; then
    echo "ERREUR : migration acceptee avec vue dependante." >&2
    exit 1
fi
psql_test <<'SQL'
DO $$
BEGIN
    IF (SELECT relkind FROM pg_class WHERE oid = 'dw.fact_trip'::regclass) <> 'r'
       OR (SELECT count(*) FROM dw.fact_trip) <> 3
       OR to_regclass('dw.fact_trip_before_partition') IS NOT NULL
       OR to_regclass('dw.fact_trip_partitioned') IS NOT NULL
    THEN
        RAISE EXCEPTION 'La migration refusee a modifie la source';
    END IF;
END $$;
DROP VIEW dw.migration_guard_test;
SQL

psql_test < "$migration"
psql_test < "$sql/tests/partition_assert.sql"
# Backfill sur des faits historiques, puis seconde execution sans doublon.
for attempt in 1 2; do
    echo "Migration agregats : essai $attempt"
    psql_test < "$sql/migrations/006_dashboard_aggregates.sql"
    psql_test < "$sql/tests/dashboard_aggregate_assert.sql"
done
# Le script d'initialisation doit rester idempotent sur le schema migre.
psql_test < "$sql/creation.sql"
psql_test < "$sql/tests/partition_assert.sql"
psql_test < "$sql/tests/dashboard_aggregate_assert.sql"
echo "Migration PostgreSQL testee avec garde, parite exacte et sequence."
