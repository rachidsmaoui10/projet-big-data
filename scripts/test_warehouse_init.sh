#!/usr/bin/env bash
# Test d'initialisation avec un role reel NOSUPERUSER dans une base jetable.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
[[ -f .env ]] || { echo "Fichier .env absent." >&2; exit 1; }
set -a
source .env
set +a
: "${POSTGRES_USER:?POSTGRES_USER manquant}"
: "${POSTGRES_DB:?POSTGRES_DB manquant}"
insertion="$(python3 scripts/render_warehouse_insertion.py)"
suffix="$(date +%s)_$$"
test_db="nyc_dw_init_it_$suffix"
test_role="nyc_init_role_$suffix"
[[ "$test_db" != "$POSTGRES_DB" && "$test_db" =~ ^nyc_dw_init_it_[0-9]+_[0-9]+$ ]]
[[ "$test_role" =~ ^nyc_init_role_[0-9]+_[0-9]+$ && "$test_role" != "$POSTGRES_USER" ]]
psql_admin() {
    docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
        -d postgres -v ON_ERROR_STOP=1 "$@"
}
psql_test() {
    docker compose exec -T postgres psql -X -U "$POSTGRES_USER" \
        -d "$test_db" -v ON_ERROR_STOP=1 "$@"
}
created_db=0
psql_admin -c "CREATE ROLE \"$test_role\" NOLOGIN NOSUPERUSER;"
cleanup() {
    local code=$?
    trap - EXIT
    if [[ "$created_db" == 1 ]]; then
        if ! psql_admin -c "DROP DATABASE \"$test_db\";"; then
            echo "Base temporaire a verifier : $test_db" >&2
            code=1
        fi
    fi
    if ! psql_admin -c "DROP ROLE \"$test_role\";"; then
        echo "Role temporaire a verifier : $test_role" >&2
        code=1
    fi
    exit "$code"
}
trap cleanup EXIT
psql_admin -c "CREATE DATABASE \"$test_db\" OWNER \"$test_role\";"
created_db=1

# SET ROLE ne transmet pas les privileges superutilisateur de la session.
for pass in 1 2; do
    echo "Initialisation $pass : role $test_role, base $test_db"
    {
        printf 'SET ROLE "%s";\n' "$test_role"
        cat <<'SQL'
DO $$
BEGIN
    IF (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
       OR pg_has_role(current_user, 'pg_read_server_files', 'MEMBER')
    THEN
        RAISE EXCEPTION 'Le test doit utiliser un role sans acces fichier serveur';
    END IF;
END $$;
SELECT current_user, rolsuper FROM pg_roles WHERE rolname = current_user;
SQL
        cat spark_data_integration_exercice3/creation.sql
        printf '%s\n' "$insertion"
        cat <<'SQL'
DO $$
BEGIN
    IF (SELECT count(*) FROM dw.dim_zone) <> 265
       OR (SELECT count(*) FROM dw.dim_hour) <> 24
       OR (SELECT count(*) FROM dw.dim_vendor) <> 4
       OR (SELECT count(*) FROM dw.dim_payment_type) <> 7
       OR (SELECT count(*) FROM dw.dim_rate_code) <> 7
       OR (SELECT count(*) FROM dw.fact_trip) <> 0
    THEN
        RAISE EXCEPTION 'Initialisation invalide';
    END IF;
END $$;
SELECT count(*) AS zones FROM dw.dim_zone;
SQL
    } | psql_test
done
echo "Initialisation sans superutilisateur et reexecution : OK."
