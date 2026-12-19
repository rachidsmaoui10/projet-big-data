#!/usr/bin/env bash
# Lancer les deux interfaces locales sur un environnement déjà préparé.
set -Eeuo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="$ROOT/.venv/bin/python"

if [[ ! -x "$PY" ]]; then
    echo "Environnement Python absent. Suivre la section Installation du README." >&2
    exit 1
fi
if [[ ! -f .env ]]; then
    echo "Fichier .env absent. Suivre la section Configuration du README." >&2
    exit 1
fi
if [[ ! -f data/external/taxi_zone_lookup.csv ]]; then
    echo "Référentiel TLC absent. Télécharger le CSV indiqué dans le README." >&2
    exit 1
fi
if [[ ! -f machine-learning_exercice5/models/taxi_price.joblib ]]; then
    echo "Modèle absent. Exécuter train.py comme indiqué dans le README." >&2
    exit 1
fi

set -a
source .env
set +a

# Vérifier les fichiers, la base et la disponibilité des ports avant lancement.
"$PY" - <<'PY'
import os
import socket
import psycopg
import streamlit

for port in (8501, 8502):
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as error:
            raise SystemExit(
                f"Port {port} indisponible : arrêter le serveur existant."
            ) from error

try:
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT EXISTS (SELECT 1 FROM dw.fact_trip)")
            if not cur.fetchone()[0]:
                raise SystemExit("Data Warehouse vide : exécuter le job Spark.")
except (psycopg.Error, KeyError) as error:
    raise SystemExit(
        "Data Warehouse indisponible : vérifier Docker, .env et l'ingestion."
    ) from error
print("Pré-requis vérifiés ; lancement des interfaces.")
PY

common=(
    --server.address 127.0.0.1
    --server.headless true
    --theme.base light
    --theme.primaryColor '#B48112'
    --theme.backgroundColor '#F4F6F9'
    --theme.secondaryBackgroundColor '#FFFFFF'
    --theme.textColor '#172B3B'
)

pids=()
cleanup() {
    if (( ${#pids[@]} > 0 )); then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
"$PY" -m streamlit run dataviz_exercice4/dashboard.py \
    "${common[@]}" --server.port 8501 &
pids+=("$!")
"$PY" -m streamlit run machine-learning_exercice5/app.py \
    "${common[@]}" --server.port 8502 &
pids+=("$!")

echo "Analyse métier : http://127.0.0.1:8501"
echo "Estimation     : http://127.0.0.1:8502"
echo "Ctrl+C arrête les deux applications (les conteneurs restent actifs)."
# Si un serveur quitte, arrêter l'autre au lieu de laisser un orphelin.
wait -n "${pids[@]}"
