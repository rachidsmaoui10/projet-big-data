# NYC Yellow Taxi | Data Engineering et Machine Learning

Projet de Data Engineering pour l'intelligence artificielle, CY Tech.
**Auteur : Rachid SMAOUI** · Données NYC TLC, janvier et février 2025.

## Résultat

| Indicateur | Valeur |
|---|---:|
| Trajets bruts | 7 052 769 |
| Trajets valides intégrés à PostgreSQL | 7 045 249 |
| Trajets en quarantaine | 7 520 |
| Éligibles au Machine Learning | 6 651 305 |
| RMSE finale sur février | 5,4043 USD |
| MAE finale sur février | 2,8522 USD |

Deux applications locales : [analyse métier](http://127.0.0.1:8501)
et [estimation du prix](http://127.0.0.1:8502). Leurs serveurs doivent
être démarrés avant d'ouvrir ces liens.

Le rapport figure dans [docs/rapport-projet-big-data.pdf](docs/rapport-projet-big-data.pdf).
Les captures proviennent de l'exécution réelle dans [reports/figures](reports/figures/).
Les contrôles et les résultats détaillés sont conservés dans
[docs/controle-conformite.md](docs/controle-conformite.md) et [reports](reports/).

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC : Parquet mensuels"] --> Collecte["Scala : collecte"]
    Collecte --> Local["data/raw (janvier)"]
    Local --> Raw["RustFS / nyc_raw"]
    Collecte -->|Février : direct S3| Raw
    Raw --> Spark["Job Scala / Spark : contrôle qualité"]
    Spark -->|Rejets| Q["RustFS / nyc_rejected"]
    Spark -->|Branche 1 : historique valide| P["RustFS / nyc_processed"]
    Spark -->|Branche 2 : transformations en mémoire| DB["PostgreSQL / dw"]
    Ref["Référentiel TLC + scripts SQL"] --> DB
    Ref --> Spark
    DB --> Dash["Streamlit : analyse OLAP"]
    P --> ML["Python : étude, entraînement, inférence"]
    ML --> App["Streamlit : estimation"]
```

- `spark_data_integration/` : exercice 1, téléchargement local, upload et
  transfert direct.
- `spark_data_integration_exercice2/` : exercice 2, job unique et deux branches.
- `spark_data_integration_exercice3/` : exercice 3, schéma SQL en flocon et
  insertion des références.
- `dataviz_exercice4/` : exercice 4, requêtes PostgreSQL et dashboard.
- `machine-learning_exercice5/` : exercice 5, benchmark, sélection de variables,
  entraînement, inférence, tests et interface facultative.
- `data/`, `notebooks/`, `references/`, `reports/`, `docs/` : arborescence
  du sujet. Les notebooks ne sont pas nécessaires pour exécuter le projet.

## Reproduire sur une machine neuve

Toutes les commandes ci-dessous sont à exécuter dans **Bash sous Linux**,
par exemple Ubuntu 24.04 dans WSL2. Sous Windows, ouvrir Ubuntu avec
`wsl -d Ubuntu-24.04` avant d'exécuter les commandes Bash.

### 1. Prérequis

Environnement utilisé : Ubuntu 24.04 WSL2, Java Temurin 17,
Scala 2.13.18, SBT 1.12.7, Spark 4.2.0, Python 3.12,
Docker Compose (RustFS 1.0.7 et PostgreSQL 16.16).
Le job Spark utilise trois cœurs locaux et un tas Java maximal de 4 Gio.
Prévoir environ 10 Gio de RAM, plusieurs gigaoctets d'espace libre pour
les images, les dépendances, les volumes PostgreSQL et les fichiers Spark
temporaires. Sur WSL2, vérifier aussi l'espace disponible sur le disque Windows.

Installer les utilitaires système si nécessaire :

```bash
sudo apt update
sudo apt install -y git curl unzip zip python3.12 python3.12-venv libgomp1
```

Docker Engine ou Docker Desktop (intégration WSL activée) doit être
opérationnel. Vérifier :

```bash
docker version
docker compose version
```

Installer [SDKMAN](https://sdkman.io/install/) si nécessaire. Depuis la racine
du dépôt cloné, activer les versions du fichier `.sdkmanrc` :

```bash
source "$HOME/.sdkman/bin/sdkman-init.sh"
sdk env install
sdk env
java -version
scala -version
sbt --script-version
```

Les projets Scala sont des projets SBT indépendants, importables dans IntelliJ
IDEA avec Java 17. Les options JVM nécessaires à Spark sont déjà déclarées
dans le `build.sbt` de l'exercice 2. Les exécutions validées ont été réalisées
en ligne de commande sous Ubuntu WSL2.

### 2. Configuration locale et Python

Depuis la racine du dépôt, ne jamais créer une nouvelle configuration par-dessus
un fichier `.env` existant : les volumes Docker peuvent déjà contenir des
données associées aux identifiants précédents.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --no-cache-dir -e '.[dashboard,ml]'
python -m pip check

if [ ! -f .env ]; then
  python - <<'PY'
from pathlib import Path
import secrets

config = Path(".env.example").read_text()
for token in ("CHANGE_ME_ACCESS", "CHANGE_ME_SECRET", "CHANGE_ME_PASSWORD"):
    config = config.replace(token, secrets.token_hex(16))
path = Path(".env")
path.write_text(config)
path.chmod(0o600)
PY
fi

set -a
source .env
set +a
docker compose up -d
docker compose ps
```

Attendre que PostgreSQL soit prêt et que RustFS réponde :

```bash
docker compose exec -T postgres pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"
curl -fsS "$S3_ENDPOINT/health"
```

Les services sont liés au loopback : RustFS API 9000, console 9001,
PostgreSQL 5433 sur l'hôte (5432 dans le conteneur).
Si une autre application occupe un port, l'arrêter ou adapter de façon cohérente
les variables de `.env`. Ne pas exposer les services à Internet.

### 3. Exercice 1 - collecter les données

```bash
(
  cd spark_data_integration
  sbt -batch test
  sbt -batch "run download 2025-01"
  sbt -batch "run upload 2025-01"
  sbt -batch "run direct 2025-02"
  sbt -batch "run list"
)
```

Les objets attendus sont `nyc_raw/yellow_tripdata_2025-01.parquet` et
`nyc_raw/yellow_tripdata_2025-02.parquet` dans le bucket défini par
`S3_BUCKET`. Seul janvier est enregistré dans `data/raw`.
La collecte vérifie la taille et l'empreinte SHA-256 des objets, évite
l'écrasement en exécution séquentielle et contrôle la signature Parquet.

### 4. Exercice 3 - préparer le schéma (avant la branche 2 de l'exercice 2)

```bash
mkdir -p data/external
curl -fL --retry 2 \
  https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv \
  -o data/external/taxi_zone_lookup.csv

docker compose cp data/external/taxi_zone_lookup.csv postgres:/tmp/taxi_zone_lookup.csv

docker compose exec -T postgres psql -v ON_ERROR_STOP=1 \
  -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  < spark_data_integration_exercice3/creation.sql

docker compose exec -T postgres psql -v ON_ERROR_STOP=1 \
  -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  < spark_data_integration_exercice3/insertion.sql
```

Le schéma `dw` comprend une table de faits et neuf dimensions, avec
normalisation des zones et du calendrier. Le CSV est utilisé également par
Spark et l'interface d'inférence.

### 5. Exercice 2 - validation et ingestion multi-branche

```bash
# Choisir un répertoire temporaire avec assez d'espace, si nécessaire :
# export SPARK_LOCAL_DIRS=/chemin/vers/disque/avec/espace/spark-tmp
(
  cd spark_data_integration_exercice2
  sbt -batch test
  sbt -batch "run run 2025-01 2025-02"
)
```

Les commandes `profile`, `audit`, `clean` (sans ingestion SQL) sont également
disponibles. La commande `run` effectue les deux branches dans le même job.
Elle réécrit les partitions mensuelles nettoyées et rejetées dans RustFS,
puis publie les lignes valides dans PostgreSQL via une table de transit.
Le remplacement des mois SQL est transactionnel et la réexécution
séquentielle ne duplique pas les trajets.

Vérification SQL :

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 \
  -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  'SELECT source_month, count(*) AS trajets, sum(total_amount) AS montant_net
   FROM dw.fact_trip GROUP BY source_month ORDER BY source_month;'
```

Résultats de l'exécution de référence :

| Mois | Trajets | Montant net (USD) |
|---|---:|---:|
| 2025-01 | 3 473 035 | 88 087 902,67 |
| 2025-02 | 3 572 214 | 89 279 274,87 |
| Total | 7 045 249 | 177 367 177,54 |

Les sources TLC peuvent être mises à jour par leur producteur ; les résultats
ci-dessus correspondent aux fichiers effectivement collectés, et non à une
promesse de résultats identiques si les données publiques changent.

### 6. Exercice 4 - contrôle de l'agrégation

```bash
python dataviz_exercice4/data_access.py
```

Le script vérifie les totaux de neuf sections d'agrégation et la cohérence
du filtre mensuel. Le lancement du dashboard est indiqué à l'étape 8.

### 7. Exercice 5 - reconstruire le modèle

```bash
python -m pytest -q machine-learning_exercice5/tests
python -m flake8 machine-learning_exercice5

python -u machine-learning_exercice5/benchmark.py
python -u machine-learning_exercice5/feature_study.py
python -u machine-learning_exercice5/feature_selection.py
python -u machine-learning_exercice5/train.py

python machine-learning_exercice5/inference.py \
  --pickup-datetime '2025-02-15 18:30:00' --distance 3.2 \
  --duration 900 --pickup-zone 161 --dropoff-zone 237 --rate-code 1
```

Le modèle `machine-learning_exercice5/models/taxi_price.joblib` est reconstruit
localement. Le benchmark et l'étude de variables sont basés sur janvier ; le
test final est effectué sur février. Le modèle initial a déjà été évalué sur
février, donc l'évaluation révisée n'est pas un test totalement inédit.
Le résultat de référence de l'inférence est 25,83 USD. Les détails et les
limitations sont précisés dans [le README de l'exercice 5](machine-learning_exercice5/README.md).

Les fichiers JSON versionnés contiennent les résultats de l'exécution de
référence. Relancer les scripts les régénère (notamment les temps de calcul).
Les scripts d'entraînement et d'inférence ne sont pas des notebooks.
La documentation NumPyDoc a été traitée via Pyment 0.3.3, dans une copie
temporaire ; les sections perdues ont été restaurées, l'équivalence AST
vérifiée, puis Flake8 et les 29 tests ont été relancés. Éviter
`pyment -w` directement sur le code validé.

### 8. Démarrer les deux interfaces

Une fois les données et le modèle disponibles, exécuter depuis la racine :

```bash
bash scripts/run_dashboards.sh
```

Puis ouvrir dans le navigateur hôte :

- [Dashboard analytique](http://127.0.0.1:8501)
- [Estimation du prix](http://127.0.0.1:8502)

Le script vérifie les prérequis, la base de données et les ports. Il lance
deux serveurs Streamlit liés à l'interface locale. `Ctrl+C` arrête les
deux applications sans supprimer les données. Arrêter d'abord les anciennes
instances Streamlit si les ports 8501 et 8502 sont occupés.

Pour vérifier l'accessibilité des serveurs :

```bash
curl -fsS http://127.0.0.1:8501/_stcore/health
curl -fsS http://127.0.0.1:8502/_stcore/health
```

Sous Windows, on peut utiliser `curl.exe` dans PowerShell pour ce contrôle.
Le serveur local n'est pas une application hébergée sur Internet.

## Arrêt, sources et limites

```bash
docker compose down
```

Les volumes persistent après cet arrêt. Ne pas ajouter `-v` sauf volonté
explicite de supprimer les données stockées. Le fichier `.env`, les gros
Parquet, le CSV de référence et les artefacts joblib ne sont pas versionnés.
Toutes les étapes nécessaires à leur reconstruction sont décrites ci-dessus.

Source officielle : [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Le dictionnaire de données est archivé dans `references/`.

Le modèle couvre les trajets éligibles de janvier-février 2025 ; l'estimation
est conditionnelle aux informations fournies, y compris distance, durée et
tarif applicable. Elle ne constitue pas un devis garanti avant départ et
n'inclut pas les pourboires en espèces. Les trajets chers ont une erreur
plus importante. Les règles de qualité projet sont documentées dans le rapport.
Le périmètre comprend les cinq exercices obligatoires et le frontend ML
facultatif ; l'orchestration de l'exercice 6 n'est pas implémentée.
