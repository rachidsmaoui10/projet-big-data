# NYC Yellow Taxi — Data Engineering et Machine Learning

Projet de Big Data — CY Tech.
**Auteur : Rachid SMAOUI.**

[Mini-rapport PDF](docs/rapport-projet-big-data.pdf) ·
[Rapport Markdown](docs/rapport.md) ·
[Contrôles de conformité](docs/controle-conformite.md) ·
[Résultats expérimentaux](reports/) ·
[Reproduction sur clone neuf](docs/reproductibilite.md)

## Résultats de référence

| Indicateur | Résultat |
|---|---:|
| Trajets bruts, janvier–février 2025 | 7 052 769 |
| Trajets valides dans PostgreSQL | 7 045 249 |
| Trajets rejetés, janvier–février | 7 520 |
| Éligibles ML, janvier–février | 6 651 305 |
| Montant net enregistré (janvier–février) | 177 367 177,54 USD |
| Latence médiane SQL + récupération, dashboard global (après optimisation) | 0,713 s |
| Test ML final, mars 2025 (3 896 662 trajets) | RMSE 5,8067 USD ; MAE 3,1455 USD |
| Orchestration Airflow, réexécution de janvier | 4 tâches réussies, 337,36 s |

Dans le projet principal, mars est traité dans le Data Lake pour le test ML ;
les chiffres du dashboard portent sur janvier et février. La publication
complète de mars a également réussi dans le clone isolé après correction
du changement d'heure : 11 168 030 trajets réconciliés sur trois mois,
aucune durée incohérente. Voir [la preuve détaillée](docs/reproductibilite.md#validation-après-correction-du-changement-dheure). Les chiffres ci-dessus
correspondent aux fichiers et exécutions de référence, non à une garantie
de reproduction bit à bit si les sources, l'ordre des lignes ou le matériel
changent.

Le 20 décembre 2026, le pipeline principal a été reconstruit dans un clone
local neuf (`e973a4e`), avec un environnement Python et des volumes Docker
isolés sur le même poste : effectifs, montants, empreintes et métriques ML
reproduits, modèle identique octet pour octet, interfaces affichées.
Voir [les preuves et le périmètre](docs/reproductibilite.md).

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC : fichiers mensuels"] --> Collecte["Scala : collecte"]
    Collecte --> Raw["RustFS : nyc_raw"]
    Collecte --> Ref["RustFS : nyc_reference"]
    Raw --> Spark["Spark : contrôle qualité"]
    Ref --> Spark
    Spark --> Q["RustFS : nyc_rejected"]
    Spark --> P["Branche 1 : nyc_processed"]
    Spark --> DB["Branche 2 : PostgreSQL dw"]
    Ref --> DB
    DB --> Agg["Agrégats OLAP"]
    Agg --> Dash["Streamlit : analyse métier"]
    P --> ML["Python : sélection, entraînement, évaluation"]
    ML --> Registry["RustFS : registre de modèles"]
    ML --> App["Streamlit : reconstitution du montant"]
    Airflow["Airflow : orchestration"] -.-> Collecte
    Airflow -.-> Spark
```

- `spark_data_integration/` : collecte locale et directe, référentiel TLC.
- `spark_data_integration_exercice2/` : validation, quarantaine et deux branches.
- `spark_data_integration_exercice3/` : schéma SQL en flocon, migrations,
  dimensions et tests.
- `dataviz_exercice4/` : accès OLAP et interface Streamlit.
- `machine-learning_exercice5/` : scripts ML, tests et registre.
- `orchestration/` : DAG mensuel Airflow ; `.github/workflows/ci.yml` : CI.
- `scripts/` : lancement, initialisation et tests d'intégration.
- `data/`, `references/`, `notebooks/`, `reports/`, `docs/` : arborescence du sujet.

## Démarrage rapide — depuis un clone neuf

Exécuter les commandes **dans Bash Linux** (Ubuntu 24.04/WSL2 testé).
Sous Windows, ouvrir Ubuntu, par exemple `wsl -d Ubuntu-24.04`, puis se
placer dans la racine du dépôt. Arrêter les anciens services qui occupent
les mêmes ports. Ne jamais écraser un `.env` ni supprimer des volumes
existants pour suivre ce guide.

### 1. Prérequis

JDK Temurin 17, Scala 2.13.18, SBT 1.12.7, Spark 4.2.0 (Hadoop 3.5.0),
Python 3.12 et Docker Compose. Les images sont fixées à RustFS 1.0.7
et PostgreSQL 16.16. Prévoir environ 10 Gio de RAM et plusieurs dizaines
de Go disponibles pour dépendances, volumes, WAL et fichiers temporaires.
Sur WSL2 vérifier l'espace du disque hébergeant Docker.

```bash
sudo apt update
sudo apt install -y git curl unzip zip python3.12 python3.12-venv libgomp1
docker version
docker compose version
```

Installer [SDKMAN](https://sdkman.io/install/) s'il n'est pas présent, puis
utiliser les versions de `.sdkmanrc` depuis la racine :

```bash
source "$HOME/.sdkman/bin/sdkman-init.sh"
sdk env install
sdk env
java -version
scala -version
sbt --script-version
```

Installer Spark si la distribution exacte manque. Le téléchargement est
volumineux ; choisir au besoin un répertoire situé sur un disque spacieux.

```bash
mkdir -p "$HOME/opt"
(
  set -e
  mkdir -p "$HOME/opt/spark-downloads"
  cd "$HOME/opt/spark-downloads"
  base=https://archive.apache.org/dist/spark/spark-4.2.0
  file=spark-4.2.0-bin-hadoop3.tgz
  curl -fL --retry 3 "$base/$file" -o "$file"
  curl -fL --retry 3 "$base/$file.sha512" -o "$file.sha512"
  sha512sum -c "$file.sha512"
  tar -xzf "$file" -C "$HOME/opt"
)
export SPARK_HOME="$HOME/opt/spark-4.2.0-bin-hadoop3"
export PATH="$SPARK_HOME/bin:$PATH"
spark-submit --version
```

Pour IntelliJ, importer les modules SBT avec Java 17, activer
« Add dependencies with provided scope to classpath » et, si nécessaire,
ajouter l'option VM `--add-exports java.base/sun.nio.ch=ALL-UNNAMED`.
La validation de référence a été effectuée en ligne de commande et non
dans IntelliJ.

### 2. Configuration et démarrage des services

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dashboard,ml]'
python -m pip check

if [ ! -f .env ]; then
  (umask 077; cp .env.example .env)
  python - <<'PY'
from pathlib import Path
import secrets

path = Path(".env")
config = path.read_text()
for token in ("CHANGE_ME_ACCESS", "CHANGE_ME_SECRET", "CHANGE_ME_PASSWORD"):
    config = config.replace(token, secrets.token_hex(16))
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

Attendre la disponibilité des deux services :

```bash
docker compose exec -T postgres pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"
curl -fsS "$S3_ENDPOINT/health"
```

RustFS API : 9000 ; console : 9001 ; PostgreSQL : 5433 sur l'hôte.
Les ports sont liés à 127.0.0.1. Les identifiants sont locaux et
`.env` est ignoré par Git. Ne pas exposer les services à Internet.

### 3. Collecte et initialisation du warehouse (exercices 1 et 3)

```bash
(
  set -e
  cd spark_data_integration
  sbt -batch test
  sbt -batch "run download-zones"
  sbt -batch "run download 2025-01"
  sbt -batch "run upload 2025-01"
  sbt -batch "run direct 2025-02"
  sbt -batch "run list"
)
bash scripts/init_warehouse.sh
```

La commande `download-zones` conserve le CSV local et sa copie canonique
dans `nyc_reference/`. L'initialisation vérifie les 265 zones, exécute
`creation.sql` puis `insertion.sql` via un flux COPY côté client, sans
copie manuelle dans le conteneur ni privilège superutilisateur requis
pour le chargement du CSV. Elle est réexécutable. Les migrations numérotées
sont réservées aux installations historiques : un clone neuf utilise
directement le schéma final de `creation.sql`.

### 4. Compiler et lancer le job Spark (exercice 2)

```bash
(cd spark_data_integration_exercice2 && sbt -batch test assembly)
export SPARK_MASTER='local[3]'
# Optionnel : SPARK_LOCAL_DIRS vers un disque spacieux (répertoire existant).
# export SPARK_LOCAL_DIRS=/chemin/vers/spark-tmp
bash scripts/run_spark.sh run 2025-01
bash scripts/run_spark.sh run 2025-02
bash scripts/run_spark.sh verify-keys 2025-01
bash scripts/run_spark.sh verify-keys 2025-02
```

Le script lance le JAR assemblé par `spark-submit` avec un driver de 4 Gio,
les dépendances Spark en provided et le connecteur S3A adapté à Hadoop 3.5.0.
Le master est configurable. Les dates TLC sont sans fuseau : Spark impose
UTC comme convention interne de calcul civil, sans décaler les heures
locales enregistrées. Les durées sont contrôlées entre 0 et 86 400 secondes.
Sur le poste de référence, les deux mois sont
traités successivement afin de maîtriser la RAM. Sur un environnement
dimensionné, la commande multi-mois équivalente est :

```bash
# Alternative aux deux commandes run précédentes, pas une étape supplémentaire.
spark-submit --class fr.cytech.integration.Main \
  --master 'local[3]' --driver-memory 4g \
  --packages org.apache.hadoop:hadoop-aws:3.5.0 \
  spark_data_integration_exercice2/target/scala-2.13/nyc-taxi-integration.jar \
  run 2025-01 2025-02
```

Le job écrit les parquets valides et les rejets dans RustFS. Il charge
PostgreSQL via COPY par partition Spark, remplace le mois SQL dans une
transaction et rafraîchit ses agrégats BI dans la même transaction.
Le contrôle `verify-keys` compare exactement les multisets d'empreintes
dans les deux stockages. La Spark UI est accessible pendant l'exécution
(4040 ou un port suivant). Les modes `profile`, `audit`, `check` et
`clean` sont disponibles ; `clean` ne publie pas les faits SQL.

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 \
  -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  'SELECT source_month, count(*) AS trajets, sum(total_amount) AS montant
   FROM dw.fact_trip GROUP BY source_month ORDER BY source_month;'
```

| Mois | Trajets | Montant net (USD) |
|---|---:|---:|
| 2025-01 | 3 473 035 | 88 087 902,67 |
| 2025-02 | 3 572 214 | 89 279 274,87 |
| Total | 7 045 249 | 177 367 177,54 |

### 5. Contrôler et ouvrir le dashboard (exercice 4)

```bash
python -m flake8 dataviz_exercice4
python dataviz_exercice4/data_access.py
# Facultatif : mesure non mise en cache et comparaison avec les faits.
python -u dataviz_exercice4/benchmark_dashboard.py
```

Pour ouvrir uniquement le dashboard, dans un autre terminal Bash avec
le virtualenv et les variables de `.env` chargés :

```bash
python -m streamlit run dataviz_exercice4/dashboard.py \
  --server.address 127.0.0.1 --server.port 8501
```

Ouvrir http://127.0.0.1:8501 dans le navigateur hôte. Arrêter ce serveur
avec Ctrl+C avant d'utiliser le lanceur des deux interfaces à l'étape 7.

### 6. Reconstruire et évaluer le modèle (exercice 5)

Ces commandes sont destinées à un clone neuf et à un registre neuf.
Elles régénèrent les rapports JSON ; ne pas relancer l'entraînement dans
le dépôt de référence pour une simple démonstration. La sélection est
fondée exclusivement sur janvier ; février est une validation temporelle.

```bash
python -m pytest -q machine-learning_exercice5/tests
python -m flake8 machine-learning_exercice5
python -u machine-learning_exercice5/benchmark.py
python -u machine-learning_exercice5/feature_study.py
python -u machine-learning_exercice5/feature_selection.py
python machine-learning_exercice5/train.py --check-selection
python -u machine-learning_exercice5/train.py
model_sha=$(sha256sum machine-learning_exercice5/models/taxi_price.joblib | cut -d' ' -f1)
val_sha=$(sha256sum reports/ml_validation_metrics.json | cut -d' ' -f1)
```

Figer l'empreinte puis collecter mars et traiter **uniquement la branche 1** :

```bash
(cd spark_data_integration && sbt -batch "run direct 2025-03")
bash scripts/run_spark.sh clean 2025-03
python -u machine-learning_exercice5/evaluate_final.py \
  --expected-sha256 "$model_sha" \
  --validation-report-sha256 "$val_sha"
```

Mars était inédit lors du premier test historique ; une reconstruction
aujourd'hui reproduit le protocole mais ne constitue pas un nouveau
test indépendant. Ne pas utiliser les résultats de mars pour régler
un nouveau modèle. Vérifier `rmse_below_10` dans le rapport final.

```bash
python machine-learning_exercice5/model_registry.py publish \
  --version v2 --expected-sha256 "$model_sha"
python machine-learning_exercice5/model_registry.py verify \
  --version v2 --expected-sha256 "$model_sha"
python machine-learning_exercice5/inference.py \
  --pickup-datetime '2025-02-15 18:30:00' --distance 3.2 \
  --duration 900 --pickup-zone 161 --dropoff-zone 237 --rate-code 1
```

L'exemple suppose un registre neuf (préfixe v2 libre). La version v1
historique reste intacte ; v2 contient le même modèle et les rapports
réévalués après correction des durées civiles. Les métriques sont
identiques, mais les temps et empreintes des rapports ont changé.
Une version publiée ne peut pas être remplacée avec un contenu divergent :
si v2 existe déjà, la vérifier/restaurer ou choisir un nouveau préfixe libre
pour une nouvelle exécution (par exemple v3). Sur un RustFS contenant déjà le modèle de référence, préférer
la restauration vérifiée décrite dans le
[README ML](machine-learning_exercice5/README.md). L'empreinte historique
est consignée dans `reports/ml_final_metrics.json` ; l'artefact local
n'est pas dans Git. Résultat historique du cas d'inférence : 25,83 USD.
Le modèle reconstitue le montant enregistré après trajet ; ce n'est
pas un devis avant départ et le montant exclut les pourboires en espèces.

### 7. Démarrer les deux interfaces

```bash
bash scripts/run_dashboards.sh
```

- Analyse métier : http://127.0.0.1:8501
- Reconstitution du montant : http://127.0.0.1:8502

Ouvrir ces liens après le démarrage. Ctrl+C arrête les applications, sans
supprimer les données. Pour vérifier les serveurs depuis un autre terminal :

```bash
curl -fsS http://127.0.0.1:8501/_stcore/health
curl -fsS http://127.0.0.1:8502/_stcore/health
```

Sous Windows, utiliser éventuellement `curl.exe` dans PowerShell.

### 8. Orchestration facultative et contrôles

Le [guide Airflow](orchestration/README.md) contient l'installation isolée,
le test réel d'un mois, le lancement du scheduler et les consignes
d'activation. Le DAG est initialement en pause et publie les prochains
mois uniquement après activation explicite.

Tests supplémentaires sur bases temporaires isolées, pendant que
PostgreSQL est actif et sans ingestion concurrente :

```bash
python -m unittest discover -s scripts/tests -v
bash scripts/test_warehouse_init.sh
bash scripts/test_warehouse_migration.sh
NYC_WAREHOUSE_STAGE_WRITER=copy bash scripts/test_warehouse_integration.sh
NYC_WAREHOUSE_STAGE_WRITER=jdbc bash scripts/test_warehouse_integration.sh
```

La CI est définie pour push et pull request. Les quatre jobs ont réussi
sur la branche `main` après fusion (commit `09500ec`,
[exécution GitHub Actions](https://github.com/rachidsmaoui10/projet-big-data/actions/runs/50648548256)). Les mesures
de performance et les traitements sur les données TLC sont locaux.
Le pipeline principal du guide a été vérifié sur un clone neuf et des
volumes distincts ; les tests d’intégration supplémentaires et
le DAG Airflow ont été exécutés sur le projet original, et non répétés
dans ce clone initial. Après correction, le clone a aussi chargé le mois
de mars complet et vérifié la parité des trois mois.

## Arrêt et sources

```bash
docker compose stop
```

Les volumes persistent. Ne pas ajouter `-v` à `docker compose down`
sauf décision explicite de supprimer les données. Ne pas publier les
secrets, les données brutes, les artefacts joblib ou les caches.

Source : [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Le dictionnaire de données est archivé dans `references/`. Les seuils de
qualité du projet, les choix et les limites sont détaillés dans le rapport.
