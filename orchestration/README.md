# Exercice 6 — Orchestration de l'intégration et CI

Airflow 3.4.1 (Python 3.12) orchestre les exécutables Scala et Spark
déjà présents. Démonstration sur WSL/Linux, sans Kubernetes ni
nouvelle copie de RustFS ou PostgreSQL.

## Graphe et supervision

```mermaid
flowchart LR
    A["Référentiel TLC"] --> B["Collecte mensuelle RustFS"]
    B --> C["Spark : qualité, Parquet, PostgreSQL, OLAP"]
    C --> D["Contrôle de publication par UUID"]
```

- Planification : le 15 de chaque mois à 06:00 UTC. Le mois source
  est celui situé trois mois calendaires avant le déclenchement
  (le 15 avril pour janvier). La [TLC annonce une publication avec
  généralement deux mois de décalage](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
  Cette marge est une décision de planification, pas une garantie de disponibilité.
- Pas de rattrapage automatique ; un seul run actif. Le DAG est initialement
  en pause pour éviter tout import involontaire. Les reprises sont bornées.
- Les tâches de collecte réutilisent l'exercice 1. Spark réutilise
  `scripts/run_spark.sh run` avec le JAR assemblé. La publication des
  agrégats est déjà effectuée dans la transaction de remplacement des faits ;
  aucun double rafraîchissement.
- La dernière tâche reçoit l'UUID du succès Spark via XCom. Elle contrôle
  l'audit de ce run, la publication RustFS/warehouse et l'égalité des
  volumes, montants en centimes et éligibles ML entre les faits et les
  agrégats daily, zone et rate. Elle échoue si un run plus récent a pris
  la place ou si une mesure diverge. Les résultats figurent dans les logs.
- Airflow supervise statuts, tentatives et durées des tâches ; `dw.etl_run`
  conserve volumes, rejets, timestamps des étapes et identifiant Spark.
- Ne pas lancer simultanément des imports manuels hors Airflow. Le DAG
  n'est pas une transaction distribuée et ne garantit pas la disponibilité
  d'une source non encore publiée ; relancer explicitement le mois en échec.
  Les dates supportées sont bornées par les dimensions (2009–2035).
- Cette orchestration n'entraîne pas un nouveau modèle ML sur les mois importés.

## Installation et validation

Prérequis : infrastructure Docker Compose démarrée, warehouse initialisé
avec `scripts/init_warehouse.sh`, JAR de l'exercice 2 construit
(`sbt -batch test assembly`), Java/SBT et Spark installés, et fichier
`.env` local. Le DAG utilise les mêmes données et commandes que le pipeline.
Exécuter dans un terminal Linux/WSL dédié depuis la racine :

```bash
bash orchestration/install.sh
source orchestration/env.sh
airflow version
airflow db migrate
"$AIRFLOW_VENV/bin/python" -m unittest discover -s orchestration/tests -v
```

L'installation Airflow est isolée du virtualenv ML et utilise
les [contraintes officielles](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html).
Les métadonnées et logs Airflow sont conservés dans `$AIRFLOW_HOME`
(hors dépôt par défaut). Le scheduler/UI n'est pas nécessaire pour le test.

Test réel, sur un mois déjà chargé, sans importer d'autre mois :

```bash
export SPARK_MASTER='local[3]'
# Optionnel : SPARK_LOCAL_DIRS vers un disque disposant d'espace libre.
airflow dags test nyc_taxi_monthly '2025-04-15T06:00:00+00:00' \
  --dagfile-path orchestration/dags/nyc_taxi.py \
  --conf '{"month":"2025-01"}'
```

**Ce test exécute réellement les tâches et republie janvier**, comme
une réexécution ETL normale ; ne pas le lancer avec un autre import actif.
Le montant et les faits doivent rester identiques en valeur. L'opération
ne modifie ni le modèle ni le test de mars.

Pour observer le graphe et planifier réellement les prochains mois :

```bash
source orchestration/env.sh
airflow standalone
```

Ouvrir http://127.0.0.1:8080 dans le navigateur, utiliser l'identifiant
local fourni par Airflow, puis consulter le DAG `nyc_taxi_monthly`.
Pour activer l'automatisation, vérifier d'abord le mois et les ressources,
puis lever la pause du DAG. Le premier déclenchement automatique peut
intervenir immédiatement sur le dernier intervalle échu.
Ne jamais rendre le serveur de démonstration accessible publiquement.
L'arrêter avec Ctrl+C ; les services de données restent actifs.
Pour une exécution de production, prévoir un déploiement Airflow persistant,
une authentification adaptée et des alertes.

## GitHub Actions

Le workflow `.github/workflows/ci.yml` se déclenche sur chaque push
et pull request. Il sépare :

1. Scala / Java 17 : `sbt test` pour chaque module, assembly Spark et
   tests PostgreSQL COPY sur une base CI jetable, sans données TLC.
2. Python 3.12 : dépendances du projet, `pip check`, pytest ML,
   tests des scripts et flake8.
3. Airflow : installation séparée et tests du contrat du DAG et du wrapper.

Aucun secret local ni donnée métier n'est transféré vers la CI.
Les tests de l'orchestration simulent les exécutables pour vérifier les
arguments et la propagation des échecs ; ils ne constituent pas une
preuve d'exécution de Spark dans Airflow. Le test réel ci-dessus fournit
cette preuve. Le statut GitHub Actions se vérifie après le premier push.
