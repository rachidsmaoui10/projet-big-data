# NYC Yellow Taxi
## Projet de Big Data

**Rachid SMAOUI — CY Tech / CY Cergy Paris Université**

**Intervenant : Rakib Sheikh — 20 décembre 2026**

## 1. Architecture et résultats

L'objectif est de transformer des fichiers mensuels de la NYC Taxi &
Limousine Commission (TLC) en données analytiques et en données utilisables
par un modèle de régression. L'architecture sépare le stockage brut,
les transformations et les usages. Scala/Spark réalise les deux branches
dans un même job ; PostgreSQL sert les analyses OLAP, tandis que Python
lit les parquets nettoyés pour le Machine Learning.

```mermaid
flowchart LR
    TLC["NYC TLC"] --> E1["Scala : collecte"]
    E1 --> Raw["RustFS : brut"]
    E1 --> Ref["RustFS : référence zones"]
    Raw --> E2["Spark : qualité"]
    Ref --> E2
    E2 --> Q["Quarantaine"]
    E2 --> P["Branche 1 : Parquet valide"]
    E2 --> DW["Branche 2 : PostgreSQL flocon"]
    Ref --> DW
    DW --> A["Agrégats OLAP"]
    A --> BI["Dashboard Streamlit"]
    P --> ML["Python : ML"]
    ML --> M["Registre RustFS"]
    ML --> UI["Inférence"]
    AF["Airflow"] -.-> E1
    AF -.-> E2
```

Le périmètre analytique couvre janvier et février 2025 : 7 045 249 trajets
valides, 177 367 177,54 USD de montant net enregistré. Mars est réservé
au test final du modèle dans le projet principal, sans alimentation du
warehouse de référence. Une validation supplémentaire a chargé mars
complètement en PostgreSQL dans le clone isolé après correction du
changement d'heure. L'ensemble
est exécuté sous Ubuntu/WSL2, Java 17, Scala 2.13.18, Spark 4.2.0,
RustFS 1.0.7, PostgreSQL 16.16 et Python 3.12. Les temps sont des mesures
sur ce poste, pas des SLA garantis.

## 2. Exercice 1 — Collecte et Data Lake

Trois modes Scala sont mis en œuvre : `download` en local dans `data/raw`,
`upload` du fichier vers `nyc_raw/`, et `direct` depuis la source HTTP
vers RustFS sans fichier local intermédiaire. Janvier est collecté par
le parcours local puis upload ; février et mars par transfert direct.

| Fichier source | Taille (octets) | SHA-256 |
|---|---:|---|
| Janvier 2025 | 59 158 238 | `9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a` |
| Février 2025 | 60 343 086 | `037cba555a73663f3a51a2c27816e40e3feb364769942bdf122b9da31e377bd3` |
| Mars 2025 | 69 964 745 | `20c4b77cce457b7cfdae77c5069ca7dc91c167f876a41467f4502ab69487a186` |

Contrôles : signature Parquet, taille et empreinte SHA-256, vérification
du contenu transféré, refus d'écrasement d'un objet différent en
réexécution séquentielle. Les erreurs transitoires déclenchent au plus
trois tentatives au total ; chaque tentative rouvre le flux. Les erreurs
permanentes ne sont pas retentées. Le référentiel TLC est téléchargé et
validé automatiquement (265 zones distinctes, en-tête et contenu CSV)
puis conservé sous `nyc_reference/taxi_zone_lookup.csv`.
La journalisation utilise SLF4J.

Validation : 15 tests Scala réussis ; nouveaux transferts réels vérifiés
dans un bucket de test. La coupure réseau est simulée par test unitaire,
et non par interruption réelle d'Internet.

## 3. Exercice 2 — Qualité, ingestion multi-branche et performance

Le job Spark normalise le schéma (types et colonnes), contrôle les
domaines du dictionnaire TLC, la chronologie, les zones du référentiel,
les montants et la distance. Les seuils de distance (0–500 miles),
durée (jusqu'à 86 400 s), montants finis (±1 000 USD) et tolérance d'un
jour autour du mois source sont des règles de qualité projet, et non des
seuils officiels universels TLC. Les champs absents légalement en Flex
Fare sont conservés ; la colonne CBD absente avant 2025 est normalisée
à NULL, pas à zéro. Un mois 2024 a été testé dans un bucket isolé.

Une ligne non conforme rejoint `nyc_rejected` avec ses motifs ;
les lignes valides alimentent `nyc_processed`. Les ajustements et
cas atypiques ne sont pas tous rejetés : ils portent des drapeaux.
L'éligibilité ML exige les règles structurelles satisfaites, un paiement
0/1/2, un montant total positif et une distance positive.

| Mois source | Brut | Valide | Rejet | Éligible ML |
|---|---:|---:|---:|---:|
| Janvier | 3 475 226 | 3 473 035 | 2 191 | 3 276 269 |
| Février | 3 577 543 | 3 572 214 | 5 329 | 3 375 036 |
| Janvier + février | 7 052 769 | 7 045 249 | 7 520 | 6 651 305 |
| Mars (branche 1 principale ; deux branches dans le clone corrigé) | 4 145 257 | 4 122 781 | 22 476 | 3 896 693 |

Les motifs dominants sont les dates de dépose incohérentes et les
distances invalides. Plusieurs motifs peuvent concerner une même ligne.
Le total des motifs n'est donc pas nécessairement le total des rejets.
Le taux de rejet de janvier–février est de 0,107 %.

**Dates civiles TLC et changement d'heure.** Les timestamps TLC sont
sans fuseau. Une interaction entre `TimestampNTZ`, `timestampdiff`
et le fuseau de session `America/New_York` peut produire des durées
incohérentes lors du passage à l'heure d'été. Le commit `1be9674` impose UTC comme
convention de calcul interne, sans modifier les heures civiles
enregistrées, et vérifie la borne inférieure de la durée. Les tests de
régression couvrent mars, novembre et la publication PostgreSQL du cas de
mars. En l'absence d'indication de fuseau dans la source, la différence
civile ne constitue pas nécessairement la durée physique d'un trajet
traversant un changement d'heure.

La branche 2 transforme les dates, heures, dimensions et mesures en
mémoire puis charge les faits. Une empreinte stable SHA-256
(`trip_key`, contenu métier canonique et mois source) est conservée
dans les deux branches. Ce n'est pas une clé unique : les occurrences
de doublons source sont conservées. `trip_id` est une clé technique
qui peut changer lors d'un rechargement ; `trip_key` porte la stabilité
du contenu métier, sans être unique. Les comparaisons exactes des
multisets de clés entre RustFS et PostgreSQL donnent zéro écart dans
les deux sens pour janvier et février, puis pour mars dans le clone corrigé. Les réexécutions séquentielles
remplacent le mois, sans ajout multiplicatif de faits.

Le JAR Spark assemblé est lancé par `spark-submit` ; les dépendances
Spark sont en provided et le master est configurable. Le code est
modulaire et la Spark UI permet le diagnostic. `dw.etl_run` trace
l'identifiant du run, les volumes, étapes, statuts et erreurs.
La publication SQL de chaque mois est transactionnelle ; RustFS et
PostgreSQL ne constituent pas une transaction distribuée.

**Test de performance du transit PostgreSQL**, 3 473 035 lignes,
ordre ABBA et signature de contrôle identique :

| Writer | Essai 1 | Essai 2 | Moyenne |
|---|---:|---:|---:|
| JDBC | 19,106 s | 22,381 s | 20,744 s |
| COPY | 10,334 s | 9,694 s | 10,014 s |

COPY réduit le temps de transit d'environ 52 % (×2,07 de débit). Le
chargement par partition Spark associe la revendication de partition
et COPY dans une transaction, pour éviter de répéter les écritures
lors d'un retry. Il ne faut pas extrapoler ce gain à l'ensemble de
l'ETL, dominé par la publication et les index. Après correction du
changement d'heure : 51 tests unitaires Scala et 8 tests PostgreSQL
sur base isolée pour chacun des writers COPY et JDBC, dont création
de partition, cohérence des durées et restauration après échec.

## 4. Exercice 3 — Data Warehouse en flocon

Le grain est **une occurrence de trajet valide**. Les mesures sont
distance, durée, montants, pourboires et indicateur ML ; les dimensions
décrivent le calendrier, les zones et le contexte métier.

```mermaid
flowchart LR
    F["fact_trip : 1 trajet"] -->|"départ / arrivée"| Z["dim_zone"]
    Z --> B["dim_borough"]
    Z --> S["dim_service_zone"]
    F -->|"départ / arrivée"| D["dim_date"]
    D --> M["dim_month"]
    F -->|"mois source"| M
    F -->|"départ / arrivée"| H["dim_hour"]
    F --> V["dim_vendor"]
    F --> R["dim_rate_code"]
    F --> P["dim_payment_type"]
```

**Justification.** Un modèle en étoile dénormalisé facilite les requêtes
mais répète les attributs des districts, services et mois. Le flocon
représente les hiérarchies partagées (zone → borough/service, date →
mois), limite les redondances et centralise les référentiels. En échange,
il implique davantage de jointures, compensées pour les usages BI
par les agrégats dédiés. Une constellation ne se justifie pas ici :
un seul processus métier, la course ; les agrégats dérivés ne sont pas
des faits métier indépendants.

`creation.sql` crée les neuf dimensions, les faits et les contraintes
PK/FK/CHECK. `insertion.sql` charge les dimensions de référence via COPY
côté client, validé deux fois sur un compte non-superutilisateur.
Les faits sont partitionnés par mois source (RANGE), avec clé primaire
(source_month, trip_id), séquence partagée et index non unique sur
trip_key. Le rechargement cible la partition, pas les autres mois.
Les partitions nouvelles sont créées au besoin.

La migration de 7 045 249 faits a été effectuée en 2 min 29 s, avec
sauvegarde préalable (487 Mo, catalogue lisible), contrôles des
signatures et conservation des identifiants. Le test de migration sur
fixture a vérifié la parité exacte, la séquence et le refus lorsque
des dépendances inattendues existent. L'ancienne table reste disponible
comme sauvegarde historique ; une restauration complète du dump
n'a pas été testée.

## 5. Exercice 4 — Restitution métier et temps de réponse

Le dashboard Streamlit est connecté à PostgreSQL. Filtres : mois,
district de départ et d'arrivée, paiement et intervalle horaire.
Les agrégats `agg_trip_daily` et `agg_trip_breakdown` sont rafraîchis
transactionnellement avec les faits. La granularité quotidienne par
district évite la quasi-explosion d'une combinaison zone × zone × tarif
(1 692 615 groupes fins pour janvier, contre 43 317 au grain retenu).
Des agrégats spécialisés gardent les ventilations par zone, tarif et
aéroport. Les sommes et compteurs permettent de calculer les moyennes
pondérées correctement ; les montants sont conservés en centimes.

| Scénario | Calcul sur faits (s) | Agrégats, médiane (s) |
|---|---:|---:|
| Global | 39,196 | 0,713 |
| Janvier | 42,582 | 0,799 |
| Filtres combinés | 35,459 | 0,078 |
| Flex Fare | 6,141 | 0,045 |
| Vide | 16,701 | 0,276 |

Mesure finale après rechargement : 3 répétitions non mises en cache par
scénario, 15/15 inférieures à 2 s ; maximum 0,862 s. Toutes les sections
comparées sont conformes à la référence (tolérance numérique sur mesures
flottantes). Il s'agit du temps SQL + récupération, pas du temps complet
de rendu navigateur ni d'un benchmark de concurrence. Les deux tables
occupaient environ 45 Mo après leur création. Le code Python est documenté
en NumPyDoc et conforme à Flake8.

Les quatre captures suivantes sont des captures réelles de la démonstration
janvier–février, antérieures à l'optimisation interne. La parité du contenu
analytique a été contrôlée après l'optimisation ; le dashboard global
a été affiché avec les mêmes KPI lors de la reconstruction sur clone neuf.

### Activité et demande

![Dashboard — activité](../reports/figures/dashboard_activite.png)

7 045 249 trajets, 177,37 M USD enregistrés, distance moyenne 3,07 miles,
durée moyenne 15,2 min. Évolution quotidienne, pics horaires et comparaison
mensuelle normalisée par jour calendaire. Le prix moyen payé est calculé
sur les paiements positifs éligibles à cet indicateur.

### Flux et territoires

![Dashboard — territoires](../reports/figures/dashboard_territoires.png)

Manhattan domine les départs et arrivées. La matrice origine–destination
identifie les flux principaux ; le Top 5 des zones précise les points
de forte demande.

### Tarifs et paiements

![Dashboard — tarifs et paiements](../reports/figures/dashboard_tarifs.png)

Comparaison du volume par code tarifaire et type de paiement, montant
moyen payé par tarif et part moyenne du pourboire enregistré. La carte
bancaire est le mode principal ; les pourboires en espèces ne figurent
pas dans ces mesures.

### Aéroports

![Dashboard — aéroports](../reports/figures/dashboard_aeroports.png)

133 038 trajets à destination des trois aéroports considérés (LaGuardia,
JFK et Newark). LaGuardia arrive en tête. Durée moyenne globale de
31,6 min ; ventilation des volumes, durées et montants par aéroport.

## 6. Exercice 5 — Modèle de reconstitution du montant

Cible : `total_amount`, montant enregistré en USD qui inclut les
pourboires enregistrés par carte, pas ceux versés en espèces. Les
composantes monétaires du prix, le paiement et les drapeaux de qualité
ne sont pas utilisés en entrée.

Le benchmark initial compare Ridge (référence linéaire régularisée),
LightGBM (boosting à histogrammes performant sur données tabulaires)
et CatBoost (boosting avec gestion des catégories). L'objectif est de
mesurer le gain du non-linéaire et le compromis précision/coût plutôt
que choisir un modèle par intuition. Même échantillon de 400 000 lignes
du 1er au 24 janvier, graine 42, même validation exhaustive de 786 072
lignes du 25 au 31 janvier.

| Modèle | RMSE (USD) | MAE (USD) | Entraînement (s) |
|---|---:|---:|---:|
| Ridge | 6,6375 | 3,8449 | 1,647 |
| LightGBM | 5,1163 | 2,5852 | 3,376 |
| CatBoost | 5,1180 | 2,6009 | 79,616 |

LightGBM est retenu pour la meilleure RMSE observée et le coût nettement
inférieur à CatBoost, dont la précision est très proche. Ce n'est pas
une preuve de supériorité universelle. L'étude des variables inclut
distributions, corrélations (Pearson/Spearman), tests Kruskal-Wallis,
tailles d'effet, information mutuelle, absences, permutation, ablations
et enrichissements. Les variables de zones et tarif sont catégorielles.
Le prix ne doit pas servir de prédicteur.

La règle de sélection retient le moins de variables à 0,01 USD au plus
de la RMSE minimale : sans passagers, la RMSE 5,00860 dépasse seulement
de 0,00575 la variante de référence 5,00285. Le nombre de passagers,
manquant pour environ 14,8 % des lignes éligibles de janvier, est retiré.
La vitesse logarithmique apporte un signal dérivé distance/durée.
Les huit variables retenues sont : distance, durée, zone de départ,
zone d'arrivée, heure, jour de semaine, code tarifaire et log-vitesse.
Le choix et les 104 arbres sont lus depuis les rapports JSON contrôlés.

### Validation temporelle

| Période | Rôle | Effectif | RMSE USD | MAE USD |
|---|---|---:|---:|---:|
| Janvier | Entraînement complet | 3 276 247 | — | — |
| Février | Validation temporelle | 3 375 005 | 5,4043 | 2,8522 |
| Mars | Test final du modèle figé | 3 896 662 | 5,8067 | 3,1455 |

22 lignes éligibles de janvier, 31 de février et 31 de mars ont leur
date de départ hors des bornes du mois réel ; elles sont exclues de ce
protocole ML. Février avait déjà été consulté lors de la première version.
Avant acquisition de mars, l'artefact a été sauvegardé et identifié par
SHA-256 ; le test a reproduit la validation de février et évalué mars
sans réentraînement ni sélection. La réévaluation après correction
des dates civiles a reproduit strictement les effectifs et les métriques
de février et mars avec le même artefact. La RMSE finale est inférieure
à 10 USD.
RMSE pénalise davantage les grandes erreurs ; MAE exprime l'erreur
absolue moyenne et biais = moyenne(prédiction − observation).

| Prix réel (mars) | Effectif | RMSE USD | MAE USD | Biais USD |
|---|---:|---:|---:|---:|
| 0–50 USD | 3 522 298 | 4,8413 | 2,7382 | −0,2673 |
| 50–100 USD | 324 360 | 8,4624 | 6,0676 | −1,3495 |
| Plus de 100 USD | 50 004 | 22,6267 | 12,8871 | −8,5615 |
| Ensemble | 3 896 662 | 5,8067 | 3,1455 | −0,4638 |

Limite majeure : les courses coûteuses sont sous-estimées. La distance,
la durée réelles et le code tarifaire final ne sont connus qu'après le
trajet : le modèle ne constitue pas un devis avant départ. Une chaîne
de prévision prospective demanderait un routage et des entrées estimées,
ainsi qu'un test indépendant de cette chaîne.

Entraînement complet de référence : 10,893 s, 104 arbres, artefact
296 224 octets. L'inférence de démonstration donne 25,83 USD. Le
registre `s3://nyc-taxi/models/taxi_price/v2/` conserve le modèle,
les preuves de benchmark/sélection, validation/test et un manifeste
SHA-256. Publication avec écriture conditionnelle, relecture intégrale
et restauration testées sur v1 ; nouvelle publication identique acceptée.
V1 est préservée et vérifiée ; v2 est publiée et vérifiée, avec la même
empreinte du modèle et les rapports réévalués. Les métriques numériques
sont identiques, seuls les temps et la provenance des rapports changent.
Pas de garantie WORM vis-à-vis d'un administrateur RustFS.

## 7. Exercice 6 — Orchestration et qualité logicielle

Airflow 3.4.1 orchestre quatre tâches : référentiel, transfert direct,
Spark run, contrôle de publication. Calendrier le 15 de chaque mois à
06 h UTC, mois traité trois mois avant la fin d'intervalle (marge de
publication), pas de rattrapage automatique, concurrence limitée et
retries. Le DAG est initialement en pause. Le rafraîchissement OLAP
est inclus dans la transaction Spark/SQL ; la dernière tâche vérifie
l'UUID de l'audit et la concordance des faits/agrégats plutôt que de
recalculer deux fois.

Le test réel du DAG sur janvier a réussi les quatre tâches en 337,36 s
(ETL 301,418 s), avec les mêmes 3 473 035 faits et 88 087 902,67 USD.
Airflow supervise l'état des tâches ; `dw.etl_run` fournit les métriques
d'ingestion. 11 tests d'orchestration ont réussi sur le poste.

Tests ML : 54 réussis, Flake8 sans erreur. La documentation technique
respecte le format NumPyDoc ; elle a été contrôlée avec Pyment sur la
première version, puis complétée. Le workflow GitHub Actions déclenche tests Scala, assembly,
pytest, flake8 et tests isolés à chaque push ou pull request. Les quatre
jobs ont réussi sur `main` après fusion (commit `09500ec`,
[exécution GitHub Actions](https://github.com/rachidsmaoui10/projet-big-data/actions/runs/50648548256)).

## 8. Reproductibilité et limites

Le 20 décembre 2026, le pipeline principal a été rejoué depuis un clone
local neuf du commit `e973a4e`, avec un environnement Python neuf et des
volumes Docker distincts. Les 15 tests Scala Ex1, 49 tests Scala Ex2 et
54 tests Python ML ont réussi. Janvier et février reproduisent exactement
les effectifs, montants et multisets de clés ; 15/15 mesures BI sont
inférieures à 2 s (médiane globale 0,644 s). La sélection et l’entraînement
rejoués donnent le même SHA-256 du modèle ; les métriques de février et
mars sont identiques aux résultats de référence. Le registre v1 a été
publié, vérifié et restauré ; le cas d’inférence retourne 25,83 USD.
Les deux interfaces ont été lancées et leurs résultats affichés.
Le détail des preuves est dans [reproductibilite.md](reproductibilite.md).
Cette reproduction ne constitue pas un nouveau test ML inédit ni un test
sur un matériel différent.

Après correction du traitement des dates civiles (`1be9674`), le
pipeline a été revalidé dans le clone isolé avec le JAR recompilé. L'ETL complet de mars a réussi en
13 min 02,350 s (COPY du transit : 51,969 s ; publication SQL :
578,635 s, dont agrégats : 69,145 s). Les effectifs et montants SQL de
janvier et février sont restés identiques.

| Mois | Faits SQL = Parquet valide | Montant net USD | Durées incohérentes |
|---|---:|---:|---:|
| Janvier | 3 473 035 | 88 087 902,67 | 0 |
| Février | 3 572 214 | 89 279 274,87 | 0 |
| Mars | 4 122 781 | 108 241 884,93 | 0 |
| Total (clone) | 11 168 030 | 285 609 062,47 | 0 |

Les trois multisets de clés sont réconciliés sans écart. Le projet
principal conserve janvier-février dans PostgreSQL ; mars y a été
retraité dans RustFS en 2 min 43,377 s. L'évaluation du modèle figé
reproduit les résultats (RMSE mars 5,806682253405992 USD).


- Démonstration sur poste unique, pas de validation multi-nœuds ni SLA.
- Publication mensuelle séquentielle : pas de transaction distribuée
  RustFS/PostgreSQL ; un arrêt brutal peut laisser un audit RUNNING.
  Le remplacement SQL et les agrégats sont atomiques dans PostgreSQL.
- La performance BI a été mesurée sur 5 scénarios, sans charge concurrente.
  Elle dépend de la distribution des données et de la compression en
  agrégats ; le benchmark de référence porte sur janvier et février.
- Modèle post-trajet, historique court, sous-estimation des montants élevés.
  Tester tout nouveau modèle sur une nouvelle période intacte.
- Accès locaux, pas de déploiement Internet ni DataHub. En production :
  contrôle d'accès, observabilité centralisée, alertes, sauvegardes avec
  restauration testée, catalogue et validation sur cluster.
- Le pipeline principal est reconstruit sur le même poste ; Airflow et
  les tests d’intégration supplémentaires ont été exécutés sur le projet
  original. La CI distante a également été validée sur `main`.

**Sources et preuves :** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
[dictionnaire TLC Yellow Taxi](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf),
scripts et rapports JSON dans le dépôt (`reports/`), logs des tests
réels et migrations décrits dans [controle-conformite.md](controle-conformite.md).
