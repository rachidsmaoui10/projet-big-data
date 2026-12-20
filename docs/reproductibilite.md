# Preuve de reproductibilité — 20 décembre 2026

Projet CY Tech, NYC Yellow Taxi — Rachid SMAOUI.

## Périmètre et méthode

- Source : clone local neuf de la branche `develop`, commit `e973a4e`, obtenu avec `git clone --no-local`.
- Même poste Ubuntu 24.04/WSL2 ; environnement Python neuf (Python 3.12), configuration locale distincte, volumes Docker neufs pour RustFS et PostgreSQL. Le projet original a été arrêté durant le test pour éviter les conflits de ports. Spark 4.2.0, Scala 2.13, Java 17 et sbt 1.12.7.
- Guide du README suivi : collecte, initialisation du flocon, Spark, BI, sélection et entraînement ML, évaluation temporelle, registre, interfaces.
- Les résultats de référence restent dans `reports/`. Les durées et les SHA-256 des rapports d'exécution peuvent différer car ces rapports contiennent des temps de calcul. Aucune substitution des résultats de référence par des valeurs fabriquées.

## Validation des données et de la chaîne Scala/SQL

| Mois | Bruts | Valides | Rejets | Éligibles ML |
|---|---:|---:|---:|---:|
| Janvier 2025 | 3 475 226 | 3 473 035 | 2 191 | 3 276 269 |
| Février 2025 | 3 577 543 | 3 572 214 | 5 329 | 3 375 036 |
| Mars 2025 (branche 1 uniquement) | 4 145 257 | 4 122 781 | 22 476 | 3 896 693 |

- 15 tests Scala Ex1 et 49 tests Scala Ex2 réussis ; JAR assembly construit.
- Référentiel TLC : 265 zones. Ingestion complète janvier et février, statut SUCCESS ; respectivement 6 min 05,079 s et 5 min 15,715 s.
- `verify-keys` : janvier `KeyParityResult(3473035,3473035,0,0)` ; février `KeyParityResult(3572214,3572214,0,0)`.
- Total PostgreSQL : 7 045 249 faits, 177 367 177,54 USD (janvier : 88 087 902,67 ; février : 89 279 274,87). La branche 1 de mars ne modifie pas ce périmètre BI.
- Après un redémarrage de Windows à la suite d'un blocage WSL/Docker, les conteneurs et volumes ont été retrouvés. Les effectifs et montants SQL, tailles des deux Parquet bruts et SHA-256 du modèle ont été contrôlés avant la reprise. Cela ne constitue pas un test complet de restauration de sauvegarde ou de toutes les causes de panne.

## Reproduction BI

Benchmark SQL + récupération, trois répétitions par scénario, parité avec les requêtes de référence.

| Scénario | Référence (s) | Médiane agrégats (s) | Trajets | Parité |
|---|---:|---:|---:|---|
| Global | 56,448 | 0,644 | 7 045 249 | OK |
| Janvier | 39,395 | 0,344 | 3 473 035 | OK |
| Filtres combinés | 26,840 | 0,065 | 1 473 448 | OK |
| Flex Fare | 6,046 | 0,040 | 40 129 | OK |
| Vide | 17,095 | 0,244 | 0 | OK |

15/15 mesures inférieures à 2 s, maximum 0,657 s. Le temps de rendu navigateur et la concurrence ne sont pas mesurés. Le contrôle automatique du filtre mensuel est réussi. La capture du dashboard après reproduction affiche le total exact et les courbes d'activité.

## Reproduction Machine Learning

- 54 tests ML réussis, Flake8 sans erreur et `pip check` sans dépendance cassée.
- Benchmark, étude des variables, sélection et entraînement relancés. LightGBM, 8 variables, 104 arbres, janvier uniquement (3 276 247 lignes), temps d'entraînement 10,180 s.
- SHA-256 du modèle régénéré, identique à la référence et conservé pendant le test de mars :
  `c44651432d0a6b312c8cb5ab50e315c55fb14a194d25e9ec2267bbdadf4d514b` (296 224 octets).

| Période | Lignes | RMSE USD | MAE USD | Biais USD |
|---|---:|---:|---:|---:|
| Février (validation) | 3 375 005 | 5,404310900036857 | 2,852176091863711 | -0,11359443449579644 |
| Mars (test final reproduit) | 3 896 662 | 5,806682253405992 | 3,1455362832335605 | -0,4638251043479792 |

Les 31 enregistrements éligibles hors période réelle de mars sont exclus de ce test. Mars n'est pas un nouveau jeu inédit : le protocole et les résultats antérieurs sont reproduits, sans utiliser mars pour régler le modèle. Le RMSE demandé (< 10 USD) est atteint. Les trajets à plus de 100 USD restent sous-estimés (biais -8,5615 USD).

Registre `s3://nyc-taxi/models/taxi_price/v1/` : publication, vérification des empreintes et restauration réelles. Inférence sur le fichier restauré : **25,83 USD**. L'interface Streamlit restitue ce même montant avec les caractéristiques finales du trajet de référence ; elle précise qu'il ne s'agit pas d'un devis. L'affichage de la durée est tronqué à la largeur de la capture, sans incidence sur l'entrée ni la prédiction.

## Validation après correction du changement d'heure

Le 20 décembre 2026, une anomalie de calcul des durées civiles au
passage à l'heure d'été de New York a été identifiée. Le commit de correction
`1be9674` impose UTC comme convention Spark de calcul civil et vérifie
la borne inférieure des durées ; il ne convertit pas les dates TLC en
heures UTC. La durée physique réelle demeure ambiguë en l'absence de
fuseau dans les données source.

### Tests et chargement intégral du mois de mars

Sur le projet original : 51 tests unitaires Scala Ex2 (un test
d'intégration ignoré dans cette suite), 8 tests d'intégration en COPY
et 8 en JDBC, tous réussis. Assembly construit.
Le cas synthétique du 9 mars 2025 02:30:00 → 03:29:37 produit 3 577 s
et se publie en PostgreSQL ; l'heure d'hiver est aussi testée.

Correctif appliqué au clone ci-dessus, JAR recompilé, volumes isolés
conservés. ETL `run 2025-03` réussi, run ID
`651f58da-d88d-4edb-8fce-528a5a14ce4c`.
Sur 4 145 257 lignes brutes, 4 122 781 valides, 22 476 rejets et
3 896 693 éligibles ML. 13 min 02,350 s au total, 51,969 s pour
le COPY en transit et 578,635 s pour la publication SQL (agrégats : 69,145 s).

| Mois | Faits SQL | Montant USD | Éligibles ML | Durées incohérentes |
|---|---:|---:|---:|---:|
| Janvier | 3 473 035 | 88 087 902,67 | 3 276 269 | 0 |
| Février | 3 572 214 | 89 279 274,87 | 3 375 036 | 0 |
| Mars | 4 122 781 | 108 241 884,93 | 3 896 693 | 0 |
| Total clone | 11 168 030 | 285 609 062,47 | 10 547 998 | 0 |

Le contrôle SQL vérifie que la durée est non négative et qu'elle est
égale à la différence civile des timestamps (arrondie à l'entier inférieur).
`verify-keys` sur les trois mois :
`KeyParityResult(3473035,3473035,0,0)`,
`KeyParityResult(3572214,3572214,0,0)`,
`KeyParityResult(4122781,4122781,0,0)`.
Les journaux de mars indiquent SUCCESS pour le clean historique et le run
corrigé. Le BI de référence reste limité à janvier-février dans le projet
principal : aucun benchmark BI sur trois mois n'est revendiqué.

### Évaluation ML après correction

Retour aux volumes du projet principal. `clean 2025-03` confirmé SUCCESS
(run `1e484ceb-bca7-4ae4-b991-43ff22e582c2`, 2 min 43,377 s).
Aucune nouvelle sélection ni entraînement. Le même artefact figé
a été utilisé ; sa SHA-256 reste
`c44651432d0a6b312c8cb5ab50e315c55fb14a194d25e9ec2267bbdadf4d514b`.
Effectifs, RMSE, MAE, biais et métriques par tranche de prix strictement
identiques aux valeurs du tableau historique ci-dessus. La nouvelle
évaluation a pris 19,201 s en mars et 21,298 s en février.
Une sauvegarde des anciens rapports a été conservée hors dépôt.
Ce constat n'implique pas que toutes les durées brutes avant correction
étaient exactes.

Registre v1 historique vérifié et préservé. Nouvelle publication v2
et vérification réelles dans `s3://nyc-taxi/models/taxi_price/v2/`.
V2 n'est pas un modèle réentraîné, mais la version des preuves corrigées.
Les empreintes des rapports changent du fait des temps d'exécution et de
la provenance.

| Fichier de v2 | SHA-256 |
|---|---|
| metrics.json | `70e71291ab67d1e9513aaa272303fbede91e0a2d7f0fc597b2a64d96e4b3506d` |
| validation_metrics.json | `d386d546e809c0f2c5c08cc1f98fe97062b44ae5989c5425768e3350f2cb861a` |

## Limites de cette preuve

Reconstruction réussie du pipeline principal et validation visuelle des deux interfaces sur le même matériel. Airflow (quatre tâches réelles réussies), migrations et tests d'intégration supplémentaires ont été validés sur le projet original, sans être répétés dans ce clone. Le benchmark BI de référence porte sur deux mois et dépend de la distribution des données ; les tests de correction couvrent le calcul civil, pas la reconstitution de durées physiques aux transitions. Une reconstruction sur un autre matériel, une restauration PostgreSQL complète, les tests de charge et l'exécution distribuée multi-nœuds ne sont pas validés par cet essai. La CI GitHub a été vérifiée séparément : [quatre jobs réussis sur `main`](https://github.com/rachidsmaoui10/projet-big-data/actions/runs/50648548256) après la fusion (commit `09500ec`). Le clonage depuis le dépôt public dans un dossier vide a également réussi, sans authentification ni fichier `.env`.
