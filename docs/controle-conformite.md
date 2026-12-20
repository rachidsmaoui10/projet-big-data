# Contrôle de conformité et validation technique

Projet NYC Yellow Taxi — Rachid SMAOUI. État de validation au 20 décembre 2026,
après reproduction du pipeline principal sur clone neuf et correction du changement
d'heure ; CI distante validée sur `main`. Le rapport demandé
par le sujet est dans [rapport.md](rapport.md) et
[rapport-projet-big-data.pdf](rapport-projet-big-data.pdf).

## Exigences du sujet

| Exercice | Preuve |
|---|---|
| 1 — Collecte | Download local, upload RustFS, direct ; contrôles taille/signature/SHA-256 ; tests et transferts réels. |
| 2 — Nettoyage, deux branches | Un job Spark, contrat TLC, parquets valides/rejets, transformations en mémoire vers PostgreSQL. |
| 3 — OLAP SQL | Flocon, neuf dimensions, PK/FK/CHECK, creation.sql, insertion.sql, justification dans le rapport. |
| 4 — Visualisation | Streamlit connecté à PostgreSQL et quatre captures dans le rapport. |
| 5 — ML | Lecture RustFS, scripts Python, cible total_amount, RMSE mars 5,8067 USD < 10, NumPyDoc/Pyment, Flake8, tests d'entrées et interface. |
| 6 — Bonus | DAG Airflow mensuel testé réellement, CI validée. |
| Rendu | README de démarrage, rapport Markdown et PDF, dépôt GitHub public, PDF à envoyer par mail. |

## Contrôles techniques et preuves de validation

| ID | Correction et validation locale |
|---|---|
| 1.1 | download-zones : validation 265 IDs, local + RustFS, référence commune. |
| 1.2 | Retry maximum 3, réouverture des flux, tests de coupure simulée ; transferts réels. |
| 1.3 | Journalisation SLF4J ; 15 tests Ex1 réussis. |
| 2.1 | Master configurable ; spark-submit exécuté avec local[3]. |
| 2.2 | Scope provided, assembly, JAR contrôlé et lancement réel Spark 4.2.0. |
| 2.3 | Refactorisation Scala (pattern matching, Try/rollback, accès Option sûrs). |
| 2.4 | Titres de logs corrigés, schéma non imprimé en production. |
| 2.5 | Contrat obligatoire/optionnel ; fichier 2024 réellement vérifié, CBD NULL ; contraintes SQL compatibles. |
| 2.6 | Référentiel zones canonique RustFS. |
| 2.7 | trip_key SHA-256 stable ; parité exacte des multisets sur janvier, février et mars dans le clone corrigé, zéro écart. |
| 2.8 | dw.etl_run, UI Spark, test réel SUCCESS et FAILED ; timestamps de publication. |
| 2.9 | Modules Scala séparés, exploration dans TaxiExploration.scala, intégration sur PostgreSQL isolé ; rollback vérifié. |
| 2.10 | COPY par partition, reprise protégée ; benchmark 20,744 s JDBC contre 10,014 s COPY, même signature. |
| 3.1 | Client COPY ; initialisation répétée dans une base isolée avec rôle non-superutilisateur ; 4 tests Python. |
| 3.2 | Partition RANGE par mois ; migration réelle 7 045 249 faits, signatures identiques, séquence et tests de rollback. |
| 4.1 | Deux tables d'agrégats transactionnelles ; benchmark 5 scénarios × 3, parité, 15/15 < 2 s SQL + récupération. |
| 4.2 | NumPyDoc et Flake8 sans erreur, AST du code préservé lors de la mise en style ; vérification réelle. |
| 5.1 | Mars acquis après gel de l'artefact ; février reproduit ; test final mars 3 896 662 trajets. |
| 5.2 | Choix automatique via JSON, politique de tolérance 0,01 USD, contrôles SHA-256 des rapports. |
| 5.3 | Registre RustFS v1 : publication, vérification, restauration et inférence réelles ; republication identique. v2 publiée et vérifiée : même modèle, nouvelle preuve d'évaluation. |
| 5.4 | Baseline historique non régénéré retiré du rendu courant. |
| 5.5 | Périmètre post-trajet explicite ; cible et exclusion des pourboires cash documentées. |
| 6.1 | DAG mensuel Airflow, 11 tests et 4 tâches réelles réussies ; CI validée sur `main` (4/4 jobs). |
| R.1 | Mini-rapport (Markdown + PDF), architecture et flocon justifiés, quatre captures réelles intégrées. |
| R.2 | Guide racine ; reproduction du pipeline principal sur clone neuf et volumes isolés : réussie (voir reproductibilite.md). |

## Chiffres contrôlés

- Janvier : brut 3 475 226, valide 3 473 035, rejet 2 191, ML 3 276 269.
- Février : brut 3 577 543, valide 3 572 214, rejet 5 329, ML 3 375 036.
- Mars (branche 1 du projet principal ; deux branches dans le clone corrigé) : brut 4 145 257, valide 4 122 781, rejet 22 476,
  ML 3 896 693 ; test borné au mois réel 3 896 662.
- Montant net total SQL janvier–février : 177 367 177,54 USD.
- Après correction : 51 tests unitaires Scala Ex2 et 8 tests d'intégration
  dans chacun des modes COPY et JDBC, tous réussis (67 exécutés).
- Benchmark BI final global : 39,196 s sur faits, 0,713 s médiane sur
  agrégats ; 0,862 s maximum toutes répétitions.
- Modèle LightGBM, 8 variables, 104 arbres ; janvier 3 276 247 lignes.
  Février validation RMSE 5,4043, MAE 2,8522 ; mars test RMSE 5,8067,
  MAE 3,1455 ; biais mars −0,4638 USD.
- Modèle de référence : SHA-256
  `c44651432d0a6b312c8cb5ab50e315c55fb14a194d25e9ec2267bbdadf4d514b`.
  Registre et restauration vérifiés ; 54 tests Python ML, Flake8 et pip check.
- Airflow : quatre tâches réussies, 337,356 s de DagRun, 301,418 s ETL ;
  run `e5dbcea6-7632-40da-baa4-af1c43666199` ;
  contrôle des faits et agrégats : 3 473 035, 8 808 790 267 centimes.

## Reproduction du pipeline principal — 20 décembre 2026

- Clone local neuf du commit `e973a4e`, environnement Python et volumes Docker distincts.
- 15 tests Scala Ex1, 49 tests Scala Ex2, assembly et 54 tests Python ML réussis ; Flake8 sans erreur.
- Parité des clés RustFS/SQL : janvier 3 473 035, février 3 572 214, zéro différence.
- BI : 15/15 répétitions sous 2 s, parité avec la référence ; médiane globale 0,644 s.
- Entraînement refait : même empreinte SHA-256 ; métriques de février et mars reproduites.
- Registre v1 publié, vérifié et restauré ; inférence 25,83 USD. Les deux interfaces affichent les résultats attendus.
- Voir [reproductibilite.md](reproductibilite.md) pour le détail et le périmètre.

## Validation du traitement des dates civiles

Le commit `1be9674` fixe la convention Spark à UTC pour les dates civiles
TLC sans fuseau et contrôle explicitement les durées négatives. Trois
nouveaux tests couvrent les transitions de mars et novembre, le fuseau
imposé et la publication du cas de mars en PostgreSQL. Le trajet synthétique
du 9 mars 2025 de 02:30:00 à 03:29:37 a une différence civile de 3 577 s.
UTC est une convention de calcul, pas une conversion des heures TLC.

- 51/51 tests unitaires Scala, 8/8 COPY, 8/8 JDBC, assembly réussi.
- Dans le clone corrigé : mars complet (4 122 781 faits, 108 241 884,93 USD),
  13 min 02,350 s, ETL SUCCESS. Janvier et février restent inchangés.
- Parité exacte des multisets des trois mois (11 168 030 faits), aucune
  durée incohérente SQL ; total net 285 609 062,47 USD.
- Projet principal : mars retraité dans RustFS, sans ajouter mars au BI.
  Février et mars réévalués sans réentraînement, métriques identiques.
- Registre v1 vérifié et préservé ; v2 publiée et vérifiée avec le même
  artefact SHA-256 et les nouveaux rapports. Détail dans
  [reproductibilite.md](reproductibilite.md#validation-après-correction-du-changement-dheure).

## Choix techniques et limites

- SHA-256 a été retenu pour la réconciliation des données : empreinte
  métier stable de 256 bits, non unique, doublons préservés.
- Tests PostgreSQL réels sur base temporaire Docker plutôt que Testcontainers ;
  exploration Scala isolée plutôt que notebook non nécessaire.
- Agrégats district et ventilations spécialisées plutôt que grain fin unique ;
  parité mesurée, latence SQL distincte du rendu navigateur.
- Exécution Spark locale (pas de cluster distribué testé) ; IntelliJ non testé.
  L'orchestration est en pause initialement ; la tâche finale contrôle les
  agrégats déjà rafraîchis dans la transaction, sans calcul redondant.
- Aucun DataHub ; non exigé par les cinq exercices.
- Le backup PostgreSQL 487 Mo a un catalogue lisible ; restauration complète
  non réalisée. L'ancienne table de faits conservée après migration ne représente
  pas les rechargements futurs.
- La publication RustFS/SQL n'est pas atomique entre les services. Le registre
  utilise des écritures conditionnelles et un manifeste mais n'est pas WORM.
- Février n'est plus un test indépendant ; mars était inédit lors du premier
  test du modèle figé. Les courses >100 USD restent difficiles (biais −8,56 USD).
- Les quatre captures BI du mini-rapport sont celles de la démonstration
  pré-optimisation ; le contrôle de parité et l’affichage du clone ont
  confirmé les données après optimisation. Le montant reconstitué de
  25,83 USD a été observé aussi dans l’interface ML du clone.
- Le calcul civil ne prétend pas retrouver la durée physique réelle lors
  d'une transition horaire en l'absence de fuseau dans la source TLC.
- La performance BI dépend du volume, de la distribution des groupes et
  du matériel ; les mesures de référence ne sont pas un SLA.
- Reproduction sur le même poste, pas sur une autre machine ; DAG Airflow
  et tests d’intégration supplémentaires exécutés sur le projet original.
  Dépôt public et [CI distante validée](https://github.com/rachidsmaoui10/projet-big-data/actions/runs/50648548256) sur le commit
  `09500ec` (4/4 jobs).
- Audit local de l’historique avant publication : 470 objets examinés, trois
  valeurs de configuration recherchées, zéro correspondance. Ce contrôle
  ciblé ne remplace pas un scanner exhaustif de secrets.
