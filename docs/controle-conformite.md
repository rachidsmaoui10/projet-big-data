# Controle de conformite

## Infrastructure
- Ubuntu WSL2 : valide.
- Java 17, Scala 2.13.18, SBT 1.12.7 : valides.
- RustFS 1.0.7 : service operationnel.
- PostgreSQL 16.16 : connexion SQL validee.

## Exercice 1 - Collecte (19/12/2026)

- [x] Telechargement local dans data/raw.
- [x] Transfert du Parquet local vers RustFS.
- [x] Telechargement direct vers RustFS.
- [x] Verification des tailles et empreintes SHA-256.
- [x] Protection contre les ecrasements en execution sequentielle.
- [x] Six tests unitaires reussis.
- [x] Respect de l'arborescence Scala demandee.

### Resultats
- Janvier 2025 : 59158238 octets.
- Fevrier 2025 : 60343086 octets.
- Total RustFS : 119501324 octets.

Le bucket nyc-taxi contient le prefixe nyc_raw/.
Le fichier de fevrier est absent du dossier local data/raw,
confirmant le fonctionnement du transfert direct.

## Exercice 2 - Branche 1 (19/12/2026)

- 20 colonnes validees selon le dictionnaire NYC TLC.
- 12 tests unitaires reussis.
- 7052769 lignes brutes.
- 7045249 lignes valides.
- 7520 lignes en quarantaine.
- 6651305 lignes eligibles au Machine Learning.
- Ecriture et relecture Parquet dans RustFS validees.
- Donnees brutes conservees.

### Decisions de qualite

- Champs manquants Flex Fare conserves.
- Montants signes conserves et signales.
- Seuils projet : 500 miles, 24 heures et 1000 USD.
- Les seuils projet ne sont pas imposes par NYC TLC.
- Tolerance de date : un jour autour du mois source.
- Conservation des doublons faute d'identifiant unique.
- Partitionnement mensuel des donnees nettoyees et rejetees.

## Exercice 3 - Data Warehouse (19/12/2026)

- PostgreSQL : modele en flocon.
- Une table de faits et neuf tables de dimensions.
- Normalisation des dimensions geographiques et temporelles.
- 265 zones, 9861 jours et 324 mois.
- 32 contraintes sur la table de faits.
- Cinq index d'optimisation.
- Sept controles SQL reussis.
- Transaction de test annulee : aucun trajet fictif conserve.
- Scripts creation.sql et insertion.sql conformes a l'arborescence.
- Montants stockes au centime.
- Calendrier 2009-2035.
- Aucun Data Mart physique distinct.

## Exercice 2 - Branche 2

- 14 tests unitaires Scala reussis.
- Job Spark unique avec deux branches.
- Transformations OLAP en memoire.
- Ingestion JDBC transactionnelle.
- 7045249 trajets integres dans PostgreSQL.
- 6651305 trajets eligibles au ML.
- Duree de l'ingestion : 539 secondes.
- Aucune contrainte non validee.
- Aucune table de transit restante.
- Idempotence testee par reexecution de janvier.
- Comptages et montants identiques apres reexecution.
- Identifiants techniques regeneres pour le mois recharge.

## Exercice 4 - Visualisation des données

- [x] Dashboard interactif Streamlit connecté au Data Warehouse PostgreSQL.
- [x] Agrégations multidimensionnelles OLAP en SQL.
- [x] Analyse de l'activité, des territoires, des tarifs et des aéroports.
- [x] Filtres interactifs et export CSV.
- [x] Vérification du total : 7 045 249 trajets.
- [x] Montant net total : 177 367 177,54 USD.
- [x] Filtre janvier : 3 473 035 trajets et 88 087 902,67 USD.
- [x] Quatre captures disponibles dans reports/figures.

## Exercice 5 - Machine Learning

- Lecture des données Parquet nettoyées depuis RustFS.
- Comparaison Ridge, LightGBM et CatBoost sur validation temporelle.
- Étude statistique des variables, ablations et feature engineering.
- Modèle final : LightGBM, 8 variables, 104 arbres.
- Entraînement : 3 276 247 trajets de janvier 2025.
- Test : 3 375 005 trajets de février 2025.
- RMSE : 5,4043 USD, inférieure au seuil de 10 USD.
- MAE : 2,8522 USD.
- Inférence réelle : 25,83 USD ; durée nulle rejetée.
- Documentation NumPyDoc traitée par Pyment : 60 docstrings contrôlées.
- Équivalence du code exécutable vérifiée par comparaison AST.
- Pytest : 29 tests réussis ; Flake8 sans erreur.
- Dépendances figées dans pyproject.toml ; pip check réussi.
- Interface Streamlit facultative réalisée.
- Limite : sous-estimation des trajets coûteux ; février déjà
  évalué avec le modèle initial.

## Audit de préparation au rendu

- Archive du dépôt contrôlée (commit 09d11b85) : cinq exercices, scripts
  SQL séparés, projets SBT et dépendances Python présents.
- Cinq captures des interfaces réelles présentes et cohérentes avec les
  résultats enregistrés, dont la prédiction de 25,83 USD.
- Les données volumineuses, le fichier .env et les modèles joblib ne figurent
  pas dans l'archive ; les valeurs de .env.example sont des exemples.
- README complété avec les étapes de reconstruction du projet, en respectant
  l'ordre collecte, références SQL, ingestion, benchmark et entraînement.
- Script scripts/run_dashboards.sh : syntaxe Bash vérifiée ; vérification
  en conditions réelles à effectuer sur l'environnement Ubuntu.
- Rapport PDF : cinq exercices décrits et cinq captures incluses.
- L'exécution sur une autre machine neuve n'a pas été effectuée dans cet audit
  statique. Les contrôles opérationnels précédents ont été effectués sur WSL2.
- Écart administratif : lien du template non renseigné dans le sujet ;
  dépôt autonome construit à partir de l'annexe. Le syllabus prescrit un
  fork et une pull request vers le squelette enseignant. Une PR interne au
  dépôt autonome n'est pas équivalente à une PR vers le dépôt enseignant.
- IntelliJ IDEA figure parmi les outils demandés par le syllabus. Les
  exécutions validées ont été réalisées via SBT sous Ubuntu WSL2 ; les projets
  sont importables comme projets SBT, mais l'ouverture dans IntelliJ n'a pas
  été vérifiée.

## Revue technique - Exercice 1

- Automatisation du téléchargement du référentiel TLC.
- Validation des 265 identifiants de zones.
- Stockage du référentiel sous nyc_reference/ dans RustFS.
- Trois tentatives maximum sur erreur transitoire.
- Réouverture du flux à chaque nouvelle tentative.
- Journalisation technique avec SLF4J.
- 15 tests unitaires réussis.
- Téléchargement et nouveaux transferts réels vérifiés.
- Empreintes SHA-256 identiques aux données initiales.
- Absence d'écrasement en réexécution séquentielle.
- Limite : coupure réseau testée par simulation unitaire.
