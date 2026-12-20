# Exercice 5 — Estimation du prix d'un trajet

Estimation de `total_amount` (USD) sur les trajets éligibles de RustFS.
Le montant TLC ne comprend pas les pourboires en espèces.

## Méthode de sélection

- Benchmark Ridge/LightGBM/CatBoost : mêmes 400 000 lignes échantillonnées
  uniformément (graine 42) du 1 au 24 janvier, et validation exhaustive du
  25 au 31 janvier. LightGBM retenu pour sa RMSE et sa rapidité.
- Étude des variables : distributions, Pearson, Spearman, Kruskal-Wallis,
  tailles d'effet, information mutuelle, analyse des absences, permutation,
  ablations et enrichissements sur janvier.
- Sélection finale : le rapport de benchmark déclare le gagnant, puis les
  variantes sont comparées avec cette famille et ses itérations. On retient
  le plus petit nombre de variables parmi les variantes dont la RMSE est à
  au plus 0,01 USD de la meilleure ; égalités départagées par RMSE puis nom.
  Le rapport conserve la règle, le choix et la SHA-256 du benchmark.
  Sur les résultats historiques de janvier, cette règle retrouve la vitesse
  logarithmique sans nombre de passagers. Les autres enrichissements ont été
  écartés pour leur faible gain marginal.
- Entraînement final : tous les trajets éligibles de janvier dans les bornes
  du mois réel ; 104 arbres choisis lors du benchmark, hyperparamètres fixes.
- Février : validation temporelle exhaustive, déjà consultée lors des
  anciennes expérimentations ; elle n'est plus un test indépendant.
- Mars : test temporel final, borné au mois réel et exhaustif sur les trajets
  éligibles. Le modèle est figé avant son premier examen. Le script de test
  vérifie l'empreinte, reproduit les résultats de février, puis évalue mars
  sans entraînement ni sélection. Les réexécutions reproduisent ce test ;
  elles ne constituent pas de nouveaux tests indépendants.

## Périmètre d'inférence et limites

- Distance et durée mesurées (ou estimées par un système externe pour un usage
  en amont). La performance historique ne mesure pas l'erreur d'un routage.
- Zones TLC, jour et heure locale du départ, tarif applicable s'il est connu
  et vitesse calculée à partir de la distance et de la durée.
- Le code tarifaire TLC est le code final du trajet. L'estimation est
  conditionnelle à cette caractéristique ; une absence réelle de tarif
  (notamment Flex Fare) est représentée explicitement. Les composantes
  monétaires du prix, le paiement et les drapeaux de qualité sont exclus.
- Cible positive, prédiction bornée au minimum à zéro. Les cas extrêmes
  éligibles restent dans l'évaluation.

## Exécution depuis la racine

```bash
set -a
source .env
set +a
python -m pytest -q machine-learning_exercice5/tests
python -m flake8 machine-learning_exercice5
python -u machine-learning_exercice5/benchmark.py
python -u machine-learning_exercice5/feature_study.py
python -u machine-learning_exercice5/feature_selection.py
python machine-learning_exercice5/train.py --check-selection
python -u machine-learning_exercice5/train.py
# Mars doit être disponible dans RustFS après collecte et Spark clean.
python -u machine-learning_exercice5/evaluate_final.py
python machine-learning_exercice5/inference.py \
  --pickup-datetime '2025-02-15 18:30:00' --distance 3.2 \
  --duration 900 --pickup-zone 161 --dropoff-zone 237 --rate-code 1
```

Le modèle local `models/taxi_price.joblib` est reproductible et non versionné.
Ne charger que les artefacts joblib créés localement et de confiance.
Les fichiers JSON de `reports/` conservent les comparaisons et performances.

`ml_validation_metrics.json` contient les résultats de février ;
`ml_final_metrics.json` contient ceux de mars, leur ventilation par prix,
les bornes temporelles et la SHA-256 de l'artefact testé. L'option
`--expected-sha256` permet d'imposer une empreinte préalablement conservée.

Le contrôle `--check-selection` lit les deux rapports sans accéder au
Datalake ni ajuster de modèle. L'entraînement refuse un choix incomplet,
incohérent ou lié à un autre benchmark. Un artefact déjà présent n'est
remplacé qu'avec `--replace-existing`. Pour tout changement de contrat,
effectuer une nouvelle validation et prévoir un autre jeu de test intact ;
le test historique de mars ne doit pas servir à régler un nouveau modèle.

## Registre de modèles dans RustFS

Le modèle local reste ignoré par Git. Après validation, publier une version
explicite dans `s3://<bucket>/models/taxi_price/v1/` :

```bash
sha=$(sha256sum machine-learning_exercice5/models/taxi_price.joblib | cut -d' ' -f1)
python machine-learning_exercice5/model_registry.py publish \
  --version v1 --expected-sha256 "$sha"
python machine-learning_exercice5/model_registry.py verify \
  --version v1 --expected-sha256 "$sha"
```

Le registre contient l'artefact, les rapports de validation et de test,
le benchmark, la sélection et un manifeste SHA-256. Les fichiers sont
créés sans écrasement (PUT conditionnel, testé sur une clé temporaire).
Le manifeste publié en dernier signale une version complète. La vérification
relit chaque objet et contrôle ses octets et les rapports. Une publication
partielle identique est reprenable ; une version différente est refusée.
Ce protocole n'est pas une transaction distribuée ni un verrou WORM :
un administrateur RustFS conserve ses droits de modification.

Restauration dans un nouveau dossier (utiliser une empreinte conservée
indépendamment du stockage) :

```bash
python machine-learning_exercice5/model_registry.py download \
  --version v1 --expected-sha256 "$sha" --output /tmp/taxi_price_v1
```

Ne désérialiser que des modèles d'origine fiable : SHA-256 contrôle
l'intégrité, pas l'identité de l'auteur. Les commandes de registre
ne chargent jamais l'estimateur et ne réentraînent aucun modèle.
