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
- Sélection finale : vitesse moyenne logarithmique et suppression du nombre
  de passagers, dont l'effet sur la RMSE de validation est inférieur à un cent.
  Les autres enrichissements ont été écartés pour leur faible gain marginal.
- Entraînement final : tous les trajets éligibles de janvier dans les bornes
  du mois réel ; 104 arbres choisis lors du benchmark, hyperparamètres fixes.
- Évaluation exhaustive de février par blocs. Le premier modèle avait déjà été
  évalué sur février ; la sélection de variables repose exclusivement sur
  janvier. La nouvelle évaluation réutilise donc ce jeu de test.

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
python -u machine-learning_exercice5/train.py
python machine-learning_exercice5/inference.py \
  --pickup-datetime '2025-02-15 18:30:00' --distance 3.2 \
  --duration 900 --pickup-zone 161 --dropoff-zone 237 --rate-code 1
```

Le modèle local `models/taxi_price.joblib` est reproductible et non versionné.
Ne charger que les artefacts joblib créés localement et de confiance.
Les fichiers JSON de `reports/` conservent les comparaisons et performances.
