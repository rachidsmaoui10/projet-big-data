# Exercice 5 — Reconstitution du montant enregistré d'un trajet

Régression de `total_amount` (USD) sur les trajets éligibles de RustFS.
Cette cible représente le montant facturé enregistré par la TLC, incluant
les pourboires par carte enregistrés, mais pas les pourboires en espèces.
Le modèle reconstitue ce montant à partir des caractéristiques finales de
la course ; il ne fournit pas un devis avant départ.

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
  elles ne constituent pas de nouveaux tests indépendants. Après correction
  du calcul des dates civiles Spark, mars a été retraité et évalué à
  nouveau : même artefact SHA-256, mêmes effectifs et mêmes métriques.

## Périmètre d'inférence et limites

- La distance réelle, la durée réelle et le code tarifaire final sont des
  informations connues à la fin de la course. La vitesse dérivée dépend
  également de ces mesures. Notre protocole évalue donc la reconstitution
  du montant enregistré **après le trajet**, et non un service de devis.
- Une utilisation prospective nécessiterait un système externe de routage
  et d'estimation de durée et de tarif, puis une évaluation indépendante
  de la chaîne complète avec les entrées réellement disponibles au départ.
  La RMSE historique ne mesure pas l'erreur de cette chaîne.
- Le code tarifaire absent (notamment Flex Fare) est représenté de façon
  explicite. Les composantes monétaires du prix, le paiement et les
  drapeaux de qualité ne font pas partie des variables prédictives.
- Cible positive, prédiction bornée au minimum à zéro. L'évaluation porte
  sur les trajets éligibles dont la date de départ appartient au mois source ;
  elle ne généralise pas automatiquement aux lignes rejetées ou exclues.
- Sur les 3 896 662 trajets de mars 2025, la RMSE est de 5,8067 USD,
  la MAE de 3,1455 USD et le biais moyen de −0,4638 USD (prédiction moins
  montant observé). Les trajets au-dessus de 100 USD (50 004 lignes) ont
  une RMSE de 22,6267 USD et un biais de −8,5615 USD : le modèle tend à
  sous-estimer les courses coûteuses. Aucune correction n'a été choisie
  à partir de ces résultats de test.

Source : [Dictionnaire officiel NYC TLC — Yellow Taxi Trip Records](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf).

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

Le modèle local `models/taxi_price.joblib` est ignoré par Git et publié
avec ses preuves dans le registre RustFS. Ne charger que des artefacts
joblib d'origine fiable.
Les fichiers JSON de `reports/` conservent les comparaisons et performances.
Le rapport baseline de l'ancienne implémentation a été retiré du rendu
courant : il n'était plus généré par la chaîne et concernait une ancienne
évaluation de février. Le benchmark et l'étude de variables de janvier
restent disponibles, ainsi que l'historique Git.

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
explicite dans `s3://<bucket>/models/taxi_price/v2/` (exemple pour un
registre neuf, préfixe libre) :

```bash
sha=$(sha256sum machine-learning_exercice5/models/taxi_price.joblib | cut -d' ' -f1)
python machine-learning_exercice5/model_registry.py publish \
  --version v2 --expected-sha256 "$sha"
python machine-learning_exercice5/model_registry.py verify \
  --version v2 --expected-sha256 "$sha"
```

V1 historique a été vérifiée et conservée ; v2 a été publiée et
vérifiée après la correction du pipeline, avec le même modèle et les
nouveaux rapports d'évaluation. Les métriques sont identiques. Une
nouvelle réévaluation peut changer les empreintes des rapports : utiliser
un préfixe libre (v3, etc.) ou vérifier/restaurer v2 si elle existe.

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
  --version v2 --expected-sha256 "$sha" --output /tmp/taxi_price_v2
```

Ne désérialiser que des modèles d'origine fiable : SHA-256 contrôle
l'intégrité, pas l'identité de l'auteur. Les commandes de registre
ne chargent jamais l'estimateur et ne réentraînent aucun modèle.
