"""Contrat des entrées et construction commune des variables du modèle."""

import numpy as np
import pandas as pd

TARGET = "total_amount"
RAW_COLUMNS = (
    "tpep_pickup_datetime", "trip_distance", "duration_seconds",
    "PULocationID", "DOLocationID", "passenger_count", "RatecodeID",
)
NUMERIC = ["distance_miles", "duration_minutes", "passengers"]
CATEGORICAL = ["pickup_zone", "dropoff_zone", "hour", "weekday", "rate_code"]
FEATURES = NUMERIC + CATEGORICAL
ZONES = list(range(1, 266))
RATES = [0, 1, 2, 3, 4, 5, 6, 99]


def number_series(series, lower, upper, optional=False, integer=False):
    """Contrôler le domaine d'une variable numérique.

    Parameters
    ----------
    series : pandas.Series
        Valeurs brutes.
    lower : float
        Borne inférieure incluse.
    upper : float
        Borne supérieure incluse.
    optional : bool, default=False
        Autoriser les valeurs réellement manquantes.
    integer : bool, default=False
        Exiger des nombres entiers.

    Returns
    -------
    pandas.Series
        Valeurs validées.

    Raises
    ------
    ValueError
        Valeur absente, non numérique ou hors domaine.
    """
    values = pd.to_numeric(series, errors="coerce")
    missing = series.isna()
    invalid = values.isna() & ~missing
    invalid |= (~missing) & (~np.isfinite(values))
    invalid |= (~missing) & ((values < lower) | (values > upper))
    if not optional:
        invalid |= missing
    if integer:
        invalid |= (~missing) & (values % 1 != 0)
    if invalid.any():
        raise ValueError(f"{series.name}: {int(invalid.sum())} invalides")
    return values


def prepare_features(raw):
    """Construire les mêmes variables pour l'entraînement et l'inférence.

    Parameters
    ----------
    raw : pandas.DataFrame
        Caractéristiques brutes, avec date de départ locale sans fuseau.

    Returns
    -------
    pandas.DataFrame
        Variables numériques et catégories explicites dans un ordre fixe.

    Raises
    ------
    ValueError
        Entrée vide, colonne absente ou valeur hors contrat.
    """
    if raw.empty:
        raise ValueError("Aucun trajet fourni.")
    missing = set(RAW_COLUMNS) - set(raw.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes : {sorted(missing)}")
    date = pd.to_datetime(raw["tpep_pickup_datetime"], errors="coerce")
    if date.isna().any() or not pd.api.types.is_datetime64_any_dtype(date):
        raise ValueError("Dates de départ invalides.")
    if date.dt.tz is not None:
        raise ValueError("Utiliser une heure locale sans fuseau.")

    distance = number_series(raw["trip_distance"], 0.000001, 500)
    duration = number_series(
        raw["duration_seconds"], 1, 86400, integer=True
    )
    pu = number_series(raw["PULocationID"], 1, 265, integer=True)
    do = number_series(raw["DOLocationID"], 1, 265, integer=True)
    passengers = number_series(
        raw["passenger_count"], 0, 9, optional=True, integer=True
    )
    rate = number_series(
        raw["RatecodeID"], 1, 99, optional=True, integer=True
    )
    if (~rate.isna() & ~rate.isin(RATES)).any():
        raise ValueError("Code tarifaire non reconnu.")

    result = pd.DataFrame(index=raw.index)
    result["distance_miles"] = distance.astype("float32")
    result["duration_minutes"] = (duration / 60).astype("float32")
    result["passengers"] = passengers.astype("float32")
    result["pickup_zone"] = pd.Categorical(pu, categories=ZONES)
    result["dropoff_zone"] = pd.Categorical(do, categories=ZONES)
    result["hour"] = pd.Categorical(date.dt.hour, categories=range(24))
    result["weekday"] = pd.Categorical(
        date.dt.dayofweek, categories=range(7)
    )
    # 0 est un marqueur interne de tarif non renseigné, pas un tarif TLC.
    result["rate_code"] = pd.Categorical(rate.fillna(0), categories=RATES)
    return result[FEATURES]


def prepare_training(raw):
    """Valider les caractéristiques et le prix positif de référence.

    Parameters
    ----------
    raw : pandas.DataFrame
        Trajets éligibles avec la cible total_amount.

    Returns
    -------
    tuple
        Matrice des caractéristiques et vecteur de prix en USD.
    """
    if TARGET not in raw:
        raise ValueError(f"Cible manquante : {TARGET}")
    features = prepare_features(raw)
    target = number_series(raw[TARGET], 0.000001, 1000)
    return features, target.to_numpy(dtype="float64")


def for_catboost(features):
    """Convertir les catégories fixes en chaînes pour CatBoost.

    Parameters
    ----------
    features : pandas.DataFrame
        Variables issues de prepare_features.

    Returns
    -------
    pandas.DataFrame
        Copie dont les catégories sont représentées par des chaînes.
    """
    result = features.copy()
    for name in CATEGORICAL:
        if name in result:
            result[name] = result[name].astype(str)
    return result
