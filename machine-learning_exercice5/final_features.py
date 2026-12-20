"""Contrat final des variables sélectionnées sur janvier."""

import numpy as np

from features import (
    FEATURES, RAW_COLUMNS, TARGET, number_series, prepare_features,
)

FINAL_RAW_COLUMNS = tuple(c for c in RAW_COLUMNS if c != "passenger_count")
FINAL_FEATURES = [c for c in FEATURES if c != "passengers"] + [
    "log_speed_mph"
]
ALLOWED_FEATURES = FEATURES + ["log_speed_mph"]


def validate_columns(columns):
    """Vérifier les variables prises en charge par le contrat.

    Parameters
    ----------
    columns : list of str
        Variables sélectionnées dans leur ordre d'entraînement.

    Returns
    -------
    list of str
        Contrat validé, sans doublons.
    """
    if (not isinstance(columns, list) or not columns
            or len(columns) != len(set(columns))
            or columns != [c for c in ALLOWED_FEATURES if c in columns]
            or not {"distance_miles", "duration_minutes", "pickup_zone",
                    "dropoff_zone"}.issubset(columns)):
        raise ValueError("Contrat de variables non pris en charge.")
    return columns


def raw_columns_for(columns):
    """Déterminer les colonnes brutes nécessaires à la préparation.

    Parameters
    ----------
    columns : list of str
        Variables sélectionnées.

    Returns
    -------
    tuple
        Colonnes brutes requises.
    """
    validate_columns(columns)
    return tuple(c for c in RAW_COLUMNS
                 if c != "passenger_count" or "passengers" in columns)


def prepare_final_features(raw, columns=FINAL_FEATURES):
    """Construire les variables du modèle sélectionné.

    Parameters
    ----------
    raw : pandas.DataFrame
        Caractéristiques du trajet : date locale, zones, distance, durée
        et tarif applicable ou absence réellement non renseignée.
    columns : list of str
        Contrat choisi par la sélection.

    Returns
    -------
    pandas.DataFrame
        Caractéristiques validées, dans leur ordre contractuel.
    """
    missing = set(raw_columns_for(columns)) - set(raw.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes : {sorted(missing)}")
    if "passengers" not in columns:
        raw = raw.assign(passenger_count=None)
    x = prepare_features(raw)
    speed = x["distance_miles"] * 60 / x["duration_minutes"]
    x["log_speed_mph"] = np.log1p(speed).astype("float32")
    return x[columns]


def prepare_final_training(raw, columns=FINAL_FEATURES):
    """Valider les caractéristiques finales et la cible d'entraînement.

    Parameters
    ----------
    raw : pandas.DataFrame
        Trajets éligibles et montant total facturé.
    columns : list of str
        Contrat choisi par la sélection.

    Returns
    -------
    tuple
        Caractéristiques finales et prix positifs en dollars.
    """
    if TARGET not in raw:
        raise ValueError(f"Cible manquante : {TARGET}")
    x = prepare_final_features(raw, columns)
    y = number_series(raw[TARGET], 0.000001, 1000)
    return x, y.to_numpy(dtype="float64")
