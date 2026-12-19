"""Contrat final des variables sélectionnées sur janvier."""

import numpy as np

from features import (
    FEATURES, RAW_COLUMNS, TARGET, number_series, prepare_features,
)

FINAL_RAW_COLUMNS = tuple(c for c in RAW_COLUMNS if c != "passenger_count")
FINAL_FEATURES = [c for c in FEATURES if c != "passengers"] + [
    "log_speed_mph"
]
SELECTION_VARIANT = "vitesse_sans_passagers"


def prepare_final_features(raw):
    """Construire les huit variables du modèle sélectionné.

    Parameters
    ----------
    raw : pandas.DataFrame
        Caractéristiques du trajet : date locale, zones, distance, durée
        et tarif applicable ou absence réellement non renseignée.

    Returns
    -------
    pandas.DataFrame
        Caractéristiques validées, sans le nombre de passagers.
    """
    missing = set(FINAL_RAW_COLUMNS) - set(raw.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes : {sorted(missing)}")
    # Réutiliser la validation commune sans exploiter les passagers.
    x = prepare_features(raw.assign(passenger_count=None))
    speed = x["distance_miles"] * 60 / x["duration_minutes"]
    x["log_speed_mph"] = np.log1p(speed).astype("float32")
    return x[FINAL_FEATURES]


def prepare_final_training(raw):
    """Valider les caractéristiques finales et la cible d'entraînement.

    Parameters
    ----------
    raw : pandas.DataFrame
        Trajets éligibles et montant total facturé.

    Returns
    -------
    tuple
        Caractéristiques finales et prix positifs en dollars.
    """
    if TARGET not in raw:
        raise ValueError(f"Cible manquante : {TARGET}")
    x = prepare_final_features(raw)
    y = number_series(raw[TARGET], 0.000001, 1000)
    return x, y.to_numpy(dtype="float64")
