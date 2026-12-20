"""Tests des entrées du modèle final : entraînement et inférence."""

import numpy as np
import pandas as pd
import pytest

from features import prepare_training
from final_features import (
    FINAL_FEATURES, prepare_final_features, prepare_final_training,
)
from inference import estimate, prepare_request


def valid_trip():
    """Retourner un exemple de trajet éligible et sa cible."""
    return {
        "tpep_pickup_datetime": "2025-01-15 18:30:00",
        "trip_distance": 3.2,
        "duration_seconds": 900,
        "PULocationID": 161,
        "DOLocationID": 237,
        "RatecodeID": 1,
        "total_amount": 26.0,
    }


def test_train_valid():
    """Accepter un trajet valide, sans fuite de la cible."""
    x, y = prepare_final_training(pd.DataFrame([valid_trip()]))
    assert list(x.columns) == FINAL_FEATURES
    assert y.tolist() == [26.0]
    assert x["duration_minutes"].iloc[0] == 15
    assert x["hour"].iloc[0] == 18
    assert np.isclose(x["log_speed_mph"].iloc[0], np.log1p(12.8))


@pytest.mark.parametrize("column,value", [
    ("trip_distance", 0), ("trip_distance", np.inf),
    ("trip_distance", 501), ("duration_seconds", 0),
    ("duration_seconds", 1.5), ("duration_seconds", 86401),
    ("PULocationID", 266), ("DOLocationID", 0),
    ("RatecodeID", 8), ("total_amount", -5),
    ("total_amount", np.nan), ("total_amount", 1001),
    ("tpep_pickup_datetime", "invalid-date"),
])
def test_train_invalid(column, value):
    """Rejeter les valeurs qui enfreignent le contrat final."""
    trip = valid_trip()
    trip[column] = value
    with pytest.raises(ValueError):
        prepare_final_training(pd.DataFrame([trip]))


def test_train_missing_column():
    """Rejeter un schéma d'entrée incomplet."""
    trip = valid_trip()
    del trip["DOLocationID"]
    with pytest.raises(ValueError):
        prepare_final_training(pd.DataFrame([trip]))


def test_train_missing_target():
    """Refuser une cible absente."""
    trip = valid_trip()
    del trip["total_amount"]
    with pytest.raises(ValueError):
        prepare_final_training(pd.DataFrame([trip]))


def test_train_flex_missing():
    """Préserver l'absence légitime de tarif des Flex Fare."""
    trip = valid_trip()
    trip["RatecodeID"] = None
    x, _ = prepare_final_training(pd.DataFrame([trip]))
    assert x["rate_code"].iloc[0] == 0


def test_no_passengers():
    """Vérifier que la variable supprimée ne contribue plus au résultat."""
    raw = pd.DataFrame([valid_trip()])
    x1 = prepare_final_features(raw)
    x2 = prepare_final_features(raw.assign(passenger_count=8))
    pd.testing.assert_frame_equal(x1, x2)
    assert "passengers" not in x1.columns


def test_study_equivalence():
    """Vérifier la correspondance avec le jeu de variables testé."""
    raw = pd.DataFrame([valid_trip()])
    old, _ = prepare_training(raw.assign(passenger_count=1))
    speed = old["distance_miles"] * 60 / old["duration_minutes"]
    old["log_speed_mph"] = np.log1p(speed).astype("float32")
    final, _ = prepare_final_training(raw)
    pd.testing.assert_frame_equal(old[FINAL_FEATURES], final)


def test_inference_same_features():
    """Utiliser exactement la même préparation à l'inférence."""
    x, _ = prepare_final_training(pd.DataFrame([valid_trip()]))
    request = prepare_request(
        "2025-01-15 18:30:00", 3.2, 900, 161, 237, 1
    )
    pd.testing.assert_frame_equal(x, request)


@pytest.mark.parametrize("options", [
    {"distance": -1},
    {"duration": 0},
    {"pickup_zone": 999},
    {"dropoff_zone": 1.5},
    {"rate_code": 10},
    {"pickup_datetime": "2025-01-15T12:00:00Z"},
])
def test_inference_invalid(options):
    """Refuser une demande invalide avant d'appeler le modèle."""
    request = dict(
        pickup_datetime="2025-01-15 18:30:00",
        distance=3.2, duration=900, pickup_zone=161, dropoff_zone=237,
    )
    request.update(options)
    with pytest.raises(ValueError):
        prepare_request(**request)


def test_inference_optional():
    """Accepter une demande pour laquelle le tarif est non renseigné."""
    x = prepare_request("2025-01-15 18:30:00", 3.2, 900, 161, 237)
    assert x["rate_code"].iloc[0] == 0
    assert np.isfinite(x["log_speed_mph"].iloc[0])


class ConstantModel:
    """Estimateur factice pour isoler le contrat d'inférence."""

    def predict(self, features):
        """Retourner un résultat contrôlé par le test."""
        return np.full(len(features), 26.0)


def test_inference_prediction():
    """Vérifier la prédiction sur des caractéristiques valides."""
    features = prepare_request(
        "2025-01-15 18:30:00", 3.2, 900, 161, 237, 1
    )
    artifact = {
        "model_name": "lightgbm", "features": FINAL_FEATURES,
        "estimator": ConstantModel(),
    }
    assert estimate(artifact, features) == 26.0


def test_incompatible_model():
    """Refuser un artefact dont le contrat diffère du modèle final."""
    features = prepare_request("2025-01-15 18:30:00", 3.2, 900, 161, 237)
    artifact = {"features": ["obsolete"], "estimator": ConstantModel()}
    with pytest.raises(ValueError):
        estimate(artifact, features)
