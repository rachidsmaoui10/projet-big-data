"""Contrôles du découpage temporel et de l'évaluation du modèle figé."""

from datetime import datetime
import hashlib
import json

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pytest

from evaluate_final import confirm_validation, load_frozen, load_reference
from evaluation import evaluate_period


class ConstantModel:
    """Prédicteur de test, sans apprentissage."""

    def predict(self, features):
        """Prédire 25 dollars pour chaque ligne."""
        return np.full(len(features), 25.0)


def test_temporal_holdout():
    """Vérifier les périodes, l'éligibilité et les erreurs par prix."""
    items = [
        ("2025-02", "2025-02-28", True, 20.0),
        ("2025-03", "2025-03-01", True, 20.0),
        ("2025-03", "2025-03-31", True, 60.0),
        ("2025-03", "2025-03-25", True, 120.0),
        ("2025-03", "2025-03-14", False, 200.0),
        ("2025-03", "2025-04-01", True, 200.0),
        ("2025-02", "2025-03-01", True, 200.0),
    ]
    dataset = ds.dataset(pa.Table.from_pylist([
        {
            "source_month": month, "is_ml_eligible": eligible,
            "tpep_pickup_datetime": datetime.fromisoformat(day),
            "trip_distance": 3.2, "duration_seconds": 900,
            "PULocationID": 161, "DOLocationID": 237,
            "RatecodeID": 1, "total_amount": price,
        }
        for month, day, eligible, price in items
    ]))
    result = evaluate_period(
        dataset, ConstantModel(), "lightgbm",
        "2025-03", "2025-03-01", "2025-04-01",
    )
    errors = np.array([5, -35, -95], dtype=float)
    assert result["rows"] == 3
    assert result["source_eligible_rows"] == 4
    assert result["excluded_outside_period"] == 1
    assert result["rmse"] == pytest.approx(np.sqrt(np.mean(errors**2)))
    assert result["mae"] == pytest.approx(np.mean(np.abs(errors)))
    assert result["bias"] == pytest.approx(np.mean(errors))
    assert [v["rows"] for v in result["by_price"].values()] == [1, 1, 1]
    with pytest.raises(ValueError, match="vide"):
        evaluate_period(
            dataset, ConstantModel(), "lightgbm",
            "2025-05", "2025-05-01", "2025-06-01",
        )


def test_legacy_report_requires_hash(tmp_path):
    """Refuser une sauvegarde historique non authentifiée par son empreinte."""
    path = tmp_path / "old.json"
    old = {
        "training_period": ["2025-01-01", "2025-02-01"],
        "testing_period": ["2025-02-01", "2025-03-01"],
        "validation_rmse": 5.0, "testing_seconds": 3.0,
    }
    path.write_text(json.dumps(old))
    with pytest.raises(ValueError, match="historique"):
        load_reference(path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    actual = load_reference(path, digest)
    assert actual["role"] == "temporal_validation"
    assert actual["validation_period"] == old["testing_period"]
    assert actual["selection_validation_rmse"] == 5.0
    assert "testing_period" not in actual


def test_changed_artifact_rejected_before_loading(tmp_path):
    """Refuser l'artefact modifié avant toute désérialisation."""
    path = tmp_path / "model.joblib"
    path.write_bytes(b"not a joblib model")
    with pytest.raises(ValueError, match="a changé"):
        load_frozen(path, {}, "0" * 64)


def test_february_parity():
    """Interdire le test si les métriques de validation ne se reproduisent."""
    ref = {
        "rows": 1, "rmse": 2.0, "mae": 2.0, "bias": -2.0,
        "by_price": {
            "0-50 USD": {"rows": 1, "rmse": 2., "mae": 2., "bias": -2.}
        },
    }
    confirm_validation(ref, dict(ref))
    with pytest.raises(ValueError, match="rmse"):
        confirm_validation(ref, dict(ref, rmse=3.0))
    with pytest.raises(ValueError, match="effectif"):
        confirm_validation(ref, dict(ref, rows=2))
