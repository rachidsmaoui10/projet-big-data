"""Tests de la sélection pilotée par les résultats et de ses contrats."""

import copy

import numpy as np
import pandas as pd
import pytest

from final_features import ALLOWED_FEATURES, FINAL_FEATURES
from inference import estimate, prepare_request
from modeling import fit_model, predict
from selection import (
    TRAIN_PERIOD, VALIDATION_PERIOD, apply_selection, benchmark_winner,
    choose_variant, training_choice,
)


def sample_reports():
    """Construire des résultats fictifs du benchmark et des variantes."""
    benchmark = {
        "target": "total_amount",
        "training_period": TRAIN_PERIOD,
        "validation_period": VALIDATION_PERIOD,
        "train_sample": 400, "train_available": 500,
        "validation_rows": 100, "best_model": "lightgbm",
        "models": [
            {"model": "ridge", "rmse": 6., "iterations": None},
            {"model": "lightgbm", "rmse": 5., "iterations": 4},
            {"model": "catboost", "rmse": 5.1, "iterations": 10},
        ],
    }
    report = {
        "model": "lightgbm", "iterations": 4,
        "training_period": TRAIN_PERIOD,
        "validation_period": VALIDATION_PERIOD,
        "train_rows": 400, "train_available": 500,
        "validation_rows": 100,
        "variants": [
            {"variant": "full", "rmse": 5.0, "columns": ALLOWED_FEATURES},
            {"variant": "simple", "rmse": 5.006, "columns": FINAL_FEATURES},
            {"variant": "too_simple", "rmse": 5.02, "columns": [
                c for c in FINAL_FEATURES if c != "rate_code"
            ]},
        ],
    }
    return benchmark, report


def test_select_simpler_model():
    """Retenir la variante la plus simple dans la tolérance de 0,01 USD."""
    benchmark, report = sample_reports()
    chosen, policy = choose_variant(report)
    assert chosen["variant"] == "simple"
    assert policy["selected_delta_rmse"] == pytest.approx(.006)
    report = apply_selection(benchmark, report, "a" * 64)
    model, iterations, chosen = training_choice(
        benchmark, report, "a" * 64,
    )
    assert (model, iterations, chosen["variant"]) == (
        "lightgbm", 4, "simple",
    )


@pytest.mark.parametrize("model,iterations", [
    ("ridge", None), ("catboost", 10),
])
def test_other_winners(model, iterations):
    """Utiliser le gagnant annoncé, pas une famille codée en dur."""
    benchmark, report = sample_reports()
    for item in benchmark["models"]:
        if item["model"] == model:
            item["rmse"] = 4.0
    benchmark["best_model"] = model
    report.update(model=model, iterations=iterations)
    report = apply_selection(benchmark, report, "b" * 64)
    assert training_choice(benchmark, report, "b" * 64)[:2] == (
        model, iterations,
    )


def test_stale_selection():
    """Refuser un rapport obsolète ou un choix altéré."""
    benchmark, report = sample_reports()
    report = apply_selection(benchmark, report, "a" * 64)
    with pytest.raises(ValueError, match="obsolète"):
        training_choice(benchmark, report, "c" * 64)
    report["selected_variant"] = "full"
    with pytest.raises(ValueError, match="modifiée"):
        training_choice(benchmark, report, "a" * 64)


def test_incompatible_protocol():
    """Rejeter les rapports mélangeant les périodes ou les effectifs."""
    benchmark, report = sample_reports()
    incorrect = copy.deepcopy(benchmark)
    incorrect["validation_period"] = ["2025-03-01", "2025-04-01"]
    with pytest.raises(ValueError, match="Protocole"):
        benchmark_winner(incorrect)
    incorrect = copy.deepcopy(benchmark)
    incorrect["best_model"] = "catboost"
    with pytest.raises(ValueError, match="gagnant"):
        benchmark_winner(incorrect)
    report["validation_rows"] += 1
    with pytest.raises(ValueError, match="Effectif"):
        apply_selection(benchmark, report, "a" * 64)


def test_selected_columns():
    """Adapter la préparation de l'inférence au contrat sélectionné."""
    x = prepare_request(
        "2025-02-15 18:30:00", 3.2, 900, 161, 237, 1, 3,
        ALLOWED_FEATURES,
    )
    assert list(x.columns) == ALLOWED_FEATURES
    assert x["passengers"].iloc[0] == 3
    reduced = [c for c in FINAL_FEATURES if c not in ("hour", "weekday")]
    x = prepare_request(
        "2025-02-15 18:30:00", 3.2, 900, 161, 237, 1,
        columns=reduced,
    )
    assert list(x.columns) == reduced


@pytest.mark.parametrize("name,iterations", [
    ("ridge", None), ("lightgbm", 3), ("catboost", 3),
])
def test_candidate_with_selected_subset(name, iterations):
    """Entraîner chaque famille sur un sous-ensemble synthétique."""
    columns = [c for c in FINAL_FEATURES if c != "rate_code"]
    frames = [
        prepare_request(
            "2025-01-15 18:30:00", 1.0 + i / 20, 600 + i,
            161, 237, 1, columns=columns,
        )
        for i in range(100)
    ]
    x = pd.concat(frames, ignore_index=True)
    y = 10. + 2. * np.arange(len(x), dtype=float) / 20
    model, _ = fit_model(name, x, y, iterations=iterations)
    values = predict(model, name, x)
    assert values.shape == (len(x),)
    assert np.isfinite(values).all()
    artifact = {"model_name": name, "features": columns, "estimator": model}
    assert estimate(artifact, x.iloc[:1]) == pytest.approx(values[0])
