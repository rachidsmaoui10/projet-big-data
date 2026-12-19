"""Comparer les combinaisons restantes sur la validation de janvier."""

import gc
import json
from pathlib import Path
import time

import numpy as np
import pandas as pd

from data_io import (
    TRAIN_START, VALIDATION_START, TEST_START, load_period, open_dataset,
)
from feature_study import enrich, fit_variant, SPEED
from features import FEATURES, prepare_training
from modeling import metrics, predict

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "reports" / "ml_feature_selection.json"


def main():
    """Contrôler la contribution conjointe des variables facultatives."""
    benchmark = json.loads(
        (ROOT / "reports" / "ml_benchmark.json").read_text()
    )
    reference = next(
        item for item in benchmark["models"] if item["model"] == "lightgbm"
    )
    dataset = open_dataset()
    raw, train_available = load_period(
        dataset, "2025-01", TRAIN_START, VALIDATION_START,
        benchmark["train_sample"],
    )
    x, y = prepare_training(raw)
    del raw
    raw, val_available = load_period(
        dataset, "2025-01", VALIDATION_START, TEST_START
    )
    dates = pd.to_datetime(raw["tpep_pickup_datetime"]).dt.date.to_numpy()
    vx, vy = prepare_training(raw)
    del raw
    x, vx = enrich(x), enrich(vx)
    gc.collect()
    iterations = reference["iterations"]
    result = {
        "train_available": train_available,
        "train_rows": len(x),
        "validation_rows": val_available,
        "iterations": iterations,
        "training_period": [TRAIN_START, VALIDATION_START],
        "validation_period": [VALIDATION_START, TEST_START],
        "variants": [],
    }
    groups_to_remove = {
        "vitesse_reference": [],
        "vitesse_sans_passagers": ["passengers"],
        "vitesse_sans_tarif": ["rate_code"],
        "vitesse_sans_passagers_tarif": ["passengers", "rate_code"],
        "vitesse_sans_temps": ["hour", "weekday"],
        "vitesse_sans_passagers_temps": ["passengers", "hour", "weekday"],
    }
    baseline = None
    daily_baseline = None
    for name, excluded in groups_to_remove.items():
        columns = [c for c in FEATURES + SPEED if c not in excluded]
        start = time.perf_counter()
        estimator = fit_variant(x, y, columns, iterations)
        elapsed = time.perf_counter() - start
        estimate = predict(estimator, "lightgbm", vx[columns])
        record = metrics(vy, estimate)
        daily = {}
        for day in sorted(np.unique(dates)):
            mask = dates == day
            daily[str(day)] = metrics(vy[mask], estimate[mask])
        if baseline is None:
            baseline = record["rmse"]
            daily_baseline = daily
        differences = {
            day: values["rmse"] - daily_baseline[day]["rmse"]
            for day, values in daily.items()
        }
        record.update(
            variant=name, columns=columns, train_seconds=elapsed,
            delta_rmse=record["rmse"] - baseline,
            daily_metrics=daily, daily_rmse_delta=differences,
            days_better=sum(delta < 0 for delta in differences.values()),
        )
        result["variants"].append(record)
        print(f"{name:30} RMSE {record['rmse']:.4f} "
              f"| MAE {record['mae']:.4f} "
              f"| delta {record['delta_rmse']:+.4f} "
              f"| jours meilleurs {record['days_better']}/7", flush=True)
        del estimator, estimate
        gc.collect()
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps(result, indent=2) + "\n")
    print(f"Rapport : {REPORT}", flush=True)


if __name__ == "__main__":
    main()
