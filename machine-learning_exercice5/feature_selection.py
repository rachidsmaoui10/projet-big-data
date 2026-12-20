"""Comparer les combinaisons restantes sur la validation de janvier."""

import argparse
import gc
import json
from pathlib import Path
import time

import numpy as np
import pandas as pd

from data_io import (
    TRAIN_START, VALIDATION_START, TRAIN_END, load_period, open_dataset,
)
from feature_study import enrich, SPEED
from features import FEATURES, prepare_training
from modeling import fit_model, metrics, predict
from evaluation import sha256_file
from selection import apply_selection, benchmark_winner

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "reports" / "ml_feature_selection.json"
BENCHMARK = ROOT / "reports" / "ml_benchmark.json"


def main():
    """Contrôler la contribution conjointe des variables facultatives."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reuse-existing", action="store_true")
    parser.add_argument("--expected-selection-sha256")
    parser.add_argument("--expected-benchmark-sha256")
    args = parser.parse_args()
    digest = sha256_file(BENCHMARK)
    benchmark = json.loads(BENCHMARK.read_text())
    reference = benchmark_winner(benchmark)
    model_name = reference["model"]
    if args.reuse_existing:
        # Migration documentée des résultats LightGBM historiques de janvier.
        # Aucun ajustement, aucune lecture de données ou de cibles de mars.
        old_digest = sha256_file(REPORT)
        if (old_digest != args.expected_selection_sha256
                or digest != args.expected_benchmark_sha256):
            parser.error("Les deux empreintes historiques sont obligatoires.")
        result = json.loads(REPORT.read_text())
        if "model" in result or model_name != "lightgbm":
            parser.error("Cette migration concerne l'ancien rapport LightGBM.")
        result["model"] = "lightgbm"
        result["legacy_source_sha256"] = old_digest
        result = apply_selection(benchmark, result, digest)
        REPORT.write_text(json.dumps(result, indent=2) + "\n")
        print(result["selected_variant"], flush=True)
        print(json.dumps(result["selection_policy"], indent=2), flush=True)
        return
    dataset = open_dataset()
    raw, train_available = load_period(
        dataset, "2025-01", TRAIN_START, VALIDATION_START,
        benchmark["train_sample"],
    )
    x, y = prepare_training(raw)
    del raw
    raw, val_available = load_period(
        dataset, "2025-01", VALIDATION_START, TRAIN_END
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
        "model": model_name,
        "training_period": [TRAIN_START, VALIDATION_START],
        "validation_period": [VALIDATION_START, TRAIN_END],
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
        estimator, _ = fit_model(
            model_name, x[columns], y, iterations=iterations,
        )
        elapsed = time.perf_counter() - start
        estimate = predict(estimator, model_name, vx[columns])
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
    result = apply_selection(benchmark, result, digest)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps(result, indent=2) + "\n")
    print(f"Variante choisie : {result['selected_variant']}", flush=True)
    print(json.dumps(result["selection_policy"], indent=2), flush=True)
    print(f"Rapport : {REPORT}", flush=True)


if __name__ == "__main__":
    main()
