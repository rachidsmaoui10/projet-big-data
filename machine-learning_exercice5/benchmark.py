"""Comparer trois modèles sur janvier, sans consulter les cibles de février."""

import argparse
import gc
import json
from pathlib import Path
import time

from data_io import (
    TRAIN_START, VALIDATION_START, TEST_START, load_period, open_dataset,
)
from features import FEATURES, prepare_training
from modeling import MODELS, fit_model, metrics, predict

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "reports" / "ml_benchmark.json"


def main():
    """Effectuer une comparaison temporelle et enregistrer les résultats."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train-size", type=int, default=400_000)
    args = parser.parse_args()
    if args.train_size <= 0:
        parser.error("--train-size doit être positif")

    dataset = open_dataset()
    print("Lecture RustFS : entraînement du 1 au 24 janvier", flush=True)
    raw, train_count = load_period(
        dataset, "2025-01", TRAIN_START, VALIDATION_START, args.train_size
    )
    x, y = prepare_training(raw)
    del raw
    print("Validation du 25 au 31 janvier (exhaustive)", flush=True)
    raw, val_count = load_period(
        dataset, "2025-01", VALIDATION_START, TEST_START
    )
    vx, vy = prepare_training(raw)
    del raw
    gc.collect()
    print(f"Train : {len(x):,}/{train_count:,} | Val : {val_count:,}",
          flush=True)

    result = {
        "seed": 42, "features": FEATURES, "target": "total_amount",
        "training_period": [TRAIN_START, VALIDATION_START],
        "validation_period": [VALIDATION_START, TEST_START],
        "train_available": train_count, "train_sample": len(x),
        "validation_rows": val_count, "models": [],
    }
    for name in MODELS:
        print(f"\n=== {name.upper()} ===", flush=True)
        start = time.perf_counter()
        estimator, iterations = fit_model(name, x, y, (vx, vy))
        train_seconds = time.perf_counter() - start
        start = time.perf_counter()
        prediction = predict(estimator, name, vx)
        validation_seconds = time.perf_counter() - start
        record = metrics(vy, prediction)
        record.update(
            model=name, iterations=iterations,
            train_seconds=train_seconds,
            validation_predict_seconds=validation_seconds,
        )
        result["models"].append(record)
        print(json.dumps(record, indent=2), flush=True)
        del estimator, prediction
        gc.collect()
        REPORT.parent.mkdir(parents=True, exist_ok=True)
        REPORT.write_text(json.dumps(result, indent=2) + "\n")

    winner = min(result["models"], key=lambda item: item["rmse"])
    result["best_model"] = winner["model"]
    REPORT.write_text(json.dumps(result, indent=2) + "\n")
    print(f"\nMeilleur RMSE validation : {winner['model']}, "
          f"{winner['rmse']:.4f} USD", flush=True)
    print(f"Rapport : {REPORT}", flush=True)


if __name__ == "__main__":
    main()
