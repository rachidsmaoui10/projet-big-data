"""Entraîner en janvier et mesurer la validation temporelle de février."""

import argparse
import gc
import importlib.metadata
import json
from pathlib import Path
import time

import joblib

from data_io import (
    TRAIN_START, TRAIN_END, FEB_VALIDATION_END, load_period, open_dataset,
)
from final_features import (
    FINAL_FEATURES, FINAL_RAW_COLUMNS, SELECTION_VARIANT,
    prepare_final_training,
)
from modeling import fit_model
from evaluation import evaluate_period, sha256_file

ROOT = Path(__file__).resolve().parents[1]
SELECTION = ROOT / "reports" / "ml_feature_selection.json"
REPORT = ROOT / "reports" / "ml_validation_metrics.json"
ARTIFACT = Path(__file__).resolve().parent / "models" / "taxi_price.joblib"


def main():
    """Entraîner le modèle retenu, le sauvegarder et mesurer sa RMSE."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", choices=["lightgbm"], default="lightgbm")
    parser.add_argument("--train-size", type=int, default=None)
    args = parser.parse_args()
    if args.train_size is not None and args.train_size <= 0:
        parser.error("--train-size doit être positif")

    selection = json.loads(SELECTION.read_text())
    chosen = next(
        item for item in selection["variants"]
        if item["variant"] == SELECTION_VARIANT
    )
    if chosen["columns"] != FINAL_FEATURES:
        raise ValueError("Le jeu de variables ne correspond pas à l'étude.")
    name = args.model
    iterations = selection["iterations"]
    print(f"Modèle final : {name}", flush=True)

    dataset = open_dataset()
    raw, train_available = load_period(
        dataset, "2025-01", TRAIN_START, TRAIN_END, args.train_size,
        feature_columns=FINAL_RAW_COLUMNS,
    )
    x, y = prepare_final_training(raw)
    del raw
    print(f"Entraînement final : {len(x):,}/{train_available:,}",
          flush=True)
    start = time.perf_counter()
    model, effective = fit_model(name, x, y, iterations=iterations)
    train_seconds = time.perf_counter() - start
    train_rows = len(x)
    booster = model.booster_
    if booster.feature_name() != FINAL_FEATURES:
        raise ValueError("Contrat de variables du modèle incohérent.")
    root = booster.dump_model()["tree_info"][0]["tree_structure"]
    print(f"Arbres : {booster.num_trees()} | "
          f"Lignes racine : {root.get('internal_count')}", flush=True)
    del x, y
    gc.collect()

    # Sauvegarder l'estimateur avant la validation temporelle.
    ARTIFACT.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {"model_name": name, "estimator": model,
         "features": FINAL_FEATURES, "feature_set": SELECTION_VARIANT},
        ARTIFACT, compress=3,
    )
    print("Évaluation temporelle de février", flush=True)
    start = time.perf_counter()
    result = evaluate_period(
        dataset, model, name, "2025-02", TRAIN_END, FEB_VALIDATION_END,
    )
    result.update(
        model=name, target="total_amount", features=FINAL_FEATURES,
        feature_set=SELECTION_VARIANT,
        role="temporal_validation",
        artifact_sha256=sha256_file(ARTIFACT),
        training_period=[TRAIN_START, TRAIN_END],
        validation_period=[TRAIN_END, FEB_VALIDATION_END],
        train_available=train_available, train_rows=train_rows,
        selection_validation_rmse=chosen["rmse"], iterations=effective,
        training_seconds=train_seconds,
        validation_seconds=time.perf_counter() - start,
        artifact_bytes=ARTIFACT.stat().st_size,
        rmse_below_10=bool(result["rmse"] < 10),
        versions={
            module: importlib.metadata.version(module)
            for module in (
                "scikit-learn", "lightgbm", "catboost", "pyarrow",
                "pandas", "numpy", "joblib",
            )
        },
    )
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2), flush=True)
    print(f"Modèle : {ARTIFACT}\nRésultats : {REPORT}", flush=True)
    print(f"SHA-256 : {result['artifact_sha256']}", flush=True)


if __name__ == "__main__":
    main()
