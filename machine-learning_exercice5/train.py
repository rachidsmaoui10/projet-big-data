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
    prepare_final_training, raw_columns_for,
)
from modeling import fit_model
from evaluation import evaluate_period, sha256_file
from selection import training_choice

ROOT = Path(__file__).resolve().parents[1]
SELECTION = ROOT / "reports" / "ml_feature_selection.json"
BENCHMARK = ROOT / "reports" / "ml_benchmark.json"
REPORT = ROOT / "reports" / "ml_validation_metrics.json"
ARTIFACT = Path(__file__).resolve().parent / "models" / "taxi_price.joblib"


def main():
    """Entraîner le modèle retenu, le sauvegarder et mesurer sa RMSE."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-selection", action="store_true")
    parser.add_argument("--replace-existing", action="store_true")
    parser.add_argument("--train-size", type=int, default=None)
    args = parser.parse_args()
    if args.train_size is not None and args.train_size <= 0:
        parser.error("--train-size doit être positif")

    benchmark = json.loads(BENCHMARK.read_text())
    selection = json.loads(SELECTION.read_text())
    benchmark_digest = sha256_file(BENCHMARK)
    selection_digest = sha256_file(SELECTION)
    name, iterations, chosen = training_choice(
        benchmark, selection, benchmark_digest,
    )
    columns = chosen["columns"]
    variant = chosen["variant"]
    print(json.dumps({
        "model": name, "iterations": iterations,
        "feature_set": variant, "features": columns,
        "selection_validation_rmse": chosen["rmse"],
        "benchmark_sha256": benchmark_digest,
        "feature_selection_sha256": selection_digest,
    }, indent=2), flush=True)
    if args.check_selection:
        print("Contrôle terminé : aucun entraînement.", flush=True)
        return
    if ARTIFACT.exists() and not args.replace_existing:
        parser.error("Artefact existant : utiliser --replace-existing "
                     "uniquement pour un nouvel entraînement explicite.")

    dataset = open_dataset()
    raw, train_available = load_period(
        dataset, "2025-01", TRAIN_START, TRAIN_END, args.train_size,
        feature_columns=raw_columns_for(columns),
    )
    x, y = prepare_final_training(raw, columns)
    del raw
    print(f"Entraînement final : {len(x):,}/{train_available:,}",
          flush=True)
    start = time.perf_counter()
    model, effective = fit_model(name, x, y, iterations=iterations)
    train_seconds = time.perf_counter() - start
    train_rows = len(x)
    if name == "lightgbm":
        booster = model.booster_
        trained_columns = booster.feature_name()
        root = booster.dump_model()["tree_info"][0]["tree_structure"]
        print(f"Arbres : {booster.num_trees()} | "
              f"Lignes racine : {root.get('internal_count')}", flush=True)
    elif name == "catboost":
        trained_columns = model.feature_names_
    else:
        trained_columns = list(model.feature_names_in_)
    if list(trained_columns) != columns:
        raise ValueError("Contrat de variables du modèle incohérent.")
    del x, y
    gc.collect()

    # Sauvegarder l'estimateur avant la validation temporelle.
    ARTIFACT.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {"model_name": name, "estimator": model,
         "features": columns, "feature_set": variant},
        ARTIFACT, compress=3,
    )
    print("Évaluation temporelle de février", flush=True)
    start = time.perf_counter()
    result = evaluate_period(
        dataset, model, name, "2025-02", TRAIN_END, FEB_VALIDATION_END,
        columns=columns,
    )
    result.update(
        model=name, target="total_amount", features=columns,
        feature_set=variant,
        benchmark_sha256=benchmark_digest,
        feature_selection_sha256=selection_digest,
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
