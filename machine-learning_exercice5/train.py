"""Refaire l'entraînement du modèle choisi et évaluer le test final."""

import argparse
import gc
import importlib.metadata
import json
from pathlib import Path
import time

import joblib
import numpy as np

from data_io import (
    TRAIN_START, TEST_START, TEST_END, load_period, open_dataset,
    test_batches,
)
from final_features import (
    FINAL_FEATURES, FINAL_RAW_COLUMNS, SELECTION_VARIANT,
    prepare_final_training,
)
from modeling import fit_model, predict

ROOT = Path(__file__).resolve().parents[1]
SELECTION = ROOT / "reports" / "ml_feature_selection.json"
REPORT = ROOT / "reports" / "ml_final_metrics.json"
ARTIFACT = Path(__file__).resolve().parent / "models" / "taxi_price.joblib"


def evaluate_test(dataset, model, name):
    """Évaluer chaque trajet éligible de février par blocs.

    Parameters
    ----------
    dataset : pyarrow.dataset.Dataset
        Source RustFS.
    model : object
        Estimateur ajusté uniquement sur janvier.
    name : str
        Type de l'estimateur.

    Returns
    -------
    dict
        Métriques globales et ventilées selon le prix réel.
    """
    totals = np.zeros(4, dtype="float64")
    bands = {
        "0-50 USD": np.zeros(4),
        "50-100 USD": np.zeros(4),
        "plus de 100 USD": np.zeros(4),
    }
    for raw in test_batches(dataset, feature_columns=FINAL_RAW_COLUMNS):
        x, y = prepare_final_training(raw)
        prediction = predict(model, name, x)
        error = prediction - y
        totals += [len(y), np.sum(error**2),
                   np.sum(np.abs(error)), np.sum(error)]
        masks = (y <= 50, (y > 50) & (y <= 100), y > 100)
        for key, mask in zip(bands, masks):
            e = error[mask]
            bands[key] += [len(e), np.sum(e**2),
                           np.sum(np.abs(e)), np.sum(e)]
        if int(totals[0]) % 500_000 < len(y):
            print(f"Test : {int(totals[0]):,} trajets traités", flush=True)

    def summarize(values):
        """Normaliser les sommes d'erreur d'un groupe de trajets."""
        count, square, absolute, bias = values
        if not count:
            return {"rows": 0}
        return {
            "rows": int(count),
            "rmse": float(np.sqrt(square / count)),
            "mae": float(absolute / count),
            "bias": float(bias / count),
        }

    if not totals[0]:
        raise ValueError("Aucune donnée de test.")
    result = summarize(totals)
    result["by_price"] = {
        key: summarize(values) for key, values in bands.items()
    }
    return result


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
        dataset, "2025-01", TRAIN_START, TEST_START, args.train_size,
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

    # Sauvegarder l'estimateur avant d'ouvrir les cibles du test.
    ARTIFACT.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {"model_name": name, "estimator": model,
         "features": FINAL_FEATURES, "feature_set": SELECTION_VARIANT},
        ARTIFACT, compress=3,
    )
    print("Évaluation temporelle de février", flush=True)
    start = time.perf_counter()
    result = evaluate_test(dataset, model, name)
    result.update(
        model=name, target="total_amount", features=FINAL_FEATURES,
        feature_set=SELECTION_VARIANT,
        test_note="Février déjà évalué par le modèle initial ; le choix "
                  "des variables est fondé exclusivement sur janvier.",
        training_period=[TRAIN_START, TEST_START],
        testing_period=[TEST_START, TEST_END],
        train_available=train_available, train_rows=train_rows,
        validation_rmse=chosen["rmse"], iterations=effective,
        training_seconds=train_seconds,
        testing_seconds=time.perf_counter() - start,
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


if __name__ == "__main__":
    main()
