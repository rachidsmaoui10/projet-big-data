"""Étude empirique des variables, réalisée exclusivement sur janvier."""

import gc
import json
from pathlib import Path
import time

import lightgbm as lgb
import numpy as np
import pandas as pd
from scipy import stats
from sklearn.feature_selection import mutual_info_regression

from data_io import (
    TRAIN_START, VALIDATION_START, TEST_START, load_period, open_dataset,
)
from features import CATEGORICAL, FEATURES, NUMERIC, prepare_training
from modeling import metrics, predict

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "reports" / "ml_feature_study.json"
GROUPS = {
    "distance_duree": ["distance_miles", "duration_minutes"],
    "geographie": ["pickup_zone", "dropoff_zone"],
    "temps": ["hour", "weekday"],
    "passagers": ["passengers"],
    "tarif": ["rate_code"],
}
SPEED = ["log_speed_mph"]
ROUTE = ["route_code", "same_zone"]
TIME = ["hour_sin", "hour_cos", "weekend"]


def enrich(x):
    """Calculer des variables dérivées sans utiliser le prix observé.

    Parameters
    ----------
    x : pandas.DataFrame
        Variables validées par features.prepare_training.

    Returns
    -------
    pandas.DataFrame
        Copie enrichie de la vitesse, de l'itinéraire et du temps cyclique.
    """
    result = x.copy()
    speed = x["distance_miles"] * 60 / x["duration_minutes"]
    result["log_speed_mph"] = np.log1p(speed).astype("float32")
    pu = x["pickup_zone"].astype("int32")
    do = x["dropoff_zone"].astype("int32")
    # Encodage univoque, sans statistique calculée sur la cible.
    route = pu * 266 + do
    result["route_code"] = pd.Categorical(route, categories=range(266**2))
    result["same_zone"] = (pu == do).astype("int8")
    hour = x["hour"].astype("int16")
    angle = 2 * np.pi * hour / 24
    result["hour_sin"] = np.sin(angle).astype("float32")
    result["hour_cos"] = np.cos(angle).astype("float32")
    result["weekend"] = (x["weekday"].astype("int16") >= 5).astype("int8")
    return result


def numeric_diagnostics(x, y):
    """Étudier les variables quantitatives sur l'entraînement seul.

    Parameters
    ----------
    x : pandas.DataFrame
        Variables d'entraînement.
    y : numpy.ndarray
        Prix observés dans l'entraînement.

    Returns
    -------
    dict
        Distributions, corrélations et tests de non-corrélation.
    """
    target = pd.Series(y, index=x.index)
    result = {}
    for key in NUMERIC + SPEED:
        column = x[key]
        valid = column.notna()
        known = column[valid].to_numpy(dtype="float64")
        prices = target[valid].to_numpy(dtype="float64")
        pearson = stats.pearsonr(known, prices)
        spearman = stats.spearmanr(known, prices)
        result[key] = {
            "rows": int(valid.sum()),
            "missing": int((~valid).sum()),
            "quantiles": dict(zip(
                ["min", "p01", "p50", "p95", "p99", "max"],
                np.quantile(known, [0, .01, .5, .95, .99, 1]).tolist(),
            )),
            "pearson": float(pearson.statistic),
            "pearson_p_value": float(pearson.pvalue),
            "spearman": float(spearman.statistic),
            "spearman_p_value": float(spearman.pvalue),
        }
    return result


def categorical_diagnostics(x, y):
    """Étudier les modalités et leur association avec le prix.

    Parameters
    ----------
    x : pandas.DataFrame
        Échantillon d'entraînement seulement.
    y : numpy.ndarray
        Prix correspondant aux lignes de x.

    Returns
    -------
    dict
        Effectifs, taille d'effet eta carré et test de Kruskal-Wallis.
    """
    results = {}
    for name in CATEGORICAL:
        frame = pd.DataFrame({
            "category": x[name].reset_index(drop=True), "price": y,
        })
        grouped = frame.groupby("category", observed=True)["price"]
        summary = grouped.agg(["count", "mean", "median"])
        ss_total = np.sum((y - y.mean())**2)
        ss_between = np.sum(
            summary["count"] * (summary["mean"] - y.mean())**2
        )
        # Les modalités rares restent utilisées par le modèle.
        # Minimum de 30 observations uniquement pour le test de rangs.
        groups = [part.to_numpy() for _, part in grouped if len(part) >= 30]
        test = None
        if len(groups) >= 2 and np.ptp(y) > 0:
            kw = stats.kruskal(*groups)
            test = {
                "statistic": float(kw.statistic),
                "p_value": float(kw.pvalue),
                "groups": len(groups),
                "rows": sum(len(group) for group in groups),
            }
        top = summary.nlargest(5, "count").reset_index()
        results[name] = {
            "observed_categories": int(len(summary)),
            "rare_categories_under_30": int((summary["count"] < 30).sum()),
            "eta_squared": float(ss_between / ss_total) if ss_total else 0,
            "kruskal_wallis": test,
            "main_categories": [
                {"category": int(row["category"]),
                 "count": int(row["count"]), "mean": float(row["mean"]),
                 "median": float(row["median"])}
                for row in top.to_dict("records")
            ],
        }

    # Correction de Holm sur les cinq comparaisons catégorielles.
    valid = sorted(
        ((name, item["kruskal_wallis"]["p_value"])
         for name, item in results.items()
         if item["kruskal_wallis"] is not None),
        key=lambda item: item[1],
    )
    previous = 0.0
    for i, (name, p_value) in enumerate(valid):
        previous = max(previous, min(1.0, p_value * (len(valid) - i)))
        results[name]["kruskal_wallis"]["holm_p_value"] = previous
    return results


def missing_diagnostics(x, y):
    """Comparer les prix en cas de champ connu ou non renseigné.

    Parameters
    ----------
    x : pandas.DataFrame
        Échantillon d'entraînement uniquement.
    y : numpy.ndarray
        Prix de cet échantillon.

    Returns
    -------
    dict
        Comparaison descriptive et Mann-Whitney avec effet de rang.
    """
    masks = {
        "passengers": x["passengers"].isna().to_numpy(),
        "rate_code": (x["rate_code"] == 0).to_numpy(),
    }
    result = {}
    for name, mask in masks.items():
        absent, present = y[mask], y[~mask]
        item = {"missing_rows": len(absent), "known_rows": len(present)}
        if len(absent) and len(present):
            test = stats.mannwhitneyu(
                absent, present, alternative="two-sided"
            )
            item.update(
                missing_mean=float(absent.mean()),
                known_mean=float(present.mean()),
                missing_median=float(np.median(absent)),
                known_median=float(np.median(present)),
                p_value=float(test.pvalue),
                rank_biserial=float(
                    2 * test.statistic / (len(absent) * len(present)) - 1
                ),
            )
        result[name] = item
    return result


def mutual_information(x, y):
    """Estimer les associations non linéaires sur un échantillon fixe.

    Parameters
    ----------
    x : pandas.DataFrame
        Entraînement seulement.
    y : numpy.ndarray
        Cible de l'entraînement.

    Returns
    -------
    dict
        Informations mutuelles, avec masque discret/continu explicite.
    """
    rng = np.random.default_rng(42)
    ids = np.sort(rng.choice(len(x), size=min(50_000, len(x)), replace=False))
    sample = x.iloc[ids].copy()
    columns = FEATURES + SPEED
    matrix = sample[columns].copy()
    for name in CATEGORICAL:
        matrix[name] = matrix[name].astype("int32")
    # Nombre de passagers discret, -1 représentant une absence connue.
    matrix["passengers"] = matrix["passengers"].fillna(-1)
    discrete = [
        name in CATEGORICAL or name == "passengers" for name in columns
    ]
    values = mutual_info_regression(
        matrix.to_numpy(dtype="float64"), y[ids],
        discrete_features=discrete, random_state=42, n_jobs=2,
    )
    return {
        "rows": len(ids),
        "scores": dict(zip(columns, values.tolist())),
        "discrete": dict(zip(columns, discrete)),
    }


def fit_variant(x, y, columns, iterations):
    """Ajuster LightGBM avec un sous-ensemble de variables.

    Parameters
    ----------
    x : pandas.DataFrame
        Variables candidats.
    y : numpy.ndarray
        Cible d'entraînement.
    columns : list of str
        Variables retenues.
    iterations : int
        Nombre d'arbres fixé au benchmark précédent.

    Returns
    -------
    lightgbm.LGBMRegressor
        Modèle entraîné.
    """
    categorical = [
        c for c in columns if c in CATEGORICAL or c == "route_code"
    ]
    model = lgb.LGBMRegressor(
        objective="regression", n_estimators=iterations,
        learning_rate=0.07, num_leaves=63, min_child_samples=40,
        reg_lambda=1.0, n_jobs=4, random_state=42,
        deterministic=True, force_col_wise=True, verbosity=-1,
    )
    model.fit(x[columns], y, categorical_feature=categorical)
    return model


def permutation_study(model, vx, vy):
    """Quantifier la dégradation sur la validation après permutation.

    Parameters
    ----------
    model : lightgbm.LGBMRegressor
        Modèle de référence entraîné sur janvier avant le 25.
    vx : pandas.DataFrame
        Caractéristiques de validation.
    vy : numpy.ndarray
        Cible de validation.

    Returns
    -------
    dict
        Variation moyenne de RMSE et écart-type sur trois permutations.
    """
    rng = np.random.default_rng(42)
    size = min(100_000, len(vx))
    ids = np.sort(rng.choice(len(vx), size=size, replace=False))
    base = vx.iloc[ids][FEATURES].reset_index(drop=True)
    y = vy[ids]
    base_rmse = metrics(y, predict(model, "lightgbm", base))["rmse"]
    results = {}
    variants = {name: [name] for name in FEATURES}
    variants.update({
        "groupe_" + name: cols for name, cols in GROUPS.items()
        if len(cols) > 1
    })
    for name, columns in variants.items():
        changes = []
        for _ in range(3):
            shuffled = base.copy()
            order = rng.permutation(size)
            for col in columns:
                shuffled[col] = base[col].iloc[order].reset_index(drop=True)
            estimate = predict(model, "lightgbm", shuffled)
            changes.append(metrics(y, estimate)["rmse"] - base_rmse)
        results[name] = {
            "delta_rmse": float(np.mean(changes)),
            "std": float(np.std(changes)),
        }
    return {
        "rows": size, "repeats": 3,
        "baseline_rmse": base_rmse, "importance": results,
    }


def main():
    """Comparer ablations et enrichissements sans lire les cibles de test."""
    benchmark_path = ROOT / "reports" / "ml_benchmark.json"
    benchmark = json.loads(benchmark_path.read_text())
    reference = next(
        item for item in benchmark["models"] if item["model"] == "lightgbm"
    )
    iterations = reference["iterations"]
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
    vx, vy = prepare_training(raw)
    del raw
    x = enrich(x)
    vx = enrich(vx)
    gc.collect()
    print(f"Train : {len(x):,}/{train_available:,} "
          f"| Validation : {val_available:,}", flush=True)

    result = {
        "train_rows": len(x), "train_available": train_available,
        "validation_rows": val_available, "iterations": iterations,
        "training_period": [TRAIN_START, VALIDATION_START],
        "validation_period": [VALIDATION_START, TEST_START],
        "numeric_diagnostics": numeric_diagnostics(x, y),
        "variants": [],
    }
    # Échantillon déterministe pour les tests catégoriels et de manque.
    rng = np.random.default_rng(42)
    ids = np.sort(rng.choice(len(x), size=min(100_000, len(x)),
                             replace=False))
    sx, sy = x.iloc[ids], y[ids]
    result["statistical_sample_rows"] = len(ids)
    result["categorical_diagnostics"] = categorical_diagnostics(sx, sy)
    result["missing_diagnostics"] = missing_diagnostics(sx, sy)
    result["mutual_information"] = mutual_information(x, y)
    result["distance_duration_pearson"] = float(
        x["distance_miles"].corr(x["duration_minutes"])
    )
    for key in ("numeric_diagnostics", "categorical_diagnostics",
                "missing_diagnostics", "mutual_information"):
        print(f"\n=== {key} ===", flush=True)
        print(json.dumps(result[key], indent=2), flush=True)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps(result, indent=2) + "\n")
    variants = {"reference": FEATURES, "distance_duree": NUMERIC[:2]}
    variants.update({
        "sans_" + name: [c for c in FEATURES if c not in cols]
        for name, cols in GROUPS.items()
    })
    variants.update({
        "avec_vitesse": FEATURES + SPEED,
        "avec_itineraire": FEATURES + ROUTE,
        "avec_temps_cyclique": FEATURES + TIME,
        "tous_enrichissements": FEATURES + SPEED + ROUTE + TIME,
    })
    baseline = None
    for name, columns in variants.items():
        print(f"\n=== {name} ===", flush=True)
        start = time.perf_counter()
        estimator = fit_variant(x, y, columns, iterations)
        elapsed = time.perf_counter() - start
        estimate = predict(estimator, "lightgbm", vx[columns])
        record = metrics(vy, estimate)
        if baseline is None:
            baseline = record["rmse"]
        record.update(
            variant=name, columns=columns, train_seconds=elapsed,
            delta_rmse=record["rmse"] - baseline,
        )
        result["variants"].append(record)
        print(f"RMSE: {record['rmse']:.4f} | MAE: {record['mae']:.4f} "
              f"| delta: {record['delta_rmse']:+.4f} | {elapsed:.2f} s",
              flush=True)
        if name == "reference":
            print("Importance par permutation sur validation", flush=True)
            result["permutation"] = permutation_study(estimator, vx, vy)
            gains = estimator.booster_.feature_importance(
                importance_type="gain"
            )
            result["gain_importance"] = dict(zip(FEATURES, gains.tolist()))
            print(json.dumps(result["permutation"], indent=2), flush=True)
        del estimator, estimate
        gc.collect()
        REPORT.parent.mkdir(parents=True, exist_ok=True)
        REPORT.write_text(json.dumps(result, indent=2) + "\n")

    print("\n=== CLASSEMENT ===", flush=True)
    by_rmse = sorted(result["variants"], key=lambda row: row["rmse"])
    for row in by_rmse:
        print(f"{row['variant']:25} {row['rmse']:.4f} USD "
              f"(delta {row['delta_rmse']:+.4f})", flush=True)
    print(f"Rapport : {REPORT}", flush=True)


if __name__ == "__main__":
    main()
