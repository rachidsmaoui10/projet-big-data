"""Contrôle du benchmark et choix reproductible des variables de janvier."""

import math

from final_features import validate_columns
from modeling import MODELS

TRAIN_PERIOD = ["2025-01-01", "2025-01-25"]
VALIDATION_PERIOD = ["2025-01-25", "2025-02-01"]
MAX_RMSE_DELTA = 0.01


def benchmark_winner(benchmark):
    """Retrouver le gagnant annoncé et vérifier son protocole.

    Parameters
    ----------
    benchmark : dict
        Rapport des candidats comparés sur janvier.

    Returns
    -------
    dict
        Résultat du candidat retenu.
    """
    if (benchmark.get("training_period") != TRAIN_PERIOD
            or benchmark.get("validation_period") != VALIDATION_PERIOD
            or benchmark.get("target") != "total_amount"):
        raise ValueError("Protocole du benchmark incompatible.")
    candidates = benchmark["models"]
    names = [item["model"] for item in candidates]
    if len(names) != len(MODELS) or set(names) != set(MODELS):
        raise ValueError("Benchmark incomplet ou candidats dupliqués.")
    for item in candidates:
        if not math.isfinite(item["rmse"]) or item["rmse"] < 0:
            raise ValueError("RMSE du benchmark invalide.")
        iterations = item["iterations"]
        if item["model"] == "ridge":
            if iterations is not None:
                raise ValueError("Ridge ne possède pas d'itérations boosting.")
        elif type(iterations) is not int or iterations <= 0:
            raise ValueError("Nombre d'itérations boosting invalide.")
    best = min(candidates, key=lambda item: item["rmse"])
    if benchmark.get("best_model") != best["model"]:
        raise ValueError("Le gagnant déclaré ne correspond pas au benchmark.")
    return best


def choose_variant(report):
    """Retenir la variante la plus simple à RMSE quasi équivalente.

    Parameters
    ----------
    report : dict
        Variantes mesurées sur la validation interne de janvier.

    Returns
    -------
    tuple
        Variante retenue et justification chiffrée de la décision.
    """
    variants = report["variants"]
    if not variants:
        raise ValueError("Aucune variante à comparer.")
    names = [item["variant"] for item in variants]
    if len(names) != len(set(names)):
        raise ValueError("Variantes dupliquées.")
    for item in variants:
        validate_columns(item["columns"])
        if not math.isfinite(item["rmse"]) or item["rmse"] < 0:
            raise ValueError("RMSE de variante invalide.")
    minimum = min(item["rmse"] for item in variants)
    acceptable = [
        item for item in variants
        if item["rmse"] <= minimum + MAX_RMSE_DELTA
    ]
    chosen = min(acceptable, key=lambda item: (
        len(item["columns"]), item["rmse"], item["variant"],
    ))
    policy = {
        "criterion": "fewest_features_within_rmse_tolerance",
        "max_rmse_delta_usd": MAX_RMSE_DELTA,
        "minimum_rmse": minimum,
        "selected_rmse": chosen["rmse"],
        "selected_delta_rmse": chosen["rmse"] - minimum,
        "eligible_variants": [item["variant"] for item in acceptable],
    }
    return chosen, policy


def apply_selection(benchmark, report, benchmark_sha256):
    """Associer une étude de variantes au benchmark qui la pilote.

    Parameters
    ----------
    benchmark : dict
        Comparaison des familles de modèles.
    report : dict
        Résultats de l'étude de variantes.
    benchmark_sha256 : str
        Empreinte du rapport de benchmark utilisé.

    Returns
    -------
    dict
        Rapport enrichi de la sélection déterministe.
    """
    best = benchmark_winner(benchmark)
    if (report.get("model") != best["model"]
            or report.get("iterations") != best["iterations"]
            or report.get("training_period") != TRAIN_PERIOD
            or report.get("validation_period") != VALIDATION_PERIOD
            or report.get("train_rows") != benchmark.get("train_sample")):
        raise ValueError("Étude de variantes incompatible avec le benchmark.")
    for key in ("train_available", "validation_rows"):
        if report.get(key) != benchmark.get(key):
            raise ValueError(f"Effectif incompatible : {key}")
    chosen, policy = choose_variant(report)
    return {
        **report, "benchmark_sha256": benchmark_sha256,
        "selected_variant": chosen["variant"], "selection_policy": policy,
    }


def training_choice(benchmark, report, benchmark_sha256):
    """Vérifier le choix enregistré, sans consulter de nouvelles données.

    Parameters
    ----------
    benchmark : dict
        Rapport du benchmark de janvier.
    report : dict
        Rapport de sélection finalisé.
    benchmark_sha256 : str
        Empreinte du benchmark courant.

    Returns
    -------
    tuple
        Nom du modèle, nombre d'itérations et variante sélectionnée.
    """
    expected = apply_selection(benchmark, report, benchmark_sha256)
    if any(report.get(key) != expected[key] for key in (
        "selected_variant", "selection_policy", "benchmark_sha256",
    )):
        raise ValueError("Décision absente, modifiée ou benchmark obsolète.")
    chosen, _ = choose_variant(report)
    return report["model"], report["iterations"], chosen
