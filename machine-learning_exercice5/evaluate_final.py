"""Tester en mars un artefact déjà ajusté et validé, sans réentraînement."""

import argparse
import json
import math
from pathlib import Path
import time

import joblib

from data_io import (
    TRAIN_START, TRAIN_END, FEB_VALIDATION_END, FINAL_TEST_END, open_dataset,
)
from evaluation import evaluate_period, sha256_file
from final_features import validate_columns
from modeling import MODELS

ROOT = Path(__file__).resolve().parents[1]
ARTIFACT = Path(__file__).resolve().parent / "models" / "taxi_price.joblib"
VALIDATION = ROOT / "reports" / "ml_validation_metrics.json"
REPORT = ROOT / "reports" / "ml_final_metrics.json"


def load_reference(path, expected_report_sha256=None):
    """Lire le rapport temporel et normaliser l'ancien format de février.

    Parameters
    ----------
    path : pathlib.Path
        Rapport de validation ou sauvegarde historique.
    expected_report_sha256 : str or None
        Empreinte de la sauvegarde, obligatoire pour le format historique.

    Returns
    -------
    dict
        Métadonnées de validation de février.
    """
    if expected_report_sha256:
        if sha256_file(path) != expected_report_sha256:
            raise ValueError("Empreinte du rapport de validation différente.")
    report = json.loads(path.read_text())
    if report.get("training_period") != [TRAIN_START, TRAIN_END]:
        raise ValueError("L'entraînement doit être limité à janvier.")
    if "testing_period" in report:
        if not expected_report_sha256:
            raise ValueError("Empreinte du rapport historique obligatoire.")
        report["validation_period"] = report.pop("testing_period")
        report["validation_seconds"] = report.pop("testing_seconds")
        report["selection_validation_rmse"] = report.pop("validation_rmse")
        report.pop("test_note", None)
        report["role"] = "temporal_validation"
    if (report.get("validation_period") != [TRAIN_END, FEB_VALIDATION_END]
            or report.get("role") != "temporal_validation"):
        raise ValueError("La validation temporelle doit être février.")
    return report


def load_frozen(path, report, expected_sha256=None):
    """Vérifier l'empreinte et le contrat avant ouverture du modèle.

    Parameters
    ----------
    path : pathlib.Path
        Artefact local de confiance.
    report : dict
        Métadonnées de validation de février.
    expected_sha256 : str or None
        Empreinte du modèle figé, obligatoire pour le rapport historique.

    Returns
    -------
    tuple
        Artefact chargé et empreinte vérifiée.
    """
    recorded = report.get("artifact_sha256")
    expected = expected_sha256 or recorded
    if not expected or (recorded and expected != recorded):
        raise ValueError("Empreinte du modèle figé absente ou incohérente.")
    actual = sha256_file(path)
    if actual != expected:
        raise ValueError("Le modèle a changé : évaluation refusée.")
    artifact = joblib.load(path)
    columns = validate_columns(artifact.get("features"))
    if (artifact.get("model_name") not in MODELS
            or artifact.get("model_name") != report.get("model")
            or report.get("features") != columns
            or artifact.get("feature_set") != report.get("feature_set")
            or report.get("target") != "total_amount"
            or "estimator" not in artifact):
        raise ValueError("Contrat du modèle figé incompatible.")
    return artifact, actual


def confirm_validation(reference, actual):
    """Vérifier que février reproduit les métriques avant le test de mars.

    Parameters
    ----------
    reference : dict
        Métriques enregistrées.
    actual : dict
        Métriques recalculées avec l'artefact figé.

    Raises
    ------
    ValueError
        Effectif ou métrique non reproductible.
    """
    pairs = [(reference, actual)]
    if reference["by_price"].keys() != actual["by_price"].keys():
        raise ValueError("Ventilation des prix incohérente.")
    pairs.extend((reference["by_price"][key], values)
                 for key, values in actual["by_price"].items())
    for old, new in pairs:
        if old["rows"] != new["rows"]:
            raise ValueError("L'effectif de février a changé.")
        if new["rows"]:
            for key in ("rmse", "mae", "bias"):
                if not math.isclose(old[key], new[key],
                                    rel_tol=1e-8, abs_tol=1e-8):
                    raise ValueError(f"Métrique de février différente : {key}")


def main():
    """Valider le modèle figé sur février puis tester mars."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-file", type=Path, default=ARTIFACT)
    parser.add_argument("--validation-report", type=Path, default=VALIDATION)
    parser.add_argument("--expected-sha256")
    parser.add_argument("--validation-report-sha256")
    args = parser.parse_args()

    reference = load_reference(
        args.validation_report, args.validation_report_sha256,
    )
    artifact, digest = load_frozen(
        args.model_file, reference, args.expected_sha256,
    )
    model = artifact["estimator"]
    name = artifact["model_name"]
    print(f"Modèle figé : {name} | SHA-256 : {digest}", flush=True)

    dataset = open_dataset()
    print("Contrôle de la validation de février", flush=True)
    start = time.perf_counter()
    february = evaluate_period(
        dataset, model, name, "2025-02", TRAIN_END, FEB_VALIDATION_END,
        columns=artifact["features"],
    )
    confirm_validation(reference, february)
    print(f"Février reproduit : RMSE {february['rmse']:.6f}", flush=True)
    reference.update(february, artifact_sha256=digest,
                     validation_seconds=time.perf_counter() - start)
    if args.validation_report_sha256:
        reference["original_validation_report_sha256"] = (
            args.validation_report_sha256
        )

    print("Test final de mars (sans entraînement)", flush=True)
    start = time.perf_counter()
    march = evaluate_period(
        dataset, model, name, "2025-03", FEB_VALIDATION_END, FINAL_TEST_END,
        columns=artifact["features"],
    )
    if sha256_file(args.model_file) != digest:
        raise ValueError("Empreinte du modèle modifiée pendant le test.")
    result = {
        **reference, **march,
        "role": "temporal_holdout",
        "testing_period": [FEB_VALIDATION_END, FINAL_TEST_END],
        "temporal_validation": february,
        "testing_seconds": time.perf_counter() - start,
        "rmse_below_10": bool(march["rmse"] < 10),
        "test_note": (
            "Mars réservé à l'évaluation finale du modèle figé. "
            "Ne pas utiliser ces résultats pour régler le modèle."
        ),
    }
    VALIDATION.parent.mkdir(parents=True, exist_ok=True)
    VALIDATION.write_text(json.dumps(reference, indent=2) + "\n")
    REPORT.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2), flush=True)
    print(f"Validation : {VALIDATION}\nTest final : {REPORT}", flush=True)


if __name__ == "__main__":
    main()
