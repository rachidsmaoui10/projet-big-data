"""Évaluation exhaustive et bornée dans le temps, sans entraînement."""

import hashlib

import numpy as np
import pyarrow.dataset as ds

from data_io import period_batches, period_filter
from final_features import (
    FINAL_FEATURES, prepare_final_training, raw_columns_for,
)
from modeling import predict


def sha256_file(path):
    """Calculer une empreinte SHA-256 sans charger le fichier en mémoire.

    Parameters
    ----------
    path : pathlib.Path
        Fichier à contrôler.

    Returns
    -------
    str
        Empreinte SHA-256 hexadécimale.
    """
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def evaluate_period(dataset, model, name, month, start, end,
                    columns=FINAL_FEATURES):
    """Évaluer chaque trajet éligible d’une période par blocs.

    Parameters
    ----------
    dataset : pyarrow.dataset.Dataset
        Source RustFS.
    model : object
        Estimateur ajusté uniquement sur janvier.
    name : str
        Type de l'estimateur.
    month : str
        Mois de la partition.
    start : str
        Borne temporelle incluse.
    end : str
        Borne temporelle exclue.
    columns : list of str
        Contrat des variables de l'artefact.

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
    for raw in period_batches(
        dataset, month, start, end, feature_columns=raw_columns_for(columns),
    ):
        x, y = prepare_final_training(raw, columns)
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
            print(f"{month} : {int(totals[0]):,} trajets traités",
                  flush=True)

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

    expected = dataset.count_rows(
        filter=period_filter(month, start, end)
    )
    if not expected or int(totals[0]) != expected:
        raise ValueError("Effectif de la période vide ou incohérent.")
    result = summarize(totals)
    result["source_eligible_rows"] = dataset.count_rows(
        filter=(ds.field("source_month") == month)
        & ds.field("is_ml_eligible")
    )
    result["excluded_outside_period"] = (
        result["source_eligible_rows"] - result["rows"]
    )
    result["by_price"] = {
        key: summarize(values) for key, values in bands.items()
    }
    return result
