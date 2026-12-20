"""Reconstituer le montant TLC d'une course terminée, sans devis."""

import argparse
from pathlib import Path

import joblib
import pandas as pd

from final_features import (
    FINAL_FEATURES, prepare_final_features, validate_columns,
)
from modeling import predict

DEFAULT_MODEL = (
    Path(__file__).resolve().parent / "models" / "taxi_price.joblib"
)


def prepare_request(pickup_datetime, distance, duration,
                    pickup_zone, dropoff_zone, rate_code=None,
                    passenger_count=None, columns=FINAL_FEATURES):
    """Valider les caractéristiques de la demande d'inférence.

    Parameters
    ----------
    pickup_datetime : str
        Date et heure locales de départ à New York au format ISO.
    distance : float
        Distance réelle en miles, strictement positive.
    duration : int
        Durée réelle en secondes, entre 1 et 86400.
    pickup_zone : int
        Identifiant TLC de départ.
    dropoff_zone : int
        Identifiant TLC d'arrivée.
    rate_code : int or None, default=None
        Code tarifaire final, ou absence réelle (ex. Flex Fare).
    passenger_count : int or None, default=None
        Nombre de passagers ou absence réelle.
    columns : list of str
        Contrat de variables de l'artefact.

    Returns
    -------
    pandas.DataFrame
        Variables d'inférence validées dans l'ordre attendu.
    """
    raw = pd.DataFrame([{
        "tpep_pickup_datetime": pickup_datetime,
        "trip_distance": distance,
        "duration_seconds": duration,
        "PULocationID": pickup_zone,
        "DOLocationID": dropoff_zone,
        "RatecodeID": rate_code,
        "passenger_count": passenger_count,
    }])
    return prepare_final_features(raw, columns)


def estimate(artifact, features):
    """Reconstituer un montant avec un modèle local de confiance.

    Parameters
    ----------
    artifact : dict
        Estimation sauvegardée par train.py.
    features : pandas.DataFrame
        Caractéristiques validées par prepare_request.

    Returns
    -------
    float
        Montant reconstitué en dollars.
    """
    columns = validate_columns(artifact["features"])
    if list(features.columns) != columns:
        raise ValueError("Contrat de variables incompatible avec le modèle.")
    return float(predict(
        artifact["estimator"], artifact["model_name"], features
    )[0])


def main():
    """Lire les paramètres et afficher le montant reconstitué."""
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="Montant enregistré, hors pourboires en espèces.",
    )
    parser.add_argument("--pickup-datetime", required=True)
    parser.add_argument(
        "--distance", type=float, required=True, help="Distance réelle (mi)"
    )
    parser.add_argument(
        "--duration", type=int, required=True, help="Durée réelle (s)"
    )
    parser.add_argument("--pickup-zone", type=int, required=True)
    parser.add_argument("--dropoff-zone", type=int, required=True)
    parser.add_argument("--rate-code", type=int, help="Code tarifaire final")
    parser.add_argument("--passenger-count", type=int)
    parser.add_argument("--model-file", type=Path, default=DEFAULT_MODEL)
    args = parser.parse_args()
    try:
        artifact = joblib.load(args.model_file)
        features = prepare_request(
            args.pickup_datetime, args.distance, args.duration,
            args.pickup_zone, args.dropoff_zone,
            args.rate_code, args.passenger_count, artifact["features"],
        )
        value = estimate(artifact, features)
    except (ValueError, FileNotFoundError) as error:
        parser.error(str(error))
    print(f"Montant reconstitué : {value:.2f} USD")


if __name__ == "__main__":
    main()
