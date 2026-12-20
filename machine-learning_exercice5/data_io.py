"""Lecture des Parquet traités dans RustFS avec sélection des colonnes."""

from datetime import datetime
import os
from urllib.parse import urlsplit

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as fs

from features import RAW_COLUMNS, TARGET

SEED = 42
TRAIN_START = "2025-01-01"
VALIDATION_START = "2025-01-25"
TRAIN_END = "2025-02-01"
FEB_VALIDATION_END = "2025-03-01"
FINAL_TEST_END = "2025-04-01"


def open_dataset():
    """Ouvrir les données nettoyées du Datalake en lecture seule.

    Returns
    -------
    pyarrow.dataset.Dataset
        Dataset partitionné par mois source.
    """
    endpoint = urlsplit(os.environ["S3_ENDPOINT"])
    s3 = fs.S3FileSystem(
        access_key=os.environ["RUSTFS_ACCESS_KEY"],
        secret_key=os.environ["RUSTFS_SECRET_KEY"],
        endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,
        region="us-east-1",
    )
    return ds.dataset(
        os.environ["S3_BUCKET"] + "/nyc_processed",
        filesystem=s3,
        format="parquet",
        partitioning="hive",
    )


def period_filter(month, start, end):
    """Combiner le mois source, les dates réelles et l'éligibilité.

    Parameters
    ----------
    month : str
        Mois de la partition, au format AAAA-MM.
    start : str
        Début inclus de la période.
    end : str
        Fin exclue de la période.

    Returns
    -------
    pyarrow.dataset.Expression
        Expression de filtrage temporel sans recouvrement.
    """
    pickup = ds.field("tpep_pickup_datetime")
    first = pa.scalar(datetime.fromisoformat(start), type=pa.timestamp("us"))
    last = pa.scalar(datetime.fromisoformat(end), type=pa.timestamp("us"))
    return (
        (ds.field("source_month") == month)
        & ds.field("is_ml_eligible")
        & (pickup >= first)
        & (pickup < last)
    )


def load_period(dataset, month, start, end, limit=None,
                feature_columns=RAW_COLUMNS):
    """Lire les colonnes utiles et prélever un échantillon reproductible.

    Parameters
    ----------
    dataset : pyarrow.dataset.Dataset
        Données RustFS.
    month : str
        Partition mensuelle.
    start : str
        Début inclus.
    end : str
        Fin exclue.
    limit : int or None, default=None
        Nombre maximal de lignes, par échantillonnage uniforme.
    feature_columns : tuple of str, default=RAW_COLUMNS
        Colonnes réellement nécessaires au modèle.

    Returns
    -------
    tuple
        DataFrame sélectionné et effectif complet avant échantillonnage.
    """
    table = dataset.to_table(
        filter=period_filter(month, start, end),
        columns=[*feature_columns, TARGET],
    )
    count = table.num_rows
    if count == 0:
        raise ValueError(f"Période vide : {start} à {end}")
    if limit is not None and count > limit:
        rng = np.random.default_rng(SEED)
        indices = np.sort(rng.choice(count, size=limit, replace=False))
        table = table.take(pa.array(indices))
    return table.to_pandas(), count


def period_batches(dataset, month, start, end, batch_size=100_000,
                   feature_columns=RAW_COLUMNS):
    """Parcourir exhaustivement une période par blocs.

    Parameters
    ----------
    dataset : pyarrow.dataset.Dataset
        Données RustFS.
    month : str
        Mois de la partition.
    start : str
        Date de départ incluse.
    end : str
        Date de départ exclue.
    batch_size : int, default=100000
        Nombre maximal de lignes par bloc.
    feature_columns : tuple of str, default=RAW_COLUMNS
        Colonnes réellement nécessaires au modèle.

    Yields
    ------
    pandas.DataFrame
        Bloc de la période, sans échantillonnage.
    """
    scanner = dataset.scanner(
        filter=period_filter(month, start, end),
        columns=[*feature_columns, TARGET],
        batch_size=batch_size,
    )
    for batch in scanner.to_batches():
        if batch.num_rows:
            yield batch.to_pandas()
