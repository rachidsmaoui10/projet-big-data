"""Publication, vérification et récupération de versions ML dans RustFS."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from selection import training_choice

ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "machine-learning_exercice5" / "models" / "taxi_price.joblib"
SOURCES = {
    "taxi_price.joblib": MODEL,
    "metrics.json": ROOT / "reports" / "ml_final_metrics.json",
    "validation_metrics.json": ROOT / "reports" / "ml_validation_metrics.json",
    "benchmark.json": ROOT / "reports" / "ml_benchmark.json",
    "feature_selection.json": ROOT / "reports" / "ml_feature_selection.json",
}
PREFIX = "models/taxi_price"
MANIFEST = "manifest.json"
MAX_BYTES = 64 * 1024 * 1024


def digest(body):
    """Calculer la SHA-256 hexadécimale d'un contenu binaire.

    Parameters
    ----------
    body : bytes
        Contenu exact de l'objet.

    Returns
    -------
    str
        Empreinte hexadécimale.
    """
    return hashlib.sha256(body).hexdigest()


def json_bytes(value):
    """Sérialiser de façon déterministe un manifeste JSON.

    Parameters
    ----------
    value : dict
        Métadonnées de la version.

    Returns
    -------
    bytes
        JSON UTF-8 stable.
    """
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def version_prefix(version):
    """Construire le préfixe d'une version validée.

    Parameters
    ----------
    version : str
        Identifiant de forme v1, v2, etc.

    Returns
    -------
    str
        Préfixe S3 de la version.
    """
    if not re.fullmatch(r"v[1-9][0-9]*", version):
        raise ValueError("Version attendue : v1, v2, ...")
    return f"{PREFIX}/{version}/"


def build_manifest(version, files, expected_sha256):
    """Vérifier la cohérence du modèle et de ses preuves expérimentales.

    Parameters
    ----------
    version : str
        Version logique à publier.
    files : dict of str to bytes
        Modèle et rapports exacts, sans désérialisation joblib.
    expected_sha256 : str
        Empreinte de confiance du modèle validé.

    Returns
    -------
    dict
        Manifeste déterministe décrivant tous les objets.
    """
    version_prefix(version)
    if set(files) != set(SOURCES):
        raise ValueError("Ensemble des fichiers de version incomplet.")
    if any(not body or len(body) > MAX_BYTES for body in files.values()):
        raise ValueError("Taille de fichier non prise en charge.")
    model_sha = digest(files["taxi_price.joblib"])
    if model_sha != expected_sha256:
        raise ValueError("Empreinte du modèle différente de la référence.")
    metrics = json.loads(files["metrics.json"])
    validation = json.loads(files["validation_metrics.json"])
    benchmark = json.loads(files["benchmark.json"])
    selection = json.loads(files["feature_selection.json"])
    benchmark_sha = digest(files["benchmark.json"])
    selection_sha = digest(files["feature_selection.json"])
    name, iterations, chosen = training_choice(
        benchmark, selection, benchmark_sha,
    )
    contract = {
        "model": name, "features": chosen["columns"],
        "feature_set": chosen["variant"], "iterations": iterations,
        "selection_validation_rmse": chosen["rmse"],
        "target": "total_amount",
        "training_period": ["2025-01-01", "2025-02-01"],
        "validation_period": ["2025-02-01", "2025-03-01"],
        "artifact_sha256": model_sha,
        "artifact_bytes": len(files["taxi_price.joblib"]),
    }
    for report in (metrics, validation):
        for key, value in contract.items():
            if report.get(key) != value:
                raise ValueError(f"Rapport incompatible : {key}")
        for key, value in (
            ("benchmark_sha256", benchmark_sha),
            ("feature_selection_sha256", selection_sha),
        ):
            if key in report and report[key] != value:
                raise ValueError(f"Rapport de sélection incompatible : {key}")
    if (metrics.get("role") != "temporal_holdout"
            or validation.get("role") != "temporal_validation"
            or metrics.get("testing_period")
            != ["2025-03-01", "2025-04-01"]):
        raise ValueError("Protocole temporel incompatible.")
    if (not math.isfinite(metrics["rmse"]) or metrics["rmse"] < 0
            or metrics["rmse"] >= 10
            or metrics.get("rmse_below_10") is not True
            or metrics["rows"] <= 0):
        raise ValueError("Le test final ne satisfait pas le seuil demandé.")
    for key in ("rows", "rmse", "mae", "bias", "by_price"):
        if metrics["temporal_validation"][key] != validation[key]:
            raise ValueError(f"Validation temporelle incohérente : {key}")
    return {
        "schema_version": 1,
        "version": version,
        "contract": contract,
        "test_rmse_usd": metrics["rmse"],
        "test_rows": metrics["rows"],
        "files": {
            name: {"sha256": digest(body), "bytes": len(body)}
            for name, body in sorted(files.items())
        },
    }


def create_client():
    """Construire le client S3 depuis les variables d'environnement.

    Returns
    -------
    tuple
        Client S3 et bucket de destination.
    """
    client = boto3.client(
        "s3", endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"mode": "standard", "max_attempts": 3},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    return client, os.environ["S3_BUCKET"]


class ModelRegistry:
    """Registre S3 à écriture conditionnelle, sans écrasement de version."""

    def __init__(self, client, bucket):
        """Conserver le client S3 et le bucket configurés.

        Parameters
        ----------
        client : object
            Client S3 compatible.
        bucket : str
            Bucket du Data Lake.
        """
        self.client = client
        self.bucket = bucket

    def read(self, key):
        """Lire un objet entier ou retourner None si la clé est absente.

        Parameters
        ----------
        key : str
            Clé de l'objet distant.

        Returns
        -------
        bytes or None
            Contenu exact, ou absence confirmée.
        """
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as error:
            if error.response["Error"]["Code"] in ("NoSuchKey", "NotFound",
                                                   "404"):
                return None
            raise
        stream = response["Body"]
        try:
            if response["ContentLength"] > MAX_BYTES:
                raise ValueError("Objet distant trop volumineux.")
            body = stream.read(MAX_BYTES + 1)
            if len(body) != response["ContentLength"]:
                raise ValueError("Lecture distante incomplète.")
            return body
        finally:
            stream.close()

    def create(self, key, body):
        """Créer un objet uniquement si la clé n'existe pas déjà.

        Parameters
        ----------
        key : str
            Clé de destination.
        body : bytes
            Contenu à écrire.

        Returns
        -------
        dict
            Réponse de l'API S3.
        """
        return self.client.put_object(
            Bucket=self.bucket, Key=key, Body=body, IfNoneMatch="*",
            ContentType=("application/json" if key.endswith(".json")
                         else "application/octet-stream"),
            Metadata={"sha256": digest(body)},
        )

    def check_conditionals(self):
        """Tester If-None-Match sur une clé temporaire isolée.

        Refuse la publication si le serveur accepte un deuxième PUT.
        """
        key = f"{PREFIX}/_probes/{uuid4().hex}"
        self.create(key, b"first")
        try:
            try:
                self.create(key, b"second")
            except ClientError as error:
                if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
            else:
                raise RuntimeError("Écriture conditionnelle non respectée.")
            if self.read(key) != b"first":
                raise RuntimeError("Le premier objet a été modifié.")
        finally:
            self.client.delete_object(Bucket=self.bucket, Key=key)

    def ensure(self, key, body):
        """Créer si absent et vérifier les octets, même après un conflit.

        Parameters
        ----------
        key : str
            Clé de destination.
        body : bytes
            Contenu attendu.
        """
        existing = self.read(key)
        if existing is None:
            try:
                self.create(key, body)
            except ClientError as error:
                status = error.response["ResponseMetadata"]["HTTPStatusCode"]
                if status not in (409, 412):
                    raise
        if self.read(key) != body:
            raise ValueError(f"Objet différent, écrasement refusé : {key}")

    def publish(self, version, files, expected_sha256):
        """Publier les fichiers vérifiés, puis le manifeste en dernier.

        Parameters
        ----------
        version : str
            Version immuable, nommée v1, v2, etc.
        files : dict of str to bytes
            Modèle et rapports expérimentaux.
        expected_sha256 : str
            Empreinte attendue de l'artefact.

        Returns
        -------
        dict
            Manifeste de la version publiée et contrôlée.
        """
        prefix = version_prefix(version)
        manifest = build_manifest(version, files, expected_sha256)
        marker = json_bytes(manifest)
        existing = self.read(prefix + MANIFEST)
        if existing is not None:
            if existing != marker:
                raise ValueError("Version déjà publiée avec un autre contenu.")
            self.verify(version, expected_sha256)
            return manifest
        # Précontrôle : aucun fichier existant différent n'est toléré.
        for name, body in files.items():
            existing = self.read(prefix + name)
            if existing is not None and existing != body:
                raise ValueError(f"Version partielle incompatible : {name}")
        self.check_conditionals()
        for name, body in files.items():
            self.ensure(prefix + name, body)
        # Le marqueur d'une version prête n'est créé qu'après les fichiers.
        self.ensure(prefix + MANIFEST, marker)
        self.verify(version, expected_sha256)
        return manifest

    def verify(self, version, expected_sha256):
        """Lire et contrôler chaque objet d'une version publiée.

        Parameters
        ----------
        version : str
            Version logique à contrôler.
        expected_sha256 : str
            Empreinte de confiance attendue.

        Returns
        -------
        tuple
            Manifeste et contenus exacts de tous les fichiers.
        """
        prefix = version_prefix(version)
        raw = self.read(prefix + MANIFEST)
        if raw is None:
            raise ValueError("Version non publiée : manifeste absent.")
        manifest = json.loads(raw)
        if (manifest.get("version") != version
                or manifest.get("schema_version") != 1
                or set(manifest.get("files", {})) != set(SOURCES)):
            raise ValueError("Manifeste incompatible.")
        files = {}
        for name, record in manifest["files"].items():
            body = self.read(prefix + name)
            if (body is None or len(body) != record["bytes"]
                    or digest(body) != record["sha256"]):
                raise ValueError(f"Intégrité distante invalide : {name}")
            files[name] = body
        regenerated = build_manifest(version, files, expected_sha256)
        if manifest != regenerated:
            raise ValueError("Métadonnées du manifeste incohérentes.")
        return manifest, {**files, MANIFEST: raw}

    def download(self, version, expected_sha256, output):
        """Restaurer une version vérifiée dans un nouveau dossier local.

        Parameters
        ----------
        version : str
            Version logique à restaurer.
        expected_sha256 : str
            Empreinte de confiance du modèle.
        output : pathlib.Path
            Nouveau dossier de destination.

        Returns
        -------
        dict
            Manifeste de la version restaurée.
        """
        manifest, files = self.verify(version, expected_sha256)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.mkdir(exist_ok=False)
        for name, body in files.items():
            with (output / name).open("xb") as stream:
                stream.write(body)
            if digest((output / name).read_bytes()) != digest(body):
                raise ValueError(f"Intégrité locale invalide : {name}")
        return manifest


def main():
    """Publier, vérifier ou restaurer une version explicitement choisie."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("publish", "verify", "download"))
    parser.add_argument("--version", required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    version_prefix(args.version)
    if not re.fullmatch(r"[a-f0-9]{64}", args.expected_sha256):
        parser.error("Une empreinte SHA-256 hexadécimale est obligatoire.")
    if (args.action == "download") != (args.output is not None):
        parser.error("--output est obligatoire uniquement pour download.")
    client, bucket = create_client()
    registry = ModelRegistry(client, bucket)
    try:
        if args.action == "publish":
            files = {name: path.read_bytes() for name, path in SOURCES.items()}
            manifest = registry.publish(
                args.version, files, args.expected_sha256,
            )
        elif args.action == "download":
            manifest = registry.download(
                args.version, args.expected_sha256, args.output,
            )
        else:
            manifest, _ = registry.verify(args.version, args.expected_sha256)
    except (ValueError, RuntimeError, OSError, ClientError) as error:
        parser.error(str(error))
    print(json.dumps(manifest, indent=2), flush=True)
    print(f"Version vérifiée : s3://{bucket}/{version_prefix(args.version)}",
          flush=True)


if __name__ == "__main__":
    main()
