"""Tester le protocole de publication avec un stockage S3 contrôlé."""

from io import BytesIO
import json

from botocore.exceptions import ClientError
import pytest

from model_registry import (
    MANIFEST, ModelRegistry, build_manifest, digest, json_bytes,
    version_prefix,
)
from selection import apply_selection
from test_selection import sample_reports


class MemoryS3:
    """Simuler les objets et les conflits d'écriture conditionnelle."""

    def __init__(self):
        """Créer un stockage vide et une trace des PUT."""
        self.objects = {}
        self.puts = []
        self.ignore_condition = False

    def get_object(self, Bucket, Key):
        """Retourner les octets et la taille comme l'API S3."""
        if Key not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"},
                 "ResponseMetadata": {"HTTPStatusCode": 404}}, "GetObject"
            )
        body = self.objects[Key]
        return {"ContentLength": len(body), "Body": BytesIO(body)}

    def put_object(self, Bucket, Key, Body, IfNoneMatch, **kwargs):
        """Refuser la modification d'une clé existante."""
        assert IfNoneMatch == "*"
        if Key in self.objects and not self.ignore_condition:
            raise ClientError(
                {"Error": {"Code": "PreconditionFailed"},
                 "ResponseMetadata": {"HTTPStatusCode": 412}}, "PutObject"
            )
        self.objects[Key] = Body
        self.puts.append(Key)
        return {}

    def delete_object(self, Bucket, Key):
        """Supprimer uniquement une clé temporaire du test de capacité."""
        assert "/_probes/" in Key
        del self.objects[Key]


def sample_bundle():
    """Construire un modèle fictif et ses rapports cohérents."""
    model = b"synthetic model, not executable"
    sha = digest(model)
    benchmark, report = sample_reports()
    benchmark_body = json_bytes(benchmark)
    selected = apply_selection(benchmark, report, digest(benchmark_body))
    chosen = next(v for v in selected["variants"]
                  if v["variant"] == selected["selected_variant"])
    validation = {
        "model": "lightgbm", "features": chosen["columns"],
        "feature_set": chosen["variant"], "iterations": 4,
        "selection_validation_rmse": chosen["rmse"],
        "target": "total_amount",
        "training_period": ["2025-01-01", "2025-02-01"],
        "validation_period": ["2025-02-01", "2025-03-01"],
        "artifact_sha256": sha, "artifact_bytes": len(model),
        "role": "temporal_validation", "rmse": 5.2, "mae": 3.1,
        "bias": -0.1, "rows": 200, "by_price": {},
    }
    metrics = dict(
        validation, role="temporal_holdout",
        testing_period=["2025-03-01", "2025-04-01"],
        rmse=5.8, rmse_below_10=True, rows=220,
        temporal_validation=validation,
    )
    files = {
        "taxi_price.joblib": model,
        "metrics.json": json_bytes(metrics),
        "validation_metrics.json": json_bytes(validation),
        "benchmark.json": benchmark_body,
        "feature_selection.json": json_bytes(selected),
    }
    return files, sha


def test_publish_verify_and_idempotence():
    """Publier en dernier le manifeste et ne rien réécrire en réexécution."""
    files, sha = sample_bundle()
    client = MemoryS3()
    registry = ModelRegistry(client, "test")
    manifest = registry.publish("v1", files, sha)
    assert client.puts[-1] == version_prefix("v1") + MANIFEST
    assert len(client.objects) == len(files) + 1
    assert registry.verify("v1", sha)[0] == manifest
    puts = list(client.puts)
    assert registry.publish("v1", files, sha) == manifest
    assert client.puts == puts


def test_existing_version_conflict():
    """Refuser un nouveau contenu avant toute écriture dans une version."""
    files, sha = sample_bundle()
    client = MemoryS3()
    registry = ModelRegistry(client, "test")
    registry.publish("v1", files, sha)
    metrics = json.loads(files["metrics.json"])
    metrics["rmse"] = 6.0
    files["metrics.json"] = json_bytes(metrics)
    before = dict(client.objects)
    with pytest.raises(ValueError, match="déjà publiée"):
        registry.publish("v1", files, sha)
    assert client.objects == before


def test_partial_version_recovery():
    """Reprendre une publication partielle identique sans écraser d'objet."""
    files, sha = sample_bundle()
    client = MemoryS3()
    registry = ModelRegistry(client, "test")
    key = version_prefix("v1") + "taxi_price.joblib"
    client.objects[key] = files["taxi_price.joblib"]
    with pytest.raises(ValueError, match="manifeste absent"):
        registry.verify("v1", sha)
    registry.publish("v1", files, sha)
    assert key not in client.puts
    assert registry.verify("v1", sha)[1]["taxi_price.joblib"] == files[
        "taxi_price.joblib"
    ]


def test_partial_conflict():
    """Refuser une version partielle qui contient un fichier différent."""
    files, sha = sample_bundle()
    client = MemoryS3()
    registry = ModelRegistry(client, "test")
    key = version_prefix("v1") + "taxi_price.joblib"
    client.objects[key] = b"different"
    with pytest.raises(ValueError, match="partielle incompatible"):
        registry.publish("v1", files, sha)
    assert not client.puts


def test_conditional_unsupported():
    """Ne pas publier si le serveur ignore la précondition d'écriture."""
    files, sha = sample_bundle()
    client = MemoryS3()
    client.ignore_condition = True
    registry = ModelRegistry(client, "test")
    with pytest.raises(RuntimeError, match="conditionnelle"):
        registry.publish("v1", files, sha)
    assert not client.objects


def test_corrupt_remote():
    """Détecter un objet distant modifié, même si le manifeste existe."""
    files, sha = sample_bundle()
    client = MemoryS3()
    registry = ModelRegistry(client, "test")
    registry.publish("v1", files, sha)
    client.objects[version_prefix("v1") + "metrics.json"] = b"corrupt"
    with pytest.raises(ValueError, match="Intégrité distante"):
        registry.verify("v1", sha)


def test_wrong_model_digest():
    """Interdire la publication d'un modèle différent de l'empreinte figée."""
    files, sha = sample_bundle()
    files["taxi_price.joblib"] = b"changed"
    with pytest.raises(ValueError, match="Empreinte"):
        build_manifest("v1", files, sha)


def test_incompatible_report():
    """Refuser un rapport qui ne correspond pas au modèle choisi."""
    files, sha = sample_bundle()
    metrics = json.loads(files["metrics.json"])
    metrics["iterations"] = 5
    files["metrics.json"] = json_bytes(metrics)
    with pytest.raises(ValueError, match="iterations"):
        build_manifest("v1", files, sha)


def test_download_no_overwrite(tmp_path):
    """Restaurer les octets vérifiés sans remplacer un dossier existant."""
    files, sha = sample_bundle()
    registry = ModelRegistry(MemoryS3(), "test")
    registry.publish("v1", files, sha)
    output = tmp_path / "restored"
    registry.download("v1", sha, output)
    assert (output / "taxi_price.joblib").read_bytes() == files[
        "taxi_price.joblib"
    ]
    with pytest.raises(FileExistsError):
        registry.download("v1", sha, output)


@pytest.mark.parametrize("version", ["../v1", "latest", "v0"])
def test_invalid_version(version):
    """Rejeter les chemins ou alias non versionnés."""
    with pytest.raises(ValueError, match="Version attendue"):
        version_prefix(version)
