"""Tester les commandes d'orchestration sans toucher aux données métier."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SOURCE = Path(__file__).resolve().parents[2]
RUN_ID = "b44d63db-ea62-4bd1-aae5-7f139ed3190f"


class StepTests(unittest.TestCase):
    """Simuler les exécutables externes et vérifier l'échec explicite."""

    def setUp(self):
        """Créer un dépôt miniature et trois commandes contrôlées."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        directories = (
            "scripts", "bin", "orchestration", "spark_data_integration",
        )
        for directory in directories:
            (self.root / directory).mkdir()
        shutil.copy(
            SOURCE / "scripts/orchestrate_month.sh", self.root / "scripts"
        )
        shutil.copy(
            SOURCE / "orchestration/verify_publication.sql",
            self.root / "orchestration",
        )
        (self.root / ".env").write_text(
            "POSTGRES_USER=test_user\nPOSTGRES_DB=test_dw\n"
        )
        self.write_script(
            "bin/sbt", 'printf "%s\\n" "$@" "$REFERENCE_DIR"\n'
        )
        self.write_script(
            "scripts/run_spark.sh",
            'printf "Spark : %s %s\\n" "$1" "$2"\n'
            'if [ "${FAIL_SPARK:-0}" = 1 ]; then exit 8; fi\n'
            'if [ "${NO_UUID:-0}" = 1 ]; then exit 0; fi\n'
            f'echo "INFO ETL run_id={RUN_ID}, statut=SUCCESS"\n'
        )
        self.write_script(
            "bin/docker", 'printf "%s\\n" "$@"\n'
            'grep -Fq "dw.agg_trip_daily"\n'
        )
        self.env = {
            **os.environ,
            "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}",
            "REFERENCE_DIR": "",
        }

    def write_script(self, relative, body):
        """Écrire un exécutable simulé."""
        path = self.root / relative
        path.write_text("#!/usr/bin/env bash\nset -e\n" + body)
        path.chmod(0o755)

    def invoke(self, *args, **env):
        """Exécuter le wrapper local avec des dépendances simulées."""
        return subprocess.run(
            ["bash", str(self.root / "scripts/orchestrate_month.sh"), *args],
            env={**self.env, **env}, capture_output=True, text=True,
            check=False,
        )

    def test_reference(self):
        """Le référentiel TLC est collecté dans le dossier du dépôt."""
        result = self.invoke("zones", "2025-01")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("run download-zones", result.stdout)
        self.assertIn(str(self.root / "data/external"), result.stdout)

    def test_direct(self):
        """Le mois est transmis comme argument unique à sbt."""
        result = self.invoke("direct", "2025-01")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("run direct 2025-01", result.stdout)

    def test_spark_success(self):
        """Le dernier message est l'UUID du run terminé."""
        result = self.invoke("spark", "2025-01")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines()[-1], RUN_ID)

    def test_spark_failure(self):
        """Un échec Spark n'est pas masqué par tee."""
        result = self.invoke("spark", "2025-01", FAIL_SPARK="1")
        self.assertNotEqual(result.returncode, 0)

    def test_spark_missing_uuid(self):
        """Un exit code nul sans audit de succès reste un échec."""
        result = self.invoke("spark", "2025-01", NO_UUID="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UUID", result.stderr)

    def test_verify(self):
        """L'UUID et le mois sont transmis à psql sans interpolation SQL."""
        result = self.invoke("verify", "2025-01", RUN_ID)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("month=2025-01-01", result.stdout)
        self.assertIn(f"run_id={RUN_ID}", result.stdout)
        self.assertIn("ON_ERROR_STOP=1", result.stdout)

    def test_invalid_args(self):
        """Rejeter les valeurs hors contrat avant tout processus externe."""
        cases = [
            ("spark", "2025-13"), ("spark", "2025-01; echo BAD"),
            ("direct", "2036-01"), ("zones", ""),
            ("verify", "2025-01", "bad"), ("direct", "2025-01", "extra"),
            ("unknown", "2025-01"),
        ]
        for args in cases:
            with self.subTest(args=args):
                result = self.invoke(*args)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, "")


if __name__ == "__main__":
    unittest.main()
