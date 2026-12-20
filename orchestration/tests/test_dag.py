"""Contrôler le contrat Airflow avec l'environnement Airflow réel."""

import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest

from jinja2 import Environment, StrictUndefined
import pendulum


DAG_FILE = Path(__file__).resolve().parents[1] / "dags/nyc_taxi.py"
spec = importlib.util.spec_from_file_location("nyc_taxi", DAG_FILE)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class DagTests(unittest.TestCase):
    """Vérifier le graphe, la concurrence et le mois source déterministe."""

    def render(self, run_type, month=None, interval_end=None):
        """Restituer le mois rendu dans l'environnement des tâches."""
        return Environment(undefined=StrictUndefined).from_string(
            module.MONTH
        ).render(
            params={"month": month},
            dag_run=SimpleNamespace(run_type=run_type),
            data_interval_end=interval_end,
        )

    def test_dependencies(self):
        """La vérification dépend de la publication Spark."""
        chain = [
            "download_zones", "direct_month", "spark_run",
            "verify_olap_publication",
        ]
        self.assertEqual(set(module.dag.task_ids), set(chain))
        for index, name in enumerate(chain):
            task = module.dag.get_task(name)
            self.assertEqual(
                task.upstream_task_ids, set(chain[index - 1:index])
                if index else set(),
            )
        self.assertTrue(module.dag.get_task("spark_run").do_xcom_push)
        self.assertFalse(module.dag.get_task("direct_month").do_xcom_push)

    def test_schedule(self):
        """Le calendrier est mensuel et les runs sont sérialisés."""
        self.assertEqual(module.dag.timetable.summary, "0 6 15 * *")
        self.assertFalse(module.dag.catchup)
        self.assertEqual(module.dag.max_active_runs, 1)
        self.assertEqual(module.dag.max_active_tasks, 1)

    def test_scheduled_month(self):
        """Respecter le délai de publication et le passage d'année."""
        cases = [(2025, 4, "2025-01"), (2026, 1, "2025-10")]
        for year, month, expected in cases:
            with self.subTest(month=month):
                end = pendulum.datetime(year, month, 15, 6, tz="UTC")
                self.assertEqual(
                    self.render("scheduled", interval_end=end), expected,
                )

    def test_manual_month(self):
        """Un run manuel nécessite un mois explicitement fourni."""
        end = pendulum.datetime(2025, 4, 15, 6, tz="UTC")
        self.assertEqual(
            self.render("manual", "2025-02", end), "2025-02",
        )
        self.assertEqual(self.render("manual", interval_end=end), "")


if __name__ == "__main__":
    unittest.main()
