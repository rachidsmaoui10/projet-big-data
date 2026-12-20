"""Tests du chargement client du referentiel."""

import csv
import tempfile
import unittest
from pathlib import Path

from scripts.render_warehouse_insertion import DIRECTIVE, render_insertion


class RenderInsertionTests(unittest.TestCase):
    """Tester la validation et la generation du flux psql."""

    def setUp(self):
        """Creer une fixture independante du vrai referentiel."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.sql = self.root / "insertion.sql"
        self.csv = self.root / "zones.csv"
        self.sql.write_text("BEGIN;\n" + DIRECTIVE + "\nCOMMIT;\n")
        self.rows = [
            [str(i), "Test borough", 'Zone, "citee"', "Test service"]
            for i in range(1, 266)
        ]

    def write_csv(self, rows, header=None):
        """Ecrire le CSV de test."""
        if header is None:
            header = ["LocationID", "Borough", "Zone", "service_zone"]
        with self.csv.open("w", newline="", encoding="utf-8") as file:
            csv.writer(file).writerows([header, *rows])

    def test_valid(self):
        """Le flux SQL contient les 265 lignes et la fin COPY correcte."""
        self.write_csv(self.rows)
        result = render_insertion(self.sql, self.csv)
        self.assertIn(r"\copy taxi_zone_reference FROM STDIN", result)
        self.assertIn('"1","Test borough","Zone, ""citee"""', result)
        self.assertIn('"265","Test borough"', result)
        self.assertTrue(result.endswith("\\.\nCOMMIT;\n"))
        self.assertNotIn(DIRECTIVE, result)

    def test_duplicate(self):
        """Le remplacement d'une zone par un doublon est refuse."""
        self.write_csv(self.rows[:-1] + [self.rows[0]])
        with self.assertRaises(ValueError):
            render_insertion(self.sql, self.csv)

    def test_header(self):
        """L'en-tete inattendu est refuse."""
        self.write_csv(self.rows, ["bad", "Borough", "Zone", "service_zone"])
        with self.assertRaises(ValueError):
            render_insertion(self.sql, self.csv)

    def test_missing_zone(self):
        """Le referentiel incomplet est refuse."""
        self.write_csv(self.rows[:-1])
        with self.assertRaises(ValueError):
            render_insertion(self.sql, self.csv)
