"""Adapter l'insertion SQL a psql dans Docker sans fichier serveur."""

import csv
import io
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
SQL = ROOT / "spark_data_integration_exercice3" / "insertion.sql"
ZONES = ROOT / "data" / "external" / "taxi_zone_lookup.csv"
DIRECTIVE = (
    r"\copy taxi_zone_reference FROM 'data/external/taxi_zone_lookup.csv'"
    " WITH (FORMAT CSV, HEADER TRUE)"
)
INLINE = (
    r"\copy taxi_zone_reference FROM STDIN"
    " WITH (FORMAT CSV, HEADER TRUE)"
)


def render_insertion(sql_path: Path, csv_path: Path) -> str:
    """Valider le CSV puis inserer les donnees dans le flux psql."""
    sql = sql_path.read_text(encoding="utf-8")
    if sql.count(DIRECTIVE) != 1:
        raise ValueError("Directive de chargement SQL introuvable ou ambigue")
    with csv_path.open(encoding="utf-8-sig", newline="") as source:
        rows = list(csv.reader(source, strict=True))
    header = ["LocationID", "Borough", "Zone", "service_zone"]
    if not rows or rows[0] != header:
        raise ValueError("En-tete du referentiel TLC invalide")
    data = rows[1:]
    if any(len(row) != 4 for row in data):
        raise ValueError("Nombre de colonnes invalide")
    if len(data) != 265 or {int(row[0]) for row in data} != set(
        range(1, 266)
    ):
        raise ValueError("Les 265 zones TLC doivent etre presentes exactement")
    if any(not row[1].strip() or not row[2].strip() for row in data):
        raise ValueError("Zone ou district absent")
    if any("\r" in value or "\n" in value for row in data for value in row):
        raise ValueError("Retour a la ligne inattendu dans le referentiel")
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, quoting=csv.QUOTE_ALL, lineterminator="\n")
    writer.writerows(rows)
    inline = INLINE + "\n" + stream.getvalue() + "\\."
    return sql.replace(DIRECTIVE, inline, 1)


if __name__ == "__main__":
    sys.stdout.write(render_insertion(SQL, ZONES))
