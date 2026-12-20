"""Comparer le dashboard precalcule a la requete historique sur les faits."""

import json
from pathlib import Path
from statistics import median
from time import perf_counter

import pandas as pd

from data_access import load_dashboard, load_options, verify_aggregates


FLOAT_COLUMNS = [
    "miles", "avg_tip_pct", "avg_passengers",
]
KEY_COLUMNS = [
    "section", "source_month", "pickup_date", "pickup_hour", "departure",
    "arrival", "payment", "rate", "pickup_zone_id", "pickup_zone", "airport",
]


def compare(reference, aggregate):
    """Comparer les résultats sur faits et agrégats.

    Parameters
    ----------
    reference, aggregate : pandas.DataFrame
        Résultats obtenus au même périmètre sur les faits et les agrégats.

    Raises
    ------
    AssertionError
        Écart sur une colonne exacte ou sur un flottant au-delà de la
        tolérance numérique.
    """
    exact = [column for column in reference if column not in FLOAT_COLUMNS]
    order = KEY_COLUMNS + ["trips", "amount_cents"]
    left = reference.sort_values(order).reset_index(drop=True)
    right = aggregate.sort_values(order).reset_index(drop=True)
    pd.testing.assert_frame_equal(
        left[exact], right[exact], check_dtype=False, check_exact=True,
    )
    pd.testing.assert_frame_equal(
        left[FLOAT_COLUMNS], right[FLOAT_COLUMNS],
        check_dtype=False, check_exact=False, rtol=1e-10, atol=1e-8,
    )


def main():
    """Mesurer la latence sans cache Streamlit et controler les resultats."""
    months, boroughs, payments = load_options()
    assert "2025-01" in months
    assert "Manhattan" in boroughs
    assert "Credit card" in payments
    assert "Flex Fare" in payments
    cases = [
        ("global", (months, boroughs, boroughs, payments, (0, 23))),
        ("janvier", (("2025-01",), boroughs, boroughs, payments, (0, 23))),
        ("combine", (months, ("Manhattan",), boroughs,
                     ("Credit card",), (16, 20))),
        ("flex_fare", (("2025-01",), ("Manhattan",), boroughs,
                       ("Flex Fare",), (9, 12))),
        ("vide", (months, boroughs, boroughs, (), (0, 23))),
    ]
    report = {}
    for name, params in cases:
        t = perf_counter()
        reference = load_dashboard(*params, reference=True)
        reference_seconds = perf_counter() - t
        verify_aggregates(reference)
        print(f"{name}: reference {reference_seconds:.3f}s", flush=True)
        times = []
        for attempt in range(3):
            t = perf_counter()
            result = load_dashboard(*params)
            times.append(perf_counter() - t)
            compare(reference, result)
            total = verify_aggregates(result)
            print(
                f"{name}: agregats essai {attempt + 1} "
                f"{times[-1]:.3f}s | {int(total['trips'])} trajets | "
                f"{int(total['amount_cents']) / 100:.2f} USD | parite OK",
                flush=True,
            )
        if name != "vide" and int(total["trips"]) == 0:
            raise ValueError(f"Scenario {name} vide, benchmark non pertinent")
        report[name] = {
            "reference_seconds": reference_seconds,
            "aggregate_seconds": times,
            "median_seconds": median(times),
            "worst_seconds": max(times),
            "trips": int(total["trips"]),
            "amount_cents": int(total["amount_cents"]),
            "parity": True,
        }
    report["all_runs_below_2s"] = all(
        item["worst_seconds"] < 2 for item in report.values()
    )
    report_dir = Path(__file__).resolve().parents[1] / "reports"
    output = report_dir / "dashboard_benchmark.json"
    output.parent.mkdir(exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    print("Rapport :", output)


if __name__ == "__main__":
    main()
