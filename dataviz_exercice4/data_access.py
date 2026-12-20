"""Agrégations OLAP pour le dashboard NYC Yellow Taxi."""

import os
from datetime import date

import pandas as pd
import psycopg


FACT_QUERY = """
SELECT
    CASE
        WHEN GROUPING(f.source_month) = 0 THEN 'month'
        WHEN GROUPING(f.pickup_date) = 0 THEN 'day'
        WHEN GROUPING(f.pickup_hour) = 0 THEN 'hour'
        WHEN GROUPING(pb.borough_name) = 0
         AND GROUPING(db.borough_name) = 0 THEN 'flow'
        WHEN GROUPING(pb.borough_name) = 0 THEN 'departure'
        WHEN GROUPING(db.borough_name) = 0 THEN 'arrival'
        WHEN GROUPING(p.payment_name) = 0 THEN 'payment'
        WHEN GROUPING(f.rate_code_id) = 0 THEN 'rate'
        WHEN GROUPING(f.pu_location_id) = 0 THEN 'zone'
        WHEN GROUPING(f.do_location_id) = 0 THEN 'airport'
        ELSE 'total'
    END AS section,

    f.source_month,
    f.pickup_date,
    f.pickup_hour,
    pb.borough_name AS departure,
    db.borough_name AS arrival,
    p.payment_name AS payment,
    r.rate_name AS rate,
    f.pu_location_id AS pickup_zone_id,
    pz.zone_name AS pickup_zone,
    dz.zone_name AS airport,

    COUNT(*) AS trips,
    (COALESCE(SUM(f.total_amount), 0) * 100)::BIGINT AS amount_cents,
    COALESCE(SUM(f.trip_distance), 0) AS miles,
    COALESCE(SUM(f.duration_seconds), 0)::BIGINT AS duration,

    COUNT(*) FILTER (
        WHERE f.is_ml_eligible
    ) AS ml_eligible,

    COUNT(*) FILTER (
        WHERE f.total_amount < 0
    ) AS negative_amount,

    COUNT(*) FILTER (
        WHERE f.trip_distance = 0
    ) AS zero_distance,

    COUNT(*) FILTER (
        WHERE f.payment_type_id IN (0, 1, 2)
        AND f.total_amount > 0
    ) AS paid_trips,

    (COALESCE(SUM(f.total_amount) FILTER (
        WHERE f.payment_type_id IN (0, 1, 2)
        AND f.total_amount > 0
    ), 0) * 100)::BIGINT AS paid_cents,

    AVG(
        100.0 * f.tip_amount::DOUBLE PRECISION
        / NULLIF(f.total_amount::DOUBLE PRECISION, 0)
    ) FILTER (
        WHERE f.total_amount > 0 AND f.tip_amount >= 0
    ) AS avg_tip_pct,

    AVG(f.passenger_count)::DOUBLE PRECISION AS avg_passengers,
    COUNT(f.passenger_count) AS known_passengers,

    MIN(f.trip_distance) AS min_distance,
    MAX(f.trip_distance) AS max_distance,
    MIN(f.total_amount)::DOUBLE PRECISION AS min_amount,
    MAX(f.total_amount)::DOUBLE PRECISION AS max_amount

FROM dw.fact_trip f
JOIN dw.dim_zone pz
    ON f.pu_location_id = pz.location_id
JOIN dw.dim_borough pb
    ON pz.borough_id = pb.borough_id
JOIN dw.dim_zone dz
    ON f.do_location_id = dz.location_id
JOIN dw.dim_borough db
    ON dz.borough_id = db.borough_id
JOIN dw.dim_payment_type p
    ON f.payment_type_id = p.payment_type_id
LEFT JOIN dw.dim_rate_code r
    ON f.rate_code_id = r.rate_code_id

WHERE f.source_month = ANY(%s)
    AND pb.borough_name = ANY(%s)
    AND db.borough_name = ANY(%s)
    AND p.payment_name = ANY(%s)
    AND f.pickup_hour BETWEEN %s AND %s

GROUP BY GROUPING SETS (
    (),
    (f.source_month),
    (f.pickup_date),
    (f.pickup_hour),
    (pb.borough_name),
    (db.borough_name),
    (pb.borough_name, db.borough_name),
    (p.payment_name),
    (f.rate_code_id, r.rate_name),
    (f.pu_location_id, pz.zone_name),
    (f.do_location_id, dz.zone_name)
)

HAVING GROUPING(f.do_location_id) = 1
    OR POSITION('airport' IN LOWER(dz.zone_name)) > 0
"""


# Sommes recomposables : les moyennes sont toujours ponderees par
# le nombre de valeurs renseignees, jamais par le nombre de groupes.
MEASURES = """
    COALESCE(SUM(a.trips), 0)::BIGINT AS trips,
    COALESCE(SUM(a.amount_cents), 0)::BIGINT AS amount_cents,
    COALESCE(SUM(a.miles), 0) AS miles,
    COALESCE(SUM(a.duration), 0)::BIGINT AS duration,
    COALESCE(SUM(a.ml_eligible), 0)::BIGINT AS ml_eligible,
    COALESCE(SUM(a.negative_amount), 0)::BIGINT AS negative_amount,
    COALESCE(SUM(a.zero_distance), 0)::BIGINT AS zero_distance,
    COALESCE(SUM(a.paid_trips), 0)::BIGINT AS paid_trips,
    COALESCE(SUM(a.paid_cents), 0)::BIGINT AS paid_cents,
    SUM(a.tip_pct_sum) / NULLIF(SUM(a.tip_count), 0) AS avg_tip_pct,
    (SUM(a.passenger_sum) / NULLIF(SUM(a.known_passengers), 0))
        ::DOUBLE PRECISION AS avg_passengers,
    COALESCE(SUM(a.known_passengers), 0)::BIGINT AS known_passengers,
    MIN(a.min_distance) AS min_distance,
    MAX(a.max_distance) AS max_distance,
    MIN(a.min_amount)::DOUBLE PRECISION AS min_amount,
    MAX(a.max_amount)::DOUBLE PRECISION AS max_amount
"""

FILTER = """
    a.source_month = ANY(q.months)
    AND pb.borough_name = ANY(q.departures)
    AND db.borough_name = ANY(q.arrivals)
    AND p.payment_name = ANY(q.payments)
    AND a.pickup_hour BETWEEN q.first_hour AND q.last_hour
"""

DIMENSIONS = """
    JOIN dw.dim_borough pb ON a.pu_borough_id = pb.borough_id
    JOIN dw.dim_borough db ON a.do_borough_id = db.borough_id
    JOIN dw.dim_payment_type p ON a.payment_type_id = p.payment_type_id
    CROSS JOIN params q
"""

# Deux scans d'agregats, au lieu de jointures et groupements sur les faits.
# Les fragments SQL sont des constantes; aucune entree utilisateur interpolee.
QUERY = f"""
WITH params AS (
    SELECT %s::DATE[] AS months, %s::TEXT[] AS departures,
           %s::TEXT[] AS arrivals, %s::TEXT[] AS payments,
           %s::SMALLINT AS first_hour, %s::SMALLINT AS last_hour
)
SELECT
    CASE
        WHEN GROUPING(a.source_month) = 0 THEN 'month'
        WHEN GROUPING(a.pickup_date) = 0 THEN 'day'
        WHEN GROUPING(a.pickup_hour) = 0 THEN 'hour'
        WHEN GROUPING(pb.borough_name) = 0
         AND GROUPING(db.borough_name) = 0 THEN 'flow'
        WHEN GROUPING(pb.borough_name) = 0 THEN 'departure'
        WHEN GROUPING(db.borough_name) = 0 THEN 'arrival'
        WHEN GROUPING(p.payment_name) = 0 THEN 'payment'
        ELSE 'total'
    END AS section,
    a.source_month, a.pickup_date, a.pickup_hour,
    pb.borough_name AS departure, db.borough_name AS arrival,
    p.payment_name AS payment, NULL::TEXT AS rate,
    NULL::INTEGER AS pickup_zone_id, NULL::TEXT AS pickup_zone,
    NULL::TEXT AS airport,
    {MEASURES}
FROM dw.agg_trip_daily a
{DIMENSIONS}
WHERE {FILTER}
GROUP BY GROUPING SETS (
    (), (a.source_month), (a.pickup_date), (a.pickup_hour),
    (pb.borough_name), (db.borough_name),
    (pb.borough_name, db.borough_name), (p.payment_name)
)
UNION ALL
SELECT
    a.kind AS section,
    NULL::DATE AS source_month, NULL::DATE AS pickup_date,
    NULL::SMALLINT AS pickup_hour,
    NULL::TEXT AS departure, NULL::TEXT AS arrival,
    NULL::TEXT AS payment,
    r.rate_name AS rate,
    CASE WHEN a.kind = 'zone' THEN a.detail_id END AS pickup_zone_id,
    z.zone_name AS pickup_zone, d.zone_name AS airport,
    {MEASURES}
FROM dw.agg_trip_breakdown a
{DIMENSIONS}
LEFT JOIN dw.dim_rate_code r
    ON a.kind = 'rate' AND a.detail_id = r.rate_code_id
LEFT JOIN dw.dim_zone z
    ON a.kind = 'zone' AND a.detail_id = z.location_id
LEFT JOIN dw.dim_zone d
    ON a.kind = 'airport' AND a.detail_id = d.location_id
WHERE {FILTER}
GROUP BY a.kind, a.detail_id, r.rate_name, z.zone_name, d.zone_name
"""


def connect():
    """Ouvrir une connexion PostgreSQL en lecture seule.

    Returns
    -------
    psycopg.Connection
        Connexion construite depuis les variables d'environnement.

    Raises
    ------
    KeyError
        Variable d'environnement requise absente.
    psycopg.Error
        Échec de connexion au serveur.
    """
    conn = psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
    conn.read_only = True
    return conn


def load_options():
    """Charger les valeurs disponibles pour les filtres.

    Returns
    -------
    tuple of tuple
        Mois sources agrégés, districts et modes de paiement triés.
    """
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT source_month
                FROM dw.agg_trip_daily
                ORDER BY source_month
            """)
            months = tuple(
                row[0].strftime("%Y-%m") for row in cur.fetchall()
            )

            cur.execute("""
                SELECT borough_name
                FROM dw.dim_borough
                ORDER BY borough_name
            """)
            boroughs = tuple(row[0] for row in cur.fetchall())

            cur.execute("""
                SELECT payment_name
                FROM dw.dim_payment_type
                ORDER BY payment_name
            """)
            payments = tuple(row[0] for row in cur.fetchall())

    return months, boroughs, payments


def load_dashboard(months, departures, arrivals, payments, hours,
                   *, reference=False):
    """Lire les agrégats, ou les faits pour le contrôle de référence.

    Parameters
    ----------
    months : tuple of str
        Mois sources, au format YYYY-MM.
    departures, arrivals, payments : tuple of str
        Libellés exacts des dimensions PostgreSQL.
    hours : tuple of int
        Bornes inclusives des heures locales de départ.
    reference : bool, default=False
        Requête historique sur faits, réservée aux validations.

    Returns
    -------
    pandas.DataFrame
        Indicateurs et sections dans le contrat historique du dashboard.
    """
    params = (
        [date.fromisoformat(month + "-01") for month in months],
        list(departures),
        list(arrivals),
        list(payments),
        hours[0],
        hours[1],
    )

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(FACT_QUERY if reference else QUERY, params)
            columns = [column.name for column in cur.description]
            result = pd.DataFrame(cur.fetchall(), columns=columns)

    return result


def verify_aggregates(data):
    """Vérifier la conservation des effectifs et des montants.

    Parameters
    ----------
    data : pandas.DataFrame
        Résultat OLAP contenant une section total et les ventilations.

    Returns
    -------
    pandas.Series
        Ligne des indicateurs globaux.

    Raises
    ------
    AssertionError
        Une ventilation complète ne rejoint pas le total global.
    """
    total = data.loc[data["section"] == "total"].iloc[0]

    for section in (
        "month", "day", "hour", "departure", "arrival",
        "flow", "payment", "rate", "zone"
    ):
        subset = data.loc[data["section"] == section]

        assert subset["trips"].sum() == total["trips"], section

        assert (
            subset["amount_cents"].sum() == total["amount_cents"]
        ), section

    return total


if __name__ == "__main__":
    months, boroughs, payments = load_options()

    data = load_dashboard(
        months, boroughs, boroughs, payments, (0, 23)
    )

    total = verify_aggregates(data)

    print("Agrégations OLAP : contrôles réussis")
    print("Lignes agrégées :", len(data))
    print("Trajets :", total["trips"])
    print("Montant net USD :", total["amount_cents"] / 100)
    print("Éligibles ML :", total["ml_eligible"])

    selected = load_dashboard(
        months[:1], boroughs, boroughs, payments, (0, 23)
    )

    selected_total = verify_aggregates(selected)

    expected = data.loc[
        (data["section"] == "month")
        & (data["source_month"] == date.fromisoformat(
            months[0] + "-01"
        ))
    ].iloc[0]

    assert selected_total["trips"] == expected["trips"]
    assert selected_total["amount_cents"] == expected["amount_cents"]

    print("Test filtre mensuel : réussi")
    print(months[0], ":", selected_total["trips"], "trajets")
