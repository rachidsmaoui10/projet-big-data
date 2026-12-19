-- Backfill transactionnel des mois existants; aucun fait modifie.
BEGIN;
LOCK TABLE ONLY dw.fact_trip IN SHARE ROW EXCLUSIVE MODE;

-- Couches d'agregats exacts pour le dashboard.
-- Grain commun : mois source, heure, districts origine/destination, paiement.
-- La date locale reste distincte du mois source (dates de bordure preservees).
CREATE TABLE IF NOT EXISTS dw.agg_trip_daily (
    source_month DATE NOT NULL REFERENCES dw.dim_month(month_start),
    pickup_hour SMALLINT NOT NULL REFERENCES dw.dim_hour(hour_id),
    pu_borough_id INTEGER NOT NULL REFERENCES dw.dim_borough(borough_id),
    do_borough_id INTEGER NOT NULL REFERENCES dw.dim_borough(borough_id),
    payment_type_id SMALLINT NOT NULL REFERENCES dw.dim_payment_type(payment_type_id),
    pickup_date DATE NOT NULL REFERENCES dw.dim_date(calendar_date),
    trips BIGINT NOT NULL CHECK (trips > 0),
    amount_cents BIGINT NOT NULL,
    miles DOUBLE PRECISION NOT NULL,
    duration BIGINT NOT NULL,
    ml_eligible BIGINT NOT NULL,
    negative_amount BIGINT NOT NULL,
    zero_distance BIGINT NOT NULL,
    paid_trips BIGINT NOT NULL,
    paid_cents BIGINT NOT NULL,
    tip_pct_sum DOUBLE PRECISION NOT NULL,
    tip_count BIGINT NOT NULL,
    passenger_sum NUMERIC NOT NULL,
    known_passengers BIGINT NOT NULL,
    min_distance DOUBLE PRECISION NOT NULL,
    max_distance DOUBLE PRECISION NOT NULL,
    min_amount NUMERIC(12,2) NOT NULL,
    max_amount NUMERIC(12,2) NOT NULL,
    PRIMARY KEY (source_month, pickup_hour, pu_borough_id,
                 do_borough_id, payment_type_id, pickup_date)
);

-- Une dimension supplementaire par ligne : pas de produit cartesien
-- zone de depart x zone d'arrivee x tarif x jour.
CREATE TABLE IF NOT EXISTS dw.agg_trip_breakdown (
    source_month DATE NOT NULL REFERENCES dw.dim_month(month_start),
    pickup_hour SMALLINT NOT NULL REFERENCES dw.dim_hour(hour_id),
    pu_borough_id INTEGER NOT NULL REFERENCES dw.dim_borough(borough_id),
    do_borough_id INTEGER NOT NULL REFERENCES dw.dim_borough(borough_id),
    payment_type_id SMALLINT NOT NULL REFERENCES dw.dim_payment_type(payment_type_id),
    kind TEXT NOT NULL CHECK (kind IN ('zone', 'rate', 'airport')),
    detail_id INTEGER,
    CHECK (detail_id IS NOT NULL OR kind = 'rate'),
    trips BIGINT NOT NULL CHECK (trips > 0),
    amount_cents BIGINT NOT NULL,
    miles DOUBLE PRECISION NOT NULL,
    duration BIGINT NOT NULL,
    ml_eligible BIGINT NOT NULL,
    negative_amount BIGINT NOT NULL,
    zero_distance BIGINT NOT NULL,
    paid_trips BIGINT NOT NULL,
    paid_cents BIGINT NOT NULL,
    tip_pct_sum DOUBLE PRECISION NOT NULL,
    tip_count BIGINT NOT NULL,
    passenger_sum NUMERIC NOT NULL,
    known_passengers BIGINT NOT NULL,
    min_distance DOUBLE PRECISION NOT NULL,
    max_distance DOUBLE PRECISION NOT NULL,
    min_amount NUMERIC(12,2) NOT NULL,
    max_amount NUMERIC(12,2) NOT NULL,
    UNIQUE NULLS NOT DISTINCT (
        source_month, kind, pickup_hour, pu_borough_id,
        do_borough_id, payment_type_id, detail_id
    )
);

-- Doit etre appelee dans la transaction de publication des faits.
-- Le verrou commun serialise aussi un backfill manuel et un chargement.
CREATE OR REPLACE FUNCTION dw.refresh_dashboard_aggregates(p_month DATE)
RETURNS BIGINT
LANGUAGE plpgsql
AS $$
DECLARE
    fact_count BIGINT;
    daily_count BIGINT;
    zone_count BIGINT;
    rate_count BIGINT;
BEGIN
    IF p_month IS NULL OR EXTRACT(DAY FROM p_month) <> 1 THEN
        RAISE EXCEPTION 'Mois source invalide : %', p_month;
    END IF;
    LOCK TABLE ONLY dw.fact_trip IN SHARE ROW EXCLUSIVE MODE;
    DELETE FROM dw.agg_trip_daily WHERE source_month = p_month;
    DELETE FROM dw.agg_trip_breakdown WHERE source_month = p_month;

    INSERT INTO dw.agg_trip_daily (
        source_month, pickup_hour, pu_borough_id, do_borough_id, payment_type_id, pickup_date,
        trips, amount_cents, miles, duration, ml_eligible,
        negative_amount, zero_distance, paid_trips, paid_cents,
        tip_pct_sum, tip_count, passenger_sum, known_passengers,
        min_distance, max_distance, min_amount, max_amount
    )
    WITH base AS (
        SELECT f.*, pz.borough_id AS pu_borough_id,
               dz.borough_id AS do_borough_id,
               CASE WHEN POSITION('airport' IN LOWER(dz.zone_name)) > 0
                    THEN f.do_location_id END AS airport_zone_id
        FROM dw.fact_trip f
        JOIN dw.dim_zone pz ON pz.location_id = f.pu_location_id
        JOIN dw.dim_zone dz ON dz.location_id = f.do_location_id
        WHERE f.source_month = p_month
    )
    SELECT source_month, pickup_hour, pu_borough_id, do_borough_id, payment_type_id, pickup_date,
        COUNT(*),
        (SUM(total_amount) * 100)::BIGINT,
        SUM(trip_distance),
        SUM(duration_seconds)::BIGINT,
        COUNT(*) FILTER (WHERE is_ml_eligible),
        COUNT(*) FILTER (WHERE total_amount < 0),
        COUNT(*) FILTER (WHERE trip_distance = 0),
        COUNT(*) FILTER (
            WHERE payment_type_id IN (0, 1, 2) AND total_amount > 0
        ),
        (COALESCE(SUM(total_amount) FILTER (
            WHERE payment_type_id IN (0, 1, 2) AND total_amount > 0
        ), 0) * 100)::BIGINT,
        COALESCE(SUM(100.0 * tip_amount::DOUBLE PRECISION
            / NULLIF(total_amount::DOUBLE PRECISION, 0)) FILTER (
            WHERE total_amount > 0 AND tip_amount >= 0
        ), 0),
        COUNT(*) FILTER (WHERE total_amount > 0 AND tip_amount >= 0),
        COALESCE(SUM(passenger_count), 0),
        COUNT(passenger_count),
        MIN(trip_distance), MAX(trip_distance),
        MIN(total_amount), MAX(total_amount)
    FROM base
    GROUP BY source_month, pickup_hour, pu_borough_id, do_borough_id, payment_type_id, pickup_date;

    INSERT INTO dw.agg_trip_breakdown (
        source_month, pickup_hour, pu_borough_id, do_borough_id, payment_type_id, kind, detail_id,
        trips, amount_cents, miles, duration, ml_eligible,
        negative_amount, zero_distance, paid_trips, paid_cents,
        tip_pct_sum, tip_count, passenger_sum, known_passengers,
        min_distance, max_distance, min_amount, max_amount
    )
    WITH base AS (
        SELECT f.*, pz.borough_id AS pu_borough_id,
               dz.borough_id AS do_borough_id,
               CASE WHEN POSITION('airport' IN LOWER(dz.zone_name)) > 0
                    THEN f.do_location_id END AS airport_zone_id
        FROM dw.fact_trip f
        JOIN dw.dim_zone pz ON pz.location_id = f.pu_location_id
        JOIN dw.dim_zone dz ON dz.location_id = f.do_location_id
        WHERE f.source_month = p_month
    )
    SELECT source_month, pickup_hour, pu_borough_id, do_borough_id, payment_type_id,
        CASE WHEN GROUPING(pu_location_id) = 0 THEN 'zone'
             WHEN GROUPING(rate_code_id) = 0 THEN 'rate'
             ELSE 'airport' END,
        CASE WHEN GROUPING(pu_location_id) = 0 THEN pu_location_id
             WHEN GROUPING(rate_code_id) = 0 THEN rate_code_id
             ELSE airport_zone_id END,
        COUNT(*),
        (SUM(total_amount) * 100)::BIGINT,
        SUM(trip_distance),
        SUM(duration_seconds)::BIGINT,
        COUNT(*) FILTER (WHERE is_ml_eligible),
        COUNT(*) FILTER (WHERE total_amount < 0),
        COUNT(*) FILTER (WHERE trip_distance = 0),
        COUNT(*) FILTER (
            WHERE payment_type_id IN (0, 1, 2) AND total_amount > 0
        ),
        (COALESCE(SUM(total_amount) FILTER (
            WHERE payment_type_id IN (0, 1, 2) AND total_amount > 0
        ), 0) * 100)::BIGINT,
        COALESCE(SUM(100.0 * tip_amount::DOUBLE PRECISION
            / NULLIF(total_amount::DOUBLE PRECISION, 0)) FILTER (
            WHERE total_amount > 0 AND tip_amount >= 0
        ), 0),
        COUNT(*) FILTER (WHERE total_amount > 0 AND tip_amount >= 0),
        COALESCE(SUM(passenger_count), 0),
        COUNT(passenger_count),
        MIN(trip_distance), MAX(trip_distance),
        MIN(total_amount), MAX(total_amount)
    FROM base
    GROUP BY source_month, pickup_hour, pu_borough_id, do_borough_id, payment_type_id,
        GROUPING SETS ((pu_location_id), (rate_code_id), (airport_zone_id))
    HAVING GROUPING(airport_zone_id) = 1 OR airport_zone_id IS NOT NULL;

    SELECT COUNT(*) INTO fact_count FROM dw.fact_trip
    WHERE source_month = p_month;
    SELECT COALESCE(SUM(trips), 0) INTO daily_count
    FROM dw.agg_trip_daily WHERE source_month = p_month;
    SELECT COALESCE(SUM(trips) FILTER (WHERE kind = 'zone'), 0),
           COALESCE(SUM(trips) FILTER (WHERE kind = 'rate'), 0)
    INTO zone_count, rate_count
    FROM dw.agg_trip_breakdown WHERE source_month = p_month;
    IF fact_count <> daily_count OR fact_count <> zone_count
       OR fact_count <> rate_count THEN
        RAISE EXCEPTION 'Comptages agregats incoherents pour %', p_month;
    END IF;
    RETURN daily_count;
END;
$$;

DO $$
DECLARE
    item RECORD;
BEGIN
    FOR item IN SELECT DISTINCT source_month FROM dw.fact_trip
                ORDER BY source_month LOOP
        RAISE NOTICE 'Agregats % : % trajets', item.source_month,
            dw.refresh_dashboard_aggregates(item.source_month);
    END LOOP;
END $$;
COMMIT;
ANALYZE dw.agg_trip_daily;
ANALYZE dw.agg_trip_breakdown;
