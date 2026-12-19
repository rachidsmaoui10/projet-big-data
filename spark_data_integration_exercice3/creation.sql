BEGIN;

CREATE SCHEMA IF NOT EXISTS dw;

-- Dimensions geographiques

CREATE TABLE IF NOT EXISTS dw.dim_borough (
    borough_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    borough_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.dim_service_zone (
    service_zone_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    service_zone_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.dim_zone (
    location_id INTEGER PRIMARY KEY CHECK (location_id > 0),
    zone_name TEXT NOT NULL,
    borough_id INTEGER NOT NULL REFERENCES dw.dim_borough(borough_id),
    service_zone_id INTEGER NOT NULL
        REFERENCES dw.dim_service_zone(service_zone_id)
);

-- Dimensions temporelles

CREATE TABLE IF NOT EXISTS dw.dim_month (
    month_start DATE PRIMARY KEY,
    calendar_year INTEGER NOT NULL,
    quarter_number INTEGER NOT NULL CHECK (quarter_number BETWEEN 1 AND 4),
    month_number INTEGER NOT NULL CHECK (month_number BETWEEN 1 AND 12),
    CHECK (EXTRACT(DAY FROM month_start) = 1)
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    calendar_date DATE PRIMARY KEY,
    month_start DATE NOT NULL REFERENCES dw.dim_month(month_start),
    day_of_month INTEGER NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_week INTEGER NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_hour (
    hour_id SMALLINT PRIMARY KEY CHECK (hour_id BETWEEN 0 AND 23)
);

-- Dimensions metier du dictionnaire NYC TLC

CREATE TABLE IF NOT EXISTS dw.dim_vendor (
    vendor_id SMALLINT PRIMARY KEY CHECK (vendor_id IN (1, 2, 6, 7)),
    vendor_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_rate_code (
    rate_code_id SMALLINT PRIMARY KEY
        CHECK (rate_code_id IN (1, 2, 3, 4, 5, 6, 99)),
    rate_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_payment_type (
    payment_type_id SMALLINT PRIMARY KEY
        CHECK (payment_type_id BETWEEN 0 AND 6),
    payment_name TEXT NOT NULL
);

-- Table de faits : grain = un trajet valide

-- PostgreSQL 16 : sequence partagee par toutes les partitions.
CREATE SEQUENCE IF NOT EXISTS dw.fact_trip_id_seq AS BIGINT;

CREATE TABLE IF NOT EXISTS dw.fact_trip (
    trip_id BIGINT NOT NULL DEFAULT nextval('dw.fact_trip_id_seq'::regclass),
    trip_key TEXT NOT NULL,

    source_month DATE NOT NULL REFERENCES dw.dim_month(month_start),

    pickup_datetime TIMESTAMP NOT NULL,
    dropoff_datetime TIMESTAMP NOT NULL,

    pickup_date DATE NOT NULL REFERENCES dw.dim_date(calendar_date),
    dropoff_date DATE NOT NULL REFERENCES dw.dim_date(calendar_date),

    pickup_hour SMALLINT NOT NULL REFERENCES dw.dim_hour(hour_id),
    dropoff_hour SMALLINT NOT NULL REFERENCES dw.dim_hour(hour_id),

    vendor_id SMALLINT NOT NULL REFERENCES dw.dim_vendor(vendor_id),
    rate_code_id SMALLINT REFERENCES dw.dim_rate_code(rate_code_id),
    payment_type_id SMALLINT NOT NULL
        REFERENCES dw.dim_payment_type(payment_type_id),

    pu_location_id INTEGER NOT NULL REFERENCES dw.dim_zone(location_id),
    do_location_id INTEGER NOT NULL REFERENCES dw.dim_zone(location_id),

    store_and_fwd_flag CHAR(1) CHECK (store_and_fwd_flag IN ('Y', 'N')),
    passenger_count BIGINT CHECK (passenger_count >= 0),

    trip_distance DOUBLE PRECISION NOT NULL
        CHECK (trip_distance BETWEEN 0 AND 500),

    duration_seconds BIGINT NOT NULL
        CHECK (duration_seconds BETWEEN 0 AND 86400),

    fare_amount NUMERIC(12,2) NOT NULL
        CHECK (fare_amount BETWEEN -1000 AND 1000),

    extra NUMERIC(12,2) NOT NULL
        CHECK (extra BETWEEN -1000 AND 1000),

    mta_tax NUMERIC(12,2) NOT NULL
        CHECK (mta_tax BETWEEN -1000 AND 1000),

    tip_amount NUMERIC(12,2) NOT NULL
        CHECK (tip_amount BETWEEN -1000 AND 1000),

    tolls_amount NUMERIC(12,2) NOT NULL
        CHECK (tolls_amount BETWEEN -1000 AND 1000),

    improvement_surcharge NUMERIC(12,2) NOT NULL
        CHECK (improvement_surcharge BETWEEN -1000 AND 1000),

    total_amount NUMERIC(12,2) NOT NULL
        CHECK (total_amount BETWEEN -1000 AND 1000),

    congestion_surcharge NUMERIC(12,2)
        CHECK (congestion_surcharge BETWEEN -1000 AND 1000),

    airport_fee NUMERIC(12,2)
        CHECK (airport_fee BETWEEN -1000 AND 1000),

    cbd_congestion_fee NUMERIC(12,2)
        CHECK (cbd_congestion_fee BETWEEN -1000 AND 1000),

    quality_flags JSONB NOT NULL DEFAULT '[]'::JSONB,
    is_ml_eligible BOOLEAN NOT NULL,

    CONSTRAINT pk_fact_trip_month_id PRIMARY KEY (source_month, trip_id),

    CONSTRAINT chk_trip_key_format
        CHECK (trip_key IS NOT NULL AND trip_key ~ '^[0-9a-f]{64}$'),

    CONSTRAINT chk_trip_chronology
        CHECK (dropoff_datetime > pickup_datetime),

    CONSTRAINT chk_trip_dates
        CHECK (
            pickup_date = pickup_datetime::DATE
            AND dropoff_date = dropoff_datetime::DATE
        ),

    CONSTRAINT chk_trip_hours
        CHECK (
            pickup_hour = EXTRACT(HOUR FROM pickup_datetime)
            AND dropoff_hour = EXTRACT(HOUR FROM dropoff_datetime)
        ),

    CONSTRAINT chk_trip_source_month
        CHECK (
            pickup_date BETWEEN source_month - 1
            AND (source_month + INTERVAL '1 month')::DATE
        ),

    CONSTRAINT chk_trip_duration
        CHECK (
            duration_seconds = FLOOR(
                EXTRACT(EPOCH FROM (dropoff_datetime - pickup_datetime))
            )
        ),

    CONSTRAINT chk_flex_fare
        CHECK (
            payment_type_id = 0 OR (
                passenger_count IS NOT NULL
                AND rate_code_id IS NOT NULL
                AND store_and_fwd_flag IS NOT NULL
                AND congestion_surcharge IS NOT NULL
                AND airport_fee IS NOT NULL
            )
        ),

    CONSTRAINT chk_cbd_required_from_2025
        CHECK (source_month < DATE '2025-01-01' OR cbd_congestion_fee IS NOT NULL),

    CONSTRAINT chk_quality_flags
        CHECK (jsonb_typeof(quality_flags) = 'array')
) PARTITION BY RANGE (source_month);

-- Ne jamais appliquer implicitement un nouveau schema par-dessus l'ancien.
DO $$
BEGIN
    IF (SELECT relkind FROM pg_class WHERE oid = 'dw.fact_trip'::regclass) <> 'p'
    THEN
        RAISE EXCEPTION 'Migration 005_fact_trip_partition.sql necessaire';
    END IF;
END $$;

ALTER SEQUENCE dw.fact_trip_id_seq OWNED BY dw.fact_trip.trip_id;

-- Index non unique : les occurrences identiques restent conservees.
CREATE INDEX IF NOT EXISTS idx_fact_trip_key
    ON dw.fact_trip(trip_key);

-- Index pour analyses OLAP

-- Le partitionnement remplace l'ancien index sur source_month seul.

CREATE INDEX IF NOT EXISTS idx_fact_trip_pickup_date_hour
    ON dw.fact_trip(pickup_date, pickup_hour);

CREATE INDEX IF NOT EXISTS idx_fact_trip_pu_location
    ON dw.fact_trip(pu_location_id);

CREATE INDEX IF NOT EXISTS idx_fact_trip_do_location
    ON dw.fact_trip(do_location_id);

CREATE INDEX IF NOT EXISTS idx_fact_trip_payment
    ON dw.fact_trip(payment_type_id);

-- Historique d'execution ETL : une ligne par run et mois source.
-- Pas de FK vers le calendrier : un fichier absent doit aussi etre journalise.
CREATE TABLE IF NOT EXISTS dw.etl_run (
    run_id UUID NOT NULL,
    source_month DATE NOT NULL
        CHECK (EXTRACT(DAY FROM source_month) = 1),
    mode TEXT NOT NULL CHECK (mode IN ('clean', 'run')),
    spark_app_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    quality_completed_at TIMESTAMPTZ,
    lake_published_at TIMESTAMPTZ,
    warehouse_published_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    total BIGINT,
    valides BIGINT,
    rejets BIGINT,
    eligibles_ml BIGINT,
    error_type TEXT,
    PRIMARY KEY (run_id, source_month),
    CHECK (
        (total IS NULL AND valides IS NULL AND rejets IS NULL
            AND eligibles_ml IS NULL AND quality_completed_at IS NULL)
        OR (total IS NOT NULL AND valides IS NOT NULL AND rejets IS NOT NULL
            AND eligibles_ml IS NOT NULL AND quality_completed_at IS NOT NULL
            AND total >= 0 AND valides BETWEEN 0 AND total
            AND rejets = total - valides AND eligibles_ml BETWEEN 0 AND valides)
    ),
    CHECK (lake_published_at IS NULL OR quality_completed_at IS NOT NULL),
    CHECK (warehouse_published_at IS NULL
        OR (mode = 'run' AND lake_published_at IS NOT NULL)),
    CHECK ((status = 'RUNNING') = (finished_at IS NULL)),
    CHECK ((status = 'FAILED') = (error_type IS NOT NULL)),
    CHECK (status <> 'SUCCESS' OR (lake_published_at IS NOT NULL
        AND (mode = 'clean' OR warehouse_published_at IS NOT NULL)))
);

CREATE INDEX IF NOT EXISTS idx_etl_run_month_started
    ON dw.etl_run(source_month, started_at DESC);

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

COMMIT;
