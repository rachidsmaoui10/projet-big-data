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

COMMIT;
