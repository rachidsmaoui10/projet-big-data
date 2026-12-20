BEGIN;

-- Fournisseurs

INSERT INTO dw.dim_vendor VALUES
    (1, 'Creative Mobile Technologies'),
    (2, 'Curb Mobility'),
    (6, 'Myle Technologies'),
    (7, 'Helix')
ON CONFLICT (vendor_id) DO NOTHING;

-- Types de paiement

INSERT INTO dw.dim_payment_type VALUES
    (0, 'Flex Fare'),
    (1, 'Credit card'),
    (2, 'Cash'),
    (3, 'No charge'),
    (4, 'Dispute'),
    (5, 'Unknown'),
    (6, 'Voided trip')
ON CONFLICT (payment_type_id) DO NOTHING;

-- Codes tarifaires

INSERT INTO dw.dim_rate_code VALUES
    (1, 'Standard rate'),
    (2, 'JFK'),
    (3, 'Newark'),
    (4, 'Nassau or Westchester'),
    (5, 'Negotiated fare'),
    (6, 'Group ride'),
    (99, 'Unknown')
ON CONFLICT (rate_code_id) DO NOTHING;

-- Calendrier

INSERT INTO dw.dim_month
SELECT
    d::DATE,
    EXTRACT(YEAR FROM d)::INTEGER,
    EXTRACT(QUARTER FROM d)::INTEGER,
    EXTRACT(MONTH FROM d)::INTEGER
FROM generate_series(
    TIMESTAMP '2009-01-01',
    TIMESTAMP '2035-12-01',
    INTERVAL '1 month'
) AS g(d)
ON CONFLICT (month_start) DO NOTHING;

INSERT INTO dw.dim_date
SELECT
    d::DATE,
    date_trunc('month', d)::DATE,
    EXTRACT(DAY FROM d)::INTEGER,
    EXTRACT(ISODOW FROM d)::INTEGER,
    EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series(
    TIMESTAMP '2009-01-01',
    TIMESTAMP '2035-12-31',
    INTERVAL '1 day'
) AS g(d)
ON CONFLICT (calendar_date) DO NOTHING;

INSERT INTO dw.dim_hour
SELECT generate_series(0, 23)
ON CONFLICT (hour_id) DO NOTHING;

-- Referentiel geographique NYC TLC

CREATE TEMP TABLE taxi_zone_reference (
    location_id INTEGER PRIMARY KEY,
    borough TEXT,
    zone_name TEXT,
    service_zone TEXT
) ON COMMIT DROP;

-- Depuis la racine du depot avec psql local, ou via scripts/init_warehouse.sh.
\copy taxi_zone_reference FROM 'data/external/taxi_zone_lookup.csv' WITH (FORMAT CSV, HEADER TRUE)

DO $$
BEGIN
    IF (SELECT count(*) FROM taxi_zone_reference) <> 265
       OR EXISTS (
           SELECT id FROM generate_series(1, 265) AS ids(id)
           EXCEPT SELECT location_id FROM taxi_zone_reference
       )
    THEN
        RAISE EXCEPTION 'Referentiel TLC incomplet ou invalide : 265 zones attendues';
    END IF;
END $$;

INSERT INTO dw.dim_borough (borough_name)
SELECT DISTINCT COALESCE(NULLIF(TRIM(borough), ''), 'Unknown')
FROM taxi_zone_reference
ON CONFLICT (borough_name) DO NOTHING;

INSERT INTO dw.dim_service_zone (service_zone_name)
SELECT DISTINCT COALESCE(NULLIF(TRIM(service_zone), ''), 'Unknown')
FROM taxi_zone_reference
ON CONFLICT (service_zone_name) DO NOTHING;

INSERT INTO dw.dim_zone (
    location_id,
    zone_name,
    borough_id,
    service_zone_id
)
SELECT
    r.location_id,
    COALESCE(NULLIF(TRIM(r.zone_name), ''), 'Unknown'),
    b.borough_id,
    s.service_zone_id
FROM taxi_zone_reference r
JOIN dw.dim_borough b
    ON b.borough_name =
       COALESCE(NULLIF(TRIM(r.borough), ''), 'Unknown')
JOIN dw.dim_service_zone s
    ON s.service_zone_name =
       COALESCE(NULLIF(TRIM(r.service_zone), ''), 'Unknown')
ON CONFLICT (location_id) DO UPDATE SET
    zone_name = EXCLUDED.zone_name,
    borough_id = EXCLUDED.borough_id,
    service_zone_id = EXCLUDED.service_zone_id;

COMMIT;
