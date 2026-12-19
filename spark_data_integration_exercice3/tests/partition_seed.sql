-- Donnees synthetiques pour tester une migration depuis la version historique.
INSERT INTO dw.fact_trip (
    trip_id, trip_key, source_month, pickup_datetime, dropoff_datetime,
    pickup_date, dropoff_date, pickup_hour, dropoff_hour, vendor_id,
    rate_code_id, payment_type_id, pu_location_id, do_location_id,
    store_and_fwd_flag, passenger_count, trip_distance, duration_seconds,
    fare_amount, extra, mta_tax, tip_amount, tolls_amount,
    improvement_surcharge, total_amount, congestion_surcharge,
    airport_fee, cbd_congestion_fee, quality_flags, is_ml_eligible
) OVERRIDING SYSTEM VALUE
SELECT id, repeat(key_char, 64), month, trip_date + TIME '12:00',
    trip_date + TIME '12:15', trip_date, trip_date, 12, 12, 1, 1, 1, 1, 2,
    'N', 1, 4.0, 900, 20, 0, 0, 0, 0, 0, 20, 0, 0, 0, '[]'::jsonb, TRUE
FROM (VALUES
    (100, 'a', DATE '2025-01-01', DATE '2025-01-15'),
    (101, 'a', DATE '2025-01-01', DATE '2025-01-15'),
    (200, 'b', DATE '2025-02-01', DATE '2025-02-15')
) AS seed(id, key_char, month, trip_date);

-- Simule des valeurs historiques de sequence plus elevees que le max courant.
SELECT setval(pg_get_serial_sequence('dw.fact_trip','trip_id'), 500, true);
