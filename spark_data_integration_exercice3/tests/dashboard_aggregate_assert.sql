-- Appel uniquement sur la fixture de migration (2 + 1 trajets identiques).
DO $$
BEGIN
    IF EXISTS (
        SELECT source_month, SUM(trips), SUM(amount_cents)
        FROM dw.agg_trip_daily GROUP BY source_month
        EXCEPT
        SELECT source_month, COUNT(*), SUM(total_amount) * 100
        FROM dw.fact_trip GROUP BY source_month
    ) OR (SELECT COUNT(*) FROM dw.agg_trip_daily) <> 2
      OR (SELECT COUNT(*) FROM dw.agg_trip_breakdown) <> 6
      OR (SELECT COUNT(DISTINCT kind) FROM dw.agg_trip_breakdown) <> 3
      OR EXISTS (
          SELECT kind FROM dw.agg_trip_breakdown GROUP BY kind
          HAVING SUM(trips) <> 3 OR SUM(amount_cents) <> 6000
      )
      OR EXISTS (
          SELECT 1 FROM dw.agg_trip_daily
          WHERE trips <> paid_trips OR trips <> known_passengers
             OR trips <> tip_count OR trips <> ml_eligible
             OR passenger_sum <> trips OR miles <> 4 * trips
             OR duration <> 900 * trips OR tip_pct_sum <> 0
             OR min_amount <> 20 OR max_amount <> 20
             OR min_distance <> 4 OR max_distance <> 4
      )
    THEN
        RAISE EXCEPTION 'Agregats de migration incorrects';
    END IF;
END $$;
SELECT 'Backfill des agregats : OK' AS test;
