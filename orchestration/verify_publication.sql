-- Vérification en lecture seule, dans un seul instantané PostgreSQL.
-- Paramètres psql : month (premier jour du mois), run_id (UUID Spark).
WITH fact AS (
    SELECT COUNT(*) AS trips,
           COALESCE(SUM(total_amount) * 100, 0) AS cents,
           COUNT(*) FILTER (WHERE is_ml_eligible) AS ml
    FROM dw.fact_trip
    WHERE source_month = :'month'::DATE
), daily AS (
    SELECT COALESCE(SUM(trips), 0) AS trips,
           COALESCE(SUM(amount_cents), 0) AS cents,
           COALESCE(SUM(ml_eligible), 0) AS ml
    FROM dw.agg_trip_daily
    WHERE source_month = :'month'::DATE
), zone AS (
    SELECT COALESCE(SUM(trips), 0) AS trips,
           COALESCE(SUM(amount_cents), 0) AS cents,
           COALESCE(SUM(ml_eligible), 0) AS ml
    FROM dw.agg_trip_breakdown
    WHERE source_month = :'month'::DATE AND kind = 'zone'
), rate AS (
    SELECT COALESCE(SUM(trips), 0) AS trips,
           COALESCE(SUM(amount_cents), 0) AS cents,
           COALESCE(SUM(ml_eligible), 0) AS ml
    FROM dw.agg_trip_breakdown
    WHERE source_month = :'month'::DATE AND kind = 'rate'
), audit AS (
    SELECT a.*
    FROM dw.etl_run a
    WHERE a.source_month = :'month'::DATE
      AND a.run_id = :'run_id'::UUID
      AND NOT EXISTS (
          SELECT 1 FROM dw.etl_run newer
          WHERE newer.source_month = a.source_month
            AND newer.mode = 'run'
            AND newer.started_at > a.started_at
      )
)
SELECT COALESCE(
           a.status = 'SUCCESS' AND a.mode = 'run'
           AND a.lake_published_at IS NOT NULL
           AND a.warehouse_published_at IS NOT NULL
           AND f.trips > 0 AND a.valides = f.trips
           AND a.eligibles_ml = f.ml
           AND (f.trips, f.cents, f.ml) = (d.trips, d.cents, d.ml)
           AND (f.trips, f.cents, f.ml) = (z.trips, z.cents, z.ml)
           AND (f.trips, f.cents, f.ml) = (r.trips, r.cents, r.ml),
           FALSE
       ) AS publication_ok,
       COALESCE(a.status, 'ABSENT_OU_NON_COURANT') AS etl_status,
       COALESCE(a.spark_app_id, '-') AS spark_app_id,
       COALESCE(ROUND(EXTRACT(EPOCH FROM
           (a.finished_at - a.started_at)), 3), -1) AS elapsed_seconds,
       COALESCE(a.total, -1) AS raw_rows,
       COALESCE(a.rejets, -1) AS rejected_rows,
       f.trips AS fact_rows, f.cents AS amount_cents, f.ml AS ml_rows,
       d.trips AS daily_rows, z.trips AS zone_rows, r.trips AS rate_rows
FROM fact f CROSS JOIN daily d CROSS JOIN zone z CROSS JOIN rate r
LEFT JOIN audit a ON TRUE
\gset
\echo 'ETL:' :run_id 'mois:' :month 'statut:' :etl_status
\echo 'Spark:' :spark_app_id 'durée ETL (s):' :elapsed_seconds
\echo 'Raw:' :raw_rows 'rejets:' :rejected_rows 'faits:' :fact_rows 'ML:' :ml_rows
\echo 'Centimes:' :amount_cents 'daily:' :daily_rows 'zone:' :zone_rows 'rate:' :rate_rows
\if :publication_ok
    \echo 'Publication OLAP : OK'
\else
    \echo 'ERREUR : audit, faits ou agrégats incohérents.'
    -- ON_ERROR_STOP fait échouer la tâche Airflow.
    SELECT 1 / 0;
\endif
