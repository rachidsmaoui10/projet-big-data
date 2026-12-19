DO $$
DECLARE
    sid BIGINT;
BEGIN
    IF (SELECT relkind FROM pg_class WHERE oid = 'dw.fact_trip'::regclass) <> 'p'
       OR (SELECT count(*) FROM pg_inherits
           WHERE inhparent = 'dw.fact_trip'::regclass) <> 2
       OR (SELECT count(*) FROM dw.fact_trip) <> 3
       OR (SELECT count(*) FROM dw.fact_trip_y2025m01) <> 2
       OR (SELECT count(*) FROM dw.fact_trip_y2025m02) <> 1
       OR (SELECT count(*) FROM pg_constraint
           WHERE conrelid = 'dw.fact_trip'::regclass AND contype = 'f')
          <> (SELECT count(*) FROM pg_constraint
           WHERE conrelid = 'dw.fact_trip_before_partition'::regclass AND contype = 'f')
       OR EXISTS (
           SELECT * FROM dw.fact_trip EXCEPT ALL
           SELECT * FROM dw.fact_trip_before_partition
       )
       OR EXISTS (
           SELECT * FROM dw.fact_trip_before_partition EXCEPT ALL
           SELECT * FROM dw.fact_trip
       )
    THEN
        RAISE EXCEPTION 'Migration : parite des faits/partitions/contraintes invalide';
    END IF;
    -- Le prochain identifiant doit depasser la sequence historique.
    SELECT nextval('dw.fact_trip_id_seq') INTO sid;
    IF sid <= 500 THEN RAISE EXCEPTION 'Sequence non conservee'; END IF;
END $$;
SELECT tableoid::regclass AS partition, source_month, count(*) AS rows
FROM dw.fact_trip GROUP BY 1, 2 ORDER BY 2;
SELECT 'Migration de la fixture : parite exacte et sequence valides' AS test;
