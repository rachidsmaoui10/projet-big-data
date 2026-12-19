-- Etape 1 : preparer une table existante sans recalcul approximatif.
-- Les anciennes lignes restent nulles jusqu'a leur republication par Spark.
BEGIN;

ALTER TABLE dw.fact_trip ADD COLUMN IF NOT EXISTS trip_key TEXT;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'dw.fact_trip'::regclass
          AND conname = 'chk_trip_key_format'
    ) THEN
        ALTER TABLE dw.fact_trip
            ADD CONSTRAINT chk_trip_key_format
            CHECK (trip_key IS NOT NULL AND trip_key ~ '^[0-9a-f]{64}$')
            NOT VALID;
    END IF;
END;
$$;

COMMIT;
