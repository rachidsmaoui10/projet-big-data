-- Migration non destructive pour le schema existant.
-- La colonne CBD existe a partir de janvier 2025 dans les fichiers TLC.
BEGIN;

ALTER TABLE dw.fact_trip
    ALTER COLUMN cbd_congestion_fee DROP NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'dw.fact_trip'::regclass
          AND conname = 'chk_cbd_required_from_2025'
    ) THEN
        ALTER TABLE dw.fact_trip
            ADD CONSTRAINT chk_cbd_required_from_2025
            CHECK (
                source_month < DATE '2025-01-01'
                OR cbd_congestion_fee IS NOT NULL
            ) NOT VALID;
    END IF;
END;
$$;

ALTER TABLE dw.fact_trip VALIDATE CONSTRAINT chk_cbd_required_from_2025;

COMMIT;
