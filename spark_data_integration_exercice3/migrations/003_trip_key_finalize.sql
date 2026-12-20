-- Etape 2 : seulement apres republication de tous les mois existants.
-- Si une ancienne ligne manque encore de cle, la transaction echoue.
BEGIN;

ALTER TABLE dw.fact_trip VALIDATE CONSTRAINT chk_trip_key_format;

ALTER TABLE dw.fact_trip ALTER COLUMN trip_key SET NOT NULL;

CREATE INDEX IF NOT EXISTS idx_trip_key ON dw.fact_trip(trip_key);

COMMIT;
