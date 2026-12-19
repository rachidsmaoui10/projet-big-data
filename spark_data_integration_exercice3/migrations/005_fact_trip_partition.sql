-- Migration PostgreSQL 16. A executer sans ETL ni dashboard actifs.
-- Transaction unique; la table originale n'est PAS supprimee.
BEGIN;
SET LOCAL lock_timeout = '10s';
SET LOCAL datestyle = 'ISO, YMD';
SET LOCAL maintenance_work_mem = '256MB';
LOCK TABLE dw.fact_trip IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    old_oid OID := 'dw.fact_trip'::regclass;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_class
        WHERE oid = old_oid AND relkind = 'r' AND relpersistence = 'p'
          AND relowner = current_user::regrole AND relacl IS NULL
          AND NOT relrowsecurity AND NOT relispartition
    ) THEN
        RAISE EXCEPTION 'Table source inattendue, deja partitionnee ou privileges specifiques';
    END IF;
    IF to_regclass('dw.fact_trip_before_partition') IS NOT NULL
       OR to_regclass('dw.fact_trip_partitioned') IS NOT NULL
       OR to_regclass('dw.fact_trip_id_seq') IS NOT NULL
    THEN
        RAISE EXCEPTION 'Objets de migration deja presents, intervention manuelle requise';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_constraint WHERE confrelid = old_oid AND contype = 'f'
    ) OR EXISTS (
        SELECT 1 FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
        WHERE d.classid = 'pg_rewrite'::regclass
          AND d.refclassid = 'pg_class'::regclass AND d.refobjid = old_oid
    ) OR EXISTS (
        SELECT 1 FROM pg_trigger WHERE tgrelid = old_oid AND NOT tgisinternal
    ) OR EXISTS (
        SELECT 1 FROM pg_inherits WHERE inhparent = old_oid OR inhrelid = old_oid
    ) OR EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = old_oid AND (contype IN ('u','x') OR NOT convalidated)
    ) THEN
        RAISE EXCEPTION 'Dependances/contraintes supplementaires : migration automatique refusee';
    END IF;
    IF pg_get_serial_sequence('dw.fact_trip','trip_id') IS NULL THEN
        RAISE EXCEPTION 'Sequence originale introuvable';
    END IF;
END $$;

-- LIKE conserve ordre, types, nullabilite, defaults et CHECK, pas les FK.
-- Ne pas copier IDENTITY : sous PG16 utiliser une sequence commune.
CREATE TABLE dw.fact_trip_partitioned (
    LIKE dw.fact_trip INCLUDING DEFAULTS INCLUDING CONSTRAINTS
        INCLUDING STORAGE INCLUDING COMMENTS
) PARTITION BY RANGE (source_month);
CREATE SEQUENCE dw.fact_trip_id_seq AS BIGINT;
ALTER TABLE dw.fact_trip_partitioned ALTER COLUMN trip_id
    SET DEFAULT nextval('dw.fact_trip_id_seq'::regclass);
ALTER SEQUENCE dw.fact_trip_id_seq OWNED BY dw.fact_trip_partitioned.trip_id;

DO $$
DECLARE
    m DATE;
BEGIN
    FOR m IN SELECT DISTINCT source_month FROM dw.fact_trip ORDER BY 1
    LOOP
        IF EXTRACT(DAY FROM m) <> 1 THEN
            RAISE EXCEPTION 'Mois source non normalise : %', m;
        END IF;
        EXECUTE format(
            'CREATE TABLE dw.%I PARTITION OF dw.fact_trip_partitioned FOR VALUES FROM (%L) TO (%L)',
            'fact_trip_y' || to_char(m, 'YYYY') || 'm' || to_char(m, 'MM'),
            m, (m + INTERVAL '1 month')::DATE
        );
    END LOOP;
    RAISE NOTICE 'Partitions creees';
END $$;

-- Les colonnes de LIKE ont le meme ordre que la source.
-- On copie explicitement les identifiants d'origine, sans nouvelle sequence.
INSERT INTO dw.fact_trip_partitioned SELECT * FROM dw.fact_trip;

-- Construire les index apres le chargement massif.
ALTER TABLE dw.fact_trip_partitioned
    ADD CONSTRAINT pk_fact_trip_month_id PRIMARY KEY (source_month, trip_id);
CREATE INDEX idx_fact_trip_key ON dw.fact_trip_partitioned(trip_key);
CREATE INDEX idx_fact_trip_pickup_date_hour ON dw.fact_trip_partitioned(pickup_date, pickup_hour);
CREATE INDEX idx_fact_trip_pu_location ON dw.fact_trip_partitioned(pu_location_id);
CREATE INDEX idx_fact_trip_do_location ON dw.fact_trip_partitioned(do_location_id);
CREATE INDEX idx_fact_trip_payment ON dw.fact_trip_partitioned(payment_type_id);

-- LIKE ne copie pas les cles etrangeres. Les restaurer et les valider.
DO $$
DECLARE
    fk RECORD;
BEGIN
    FOR fk IN
        SELECT conname, pg_get_constraintdef(oid) AS definition
        FROM pg_constraint
        WHERE conrelid = 'dw.fact_trip'::regclass AND contype = 'f'
    LOOP
        EXECUTE format('ALTER TABLE dw.fact_trip_partitioned ADD CONSTRAINT %I %s',
            fk.conname, fk.definition);
    END LOOP;
END $$;

-- Signature par mois sur le contenu complet et les identifiants preserves.
-- Somme de hash 64 bits : controle probabiliste, en plus des comptages.
CREATE TEMP TABLE migration_before ON COMMIT DROP AS
SELECT source_month, count(*) AS n, sum(total_amount) AS amount,
       min(trip_id) AS min_id, max(trip_id) AS max_id,
       sum(hashtextextended(row_to_json(t)::text, 0)::numeric) AS fingerprint
FROM dw.fact_trip t GROUP BY source_month;
CREATE TEMP TABLE migration_after ON COMMIT DROP AS
SELECT source_month, count(*) AS n, sum(total_amount) AS amount,
       min(trip_id) AS min_id, max(trip_id) AS max_id,
       sum(hashtextextended(row_to_json(t)::text, 0)::numeric) AS fingerprint
FROM dw.fact_trip_partitioned t GROUP BY source_month;

DO $$
DECLARE
    old_last BIGINT;
    max_id BIGINT;
BEGIN
    IF EXISTS (SELECT * FROM migration_before EXCEPT SELECT * FROM migration_after)
       OR EXISTS (SELECT * FROM migration_after EXCEPT SELECT * FROM migration_before)
    THEN
        RAISE EXCEPTION 'Discordance des signatures : rollback de la migration';
    END IF;
    EXECUTE format('SELECT last_value FROM %s',
        pg_get_serial_sequence('dw.fact_trip', 'trip_id')::regclass) INTO old_last;
    SELECT COALESCE(max(m.max_id), 0) INTO max_id FROM migration_before m;
    PERFORM setval('dw.fact_trip_id_seq', greatest(old_last, max_id, 1), true);
    RAISE NOTICE 'Signatures et sequence validees';
END $$;

TABLE migration_before;
TABLE migration_after;

-- Bascule atomique; sauvegarde locale intacte. Aucune suppression ici.
ALTER TABLE dw.fact_trip RENAME TO fact_trip_before_partition;
ALTER TABLE dw.fact_trip_partitioned RENAME TO fact_trip;
COMMIT;

ANALYZE dw.fact_trip;
