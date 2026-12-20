BEGIN;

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
