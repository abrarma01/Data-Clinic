-- =====================================================================
-- sql/init_schemas.sql                                         [Owner: E2]
-- Centralized DQ platform - PostgreSQL DDL (container: postgres-dw)
-- Idempotent: safe to run on every container start (IF NOT EXISTS).
-- Schemas: curated (clean data) | quarantine (rejected rows) | audit (runs)
-- NOTE: the DQ engine upserts by primary key, so re-running a batch
--       (Airflow Clear/Rerun) never duplicates rows in curated.*.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS curated;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS audit;

-- ---------------------------------------------------------------------
-- curated.*  (one table per source pipeline; metadata columns kept)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS curated.patients (
    patient_id           TEXT PRIMARY KEY,
    birth_date           DATE        NOT NULL,
    age                  INTEGER     NOT NULL CHECK (age >= 0 AND age <= 120),
    gender               CHAR(1)     NOT NULL CHECK (gender IN ('M', 'F')),
    first_name           TEXT        NOT NULL,
    last_name            TEXT        NOT NULL,
    city                 TEXT,
    state                TEXT,
    healthcare_expenses  NUMERIC(16,2) NOT NULL CHECK (healthcare_expenses >= 0),
    source_pipeline      TEXT        NOT NULL,
    batch_id             TEXT        NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS curated.lab_results (
    lab_id               TEXT PRIMARY KEY,
    patient_id           TEXT        NOT NULL REFERENCES curated.patients (patient_id),
    encounter_id         TEXT,
    test_date            DATE        NOT NULL,
    loinc_code           TEXT,
    test_name            TEXT        NOT NULL,
    result_value         NUMERIC(14,4) NOT NULL,
    units                TEXT,
    source_pipeline      TEXT        NOT NULL,
    batch_id             TEXT        NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS curated.admissions (
    admission_id            TEXT PRIMARY KEY,
    patient_id              TEXT      NOT NULL REFERENCES curated.patients (patient_id),
    admission_date          TIMESTAMP NOT NULL,
    discharge_date          TIMESTAMP NOT NULL,
    encounter_class         TEXT,
    department_description  TEXT,
    total_claim_cost        NUMERIC(16,2),
    source_pipeline         TEXT        NOT NULL,
    batch_id                TEXT        NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_discharge_after_admission CHECK (discharge_date >= admission_date)
);

CREATE INDEX IF NOT EXISTS idx_lab_results_patient ON curated.lab_results (patient_id);
CREATE INDEX IF NOT EXISTS idx_admissions_patient  ON curated.admissions  (patient_id);
CREATE INDEX IF NOT EXISTS idx_patients_batch      ON curated.patients (batch_id);

-- ---------------------------------------------------------------------
-- quarantine.rejected_records  (one row per rejected source record)
-- failed_rule = primary rule that rejected the record
--   (null_check | schema_check | range_check | duplicate_check |
--    referential_integrity); rejection_reason lists ALL reasons.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quarantine.rejected_records (
    id                BIGSERIAL PRIMARY KEY,
    source_pipeline   TEXT        NOT NULL,
    batch_id          TEXT        NOT NULL,
    record_key        TEXT,
    row_number        INTEGER,
    failed_rule       TEXT        NOT NULL,
    rejection_reason  TEXT        NOT NULL,
    raw_payload       JSONB       NOT NULL,
    detected_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_rejected_source_batch ON quarantine.rejected_records (source_pipeline, batch_id);
CREATE INDEX IF NOT EXISTS idx_rejected_rule         ON quarantine.rejected_records (failed_rule);
CREATE INDEX IF NOT EXISTS idx_rejected_detected_at  ON quarantine.rejected_records (detected_at DESC);

-- ---------------------------------------------------------------------
-- audit.pipeline_runs  (one row per DQ run, including failed runs/retries)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id               TEXT PRIMARY KEY,
    source_pipeline      TEXT        NOT NULL,
    batch_id             TEXT        NOT NULL,
    status               TEXT        NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
    error_type           TEXT,
    error_message        TEXT,
    total_records        INTEGER     NOT NULL DEFAULT 0,
    valid_records        INTEGER     NOT NULL DEFAULT 0,
    rejected_records     INTEGER     NOT NULL DEFAULT 0,
    rejection_rate       DOUBLE PRECISION NOT NULL DEFAULT 0,
    max_rejection_rate   DOUBLE PRECISION,
    duration_seconds     DOUBLE PRECISION,
    errors_by_rule       JSONB,
    started_at           TIMESTAMPTZ NOT NULL,
    finished_at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_runs_source_batch ON audit.pipeline_runs (source_pipeline, batch_id);
CREATE INDEX IF NOT EXISTS idx_runs_finished_at  ON audit.pipeline_runs (finished_at DESC);

-- ---------------------------------------------------------------------
-- Convenience views for Grafana (E4)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW quarantine.v_rejections_by_rule AS
SELECT source_pipeline,
       batch_id,
       failed_rule,
       COUNT(*)         AS rejected_count,
       MAX(detected_at) AS last_detected_at
FROM quarantine.rejected_records
GROUP BY source_pipeline, batch_id, failed_rule;

CREATE OR REPLACE VIEW audit.v_latest_run_per_source AS
SELECT DISTINCT ON (source_pipeline) *
FROM audit.pipeline_runs
ORDER BY source_pipeline, finished_at DESC;

CREATE OR REPLACE VIEW quarantine.v_recent_rejections AS
SELECT id,
       source_pipeline,
       batch_id,
       record_key,
       row_number,
       failed_rule,
       rejection_reason,
       raw_payload,
       detected_at
FROM quarantine.rejected_records
ORDER BY detected_at DESC, id DESC;

CREATE OR REPLACE VIEW audit.v_pipeline_health_summary AS
SELECT source_pipeline,
       COUNT(*) AS total_runs,
       COUNT(*) FILTER (WHERE status = 'SUCCESS') AS successful_runs,
       COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_runs,
       ROUND((AVG(rejection_rate) * 100)::numeric, 2) AS avg_rejection_pct,
       ROUND(AVG(duration_seconds)::numeric, 3) AS avg_duration_sec,
       MAX(started_at) AS last_run_at
FROM audit.pipeline_runs
GROUP BY source_pipeline;
