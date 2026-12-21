-- Additive migration: archive the last successful and last failed JSON payload
-- per import/flatten task so provider schema or paging changes can be diagnosed
-- even after staging.api_imports has been cleared.
--
-- migrate:up

CREATE TABLE IF NOT EXISTS staging.api_import_archive (
    task_id           INTEGER     NOT NULL,
    outcome           TEXT        NOT NULL CHECK (outcome IN ('success', 'failure')),
    task_name         TEXT,
    api_function_name TEXT,
    captured_at_utc   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload           JSONB       NOT NULL,
    payload_pages     INTEGER,
    error_text        TEXT,
    PRIMARY KEY (task_id, outcome)
);

COMMENT ON TABLE staging.api_import_archive IS
    'Bounded archive (max 2 rows per task_id: latest success and latest failure) of full extracted JSON payloads for import/flatten diagnostics.';
COMMENT ON COLUMN staging.api_import_archive.outcome IS
    'success or failure (validation, staging load, or flatten SPROC failure).';
COMMENT ON COLUMN staging.api_import_archive.payload IS
    'Full JSON payload returned by the extractor (all pages wrapped as a JSON array).';
COMMENT ON COLUMN staging.api_import_archive.payload_pages IS
    'Number of top-level pages/items in payload when json_data was a list/tuple.';
COMMENT ON COLUMN staging.api_import_archive.error_text IS
    'Failure reason when outcome = failure; NULL when outcome = success.';

-- migrate:down

DROP TABLE IF EXISTS staging.api_import_archive;
