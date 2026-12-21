-- Additive migration: create precomputed storage for unified recent activity
-- comparison (mile splits from activity_details_distance, downsampled
-- distance-aligned HR/elevation series, and nutrition lookback snapshots).
--
-- migrate:up

CREATE TABLE IF NOT EXISTS activities.activity_mile_splits (
    activity_id bigint NOT NULL REFERENCES activities.activities(activity_id) ON DELETE CASCADE,
    mile_index integer NOT NULL CHECK (mile_index >= 1),
    distance_m numeric(10, 2) NOT NULL CHECK (distance_m > 0),
    elapsed_s numeric(10, 2) NOT NULL CHECK (elapsed_s >= 0),
    pace_s_per_mi numeric(10, 2),
    avg_hr numeric(5, 1),
    is_partial boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (activity_id, mile_index)
);

CREATE INDEX IF NOT EXISTS ix_activity_mile_splits_activity
    ON activities.activity_mile_splits (activity_id, mile_index);

COMMENT ON TABLE activities.activity_mile_splits IS 'Precomputed per-mile splits derived from activities.activity_details_distance during post-processing.';
COMMENT ON COLUMN activities.activity_mile_splits.activity_id IS 'Activity identifier referencing activities.activities(activity_id).';
COMMENT ON COLUMN activities.activity_mile_splits.mile_index IS '1-based sequential mile index (the final row may be partial).';
COMMENT ON COLUMN activities.activity_mile_splits.distance_m IS 'Distance covered within this split in meters.';
COMMENT ON COLUMN activities.activity_mile_splits.elapsed_s IS 'Elapsed time spent within this split in seconds.';
COMMENT ON COLUMN activities.activity_mile_splits.pace_s_per_mi IS 'Pace for this split expressed in seconds per mile.';
COMMENT ON COLUMN activities.activity_mile_splits.avg_hr IS 'Mean heart rate in bpm across samples in this split, or NULL when unavailable.';
COMMENT ON COLUMN activities.activity_mile_splits.is_partial IS 'True when this final split is shorter than a full mile (1609.344 m).';
COMMENT ON COLUMN activities.activity_mile_splits.updated_at IS 'UTC timestamp when this split row was last computed.';

CREATE TABLE IF NOT EXISTS activities.activity_report_cache (
    activity_id bigint PRIMARY KEY REFERENCES activities.activities(activity_id) ON DELETE CASCADE,
    series_json jsonb NOT NULL DEFAULT '[]'::jsonb,
    nutrition_json jsonb NOT NULL DEFAULT '{}'::jsonb,
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE activities.activity_report_cache IS 'Precomputed per-activity report payload cache (downsampled distance-aligned HR/elevation series and nutrition lookback sums).';
COMMENT ON COLUMN activities.activity_report_cache.activity_id IS 'Activity identifier primary key referencing activities.activities(activity_id).';
COMMENT ON COLUMN activities.activity_report_cache.series_json IS 'JSONB array of downsampled (~150-300 point) distance-aligned samples (distance_m, distance_mi, heartrate_bpm, elevation_m).';
COMMENT ON COLUMN activities.activity_report_cache.nutrition_json IS 'JSONB object of pre-activity nutrition lookback sums from food.diary_entries (caffeine_2h_mg, kcal_2h, kcal_12h).';
COMMENT ON COLUMN activities.activity_report_cache.updated_at IS 'UTC timestamp when this cache record was last computed.';

-- migrate:down

DROP TABLE IF EXISTS activities.activity_report_cache;
DROP TABLE IF EXISTS activities.activity_mile_splits;
