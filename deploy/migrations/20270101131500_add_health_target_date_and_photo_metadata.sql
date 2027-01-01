-- Additive migration: add target_date to health.weight_target and metadata_json to health.photo_metadata.
--
-- migrate:up

ALTER TABLE health.weight_target
    ADD COLUMN IF NOT EXISTS target_date date;

COMMENT ON COLUMN health.weight_target.target_date IS 'Goal attainment date for the weight target period beginning at ts_utc.';

ALTER TABLE health.photo_metadata
    ADD COLUMN IF NOT EXISTS metadata_json jsonb;

COMMENT ON COLUMN health.photo_metadata.metadata_json IS 'Scraped image and EXIF metadata excluding raw binary blobs and GPS coordinates.';

-- migrate:down

ALTER TABLE health.photo_metadata
    DROP COLUMN IF EXISTS metadata_json;

ALTER TABLE health.weight_target
    DROP COLUMN IF EXISTS target_date;
