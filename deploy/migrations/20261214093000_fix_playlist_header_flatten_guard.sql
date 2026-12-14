-- Allow small legitimate playlist removals (1-5 or <=20% of active playlists)
-- in staging.playlist_header_flatten while still aborting on catastrophic/partial
-- payloads (e.g. staged=0, bad IDs, or >20% missing).
--
-- migrate:up

CREATE OR REPLACE PROCEDURE staging.playlist_header_flatten(IN v_task_id integer, IN v_friendly_name text)
 LANGUAGE plpgsql
AS $procedure$
DECLARE
    v_staged_rows INTEGER;
    v_bad_ids INTEGER;
    v_missing_ids INTEGER;
    v_active_count INTEGER;
BEGIN
    UPDATE music.playlist_config SET prior_track_count = track_count;

    SELECT count(*) INTO v_staged_rows
    FROM staging.api_imports src
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
        THEN src.payload->'items' ELSE '[]'::jsonb END
    ) AS item
    WHERE task_id = v_task_id AND (item->>'id') IS NOT NULL;

    SELECT count(*) INTO v_bad_ids
    FROM staging.api_imports src
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
        THEN src.payload->'items' ELSE '[]'::jsonb END
    ) AS item
    WHERE task_id = v_task_id AND (item->>'id') IS NOT NULL
      AND (item->>'id') !~ '^[A-Za-z0-9]{22}$';

    INSERT INTO music.playlist_config (
        playlist_id, playlist_name, playlist_description, track_count,
        last_verified_utc, is_active
    )
    SELECT playlist_id, playlist_name, playlist_description, track_count,
        last_verified_utc, is_active
    FROM (
        SELECT (item->>'id') AS playlist_id,
            (item->>'name') as playlist_name,
            (item->>'description') as playlist_description,
            (item->'tracks'->>'total')::NUMERIC(4,0) as track_count,
            CURRENT_TIMESTAMP as last_verified_utc,
            TRUE as is_active,
            ROW_NUMBER() OVER (
                PARTITION BY (item->>'id') ORDER BY event_time_utc desc
            ) as row_num
        FROM staging.api_imports src
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
            THEN src.payload->'items' ELSE '[]'::jsonb END
        ) AS item
        WHERE task_id = v_task_id AND (item->>'id') IS NOT NULL
    ) AS source_data
    WHERE row_num = 1
    ON CONFLICT (playlist_id)
    DO UPDATE SET playlist_name = EXCLUDED.playlist_name,
        playlist_description = EXCLUDED.playlist_description,
        track_count = EXCLUDED.track_count,
        last_verified_utc = EXCLUDED.last_verified_utc,
        is_active = TRUE
    WHERE (music.playlist_config.playlist_name IS DISTINCT FROM EXCLUDED.playlist_name OR
    music.playlist_config.playlist_description IS DISTINCT FROM EXCLUDED.playlist_description OR
    music.playlist_config.track_count IS DISTINCT FROM EXCLUDED.track_count
    or NOT music.playlist_config.is_active);

    SELECT count(*) INTO v_active_count
    FROM music.playlist_config pc
    WHERE pc.is_active;

    SELECT count(*) INTO v_missing_ids
    FROM music.playlist_config pc
    WHERE pc.is_active AND NOT EXISTS (
        SELECT 1 FROM staging.api_imports src
                          CROSS JOIN LATERAL jsonb_array_elements(
                CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
                         THEN src.payload->'items' ELSE '[]'::jsonb END
                                             ) AS item
        WHERE src.task_id = v_task_id AND (item->>'id') = pc.playlist_id
    );

    IF v_staged_rows = 0
       OR v_bad_ids > 0
       OR (v_active_count > 0 AND v_missing_ids > GREATEST(5, (v_active_count * 20) / 100)) THEN
        INSERT INTO logging.application_events (event_category, event_description, error_text)
        VALUES ('SPROC GUARD', v_friendly_name,
                format('playlist_header_flatten aborted: staged=%s bad=%s missing=%s active=%s (000-001 AC-5/AC-8)',
                       v_staged_rows, v_bad_ids, v_missing_ids, v_active_count));
        RAISE EXCEPTION 'playlist_header_flatten: incomplete payload (staged=%, bad=%, missing=%, active=%) — no deletes (000-001)',
            v_staged_rows, v_bad_ids, v_missing_ids, v_active_count;
    END IF;

    UPDATE music.playlist_config set is_active = FALSE
    WHERE is_active AND playlist_id NOT IN (
        SELECT DISTINCT (item->>'id') FROM staging.api_imports src
                                               CROSS JOIN LATERAL jsonb_array_elements(
                CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
                         THEN src.payload->'items' ELSE '[]'::jsonb END
                                                                  ) AS item
        WHERE src.task_id = v_task_id AND (item->>'id') IS NOT NULL
    );

    DELETE FROM music.playlist_relationships pr
    WHERE pr.child_playlist_id in (SELECT DISTINCT playlist_id FROM music.playlist_config WHERE not is_active);

    UPDATE api_services.function_library
    SET value_recency = CURRENT_TIMESTAMP
    WHERE friendly_name = v_friendly_name;

    CALL staging.json_sampling(v_task_id, v_friendly_name);

    DELETE FROM staging.api_imports WHERE task_id = v_task_id;

END;
$procedure$;

-- migrate:down

CREATE OR REPLACE PROCEDURE staging.playlist_header_flatten(IN v_task_id integer, IN v_friendly_name text)
 LANGUAGE plpgsql
AS $procedure$
DECLARE
    v_staged_rows INTEGER;
    v_bad_ids INTEGER;
    v_missing_ids INTEGER;
BEGIN
    UPDATE music.playlist_config SET prior_track_count = track_count;
   SELECT count(*) INTO v_staged_rows
    FROM staging.api_imports src
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
        THEN src.payload->'items' ELSE '[]'::jsonb END
    ) AS item
    WHERE task_id = v_task_id AND (item->>'id') IS NOT NULL;

    SELECT count(*) INTO v_bad_ids
    FROM staging.api_imports src
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
        THEN src.payload->'items' ELSE '[]'::jsonb END
    ) AS item
    WHERE task_id = v_task_id AND (item->>'id') IS NOT NULL
      AND (item->>'id') !~ '^[A-Za-z0-9]{22}$';

    INSERT INTO music.playlist_config (
        playlist_id, playlist_name, playlist_description, track_count,
        last_verified_utc, is_active
    )
    SELECT playlist_id, playlist_name, playlist_description, track_count,
        last_verified_utc, is_active
    FROM (
        SELECT (item->>'id') AS playlist_id,
            (item->>'name') as playlist_name,
            (item->>'description') as playlist_description,
            (item->'tracks'->>'total')::NUMERIC(4,0) as track_count,
            CURRENT_TIMESTAMP as last_verified_utc,
            TRUE as is_active,
            ROW_NUMBER() OVER (
                PARTITION BY (item->>'id') ORDER BY event_time_utc desc
            ) as row_num
        FROM staging.api_imports src
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
            THEN src.payload->'items' ELSE '[]'::jsonb END
        ) AS item
        WHERE task_id = v_task_id AND (item->>'id') IS NOT NULL
    ) AS source_data
    WHERE row_num = 1
    ON CONFLICT (playlist_id)
    DO UPDATE SET playlist_name = EXCLUDED.playlist_name,
        playlist_description = EXCLUDED.playlist_description,
        track_count = EXCLUDED.track_count,
        last_verified_utc = EXCLUDED.last_verified_utc,
        is_active = TRUE
    WHERE (music.playlist_config.playlist_name IS DISTINCT FROM EXCLUDED.playlist_name OR
    music.playlist_config.playlist_description IS DISTINCT FROM EXCLUDED.playlist_description OR
    music.playlist_config.track_count IS DISTINCT FROM EXCLUDED.track_count
    or NOT music.playlist_config.is_active);

    SELECT count(*) INTO v_missing_ids
    FROM music.playlist_config pc
    WHERE pc.is_active AND NOT EXISTS (
        SELECT 1 FROM staging.api_imports src
                          CROSS JOIN LATERAL jsonb_array_elements(
                CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
                         THEN src.payload->'items' ELSE '[]'::jsonb END
                                             ) AS item
        WHERE src.task_id = v_task_id AND (item->>'id') = pc.playlist_id
    );

    IF v_staged_rows = 0 OR v_bad_ids > 0 OR v_missing_ids > 0 THEN
        INSERT INTO logging.application_events (event_category, event_description, error_text)
        VALUES ('SPROC GUARD', v_friendly_name,
                format('playlist_header_flatten aborted: staged=%s bad=%s missing=%s (000-001 AC-5/AC-8)',
                       v_staged_rows, v_bad_ids, v_missing_ids));
        RAISE EXCEPTION 'playlist_header_flatten: incomplete payload (staged=%, bad=%, missing=%) — no deletes (000-001)', v_staged_rows, v_bad_ids, v_missing_ids;
    END IF;

    UPDATE music.playlist_config set is_active = FALSE
    WHERE is_active AND playlist_id NOT IN (
        SELECT DISTINCT (item->>'id') FROM staging.api_imports src
                                               CROSS JOIN LATERAL jsonb_array_elements(
                CASE WHEN jsonb_typeof(src.payload->'items') = 'array'
                         THEN src.payload->'items' ELSE '[]'::jsonb END
                                                                  ) AS item
        WHERE src.task_id = v_task_id AND (item->>'id') IS NOT NULL
    );

    DELETE FROM music.playlist_relationships pr
    WHERE pr.child_playlist_id in (SELECT DISTINCT playlist_id FROM music.playlist_config WHERE not is_active);

    UPDATE api_services.function_library
    SET value_recency = CURRENT_TIMESTAMP
    WHERE friendly_name = v_friendly_name;

    CALL staging.json_sampling(v_task_id, v_friendly_name);

    DELETE FROM staging.api_imports WHERE task_id = v_task_id;

END;
$procedure$;
