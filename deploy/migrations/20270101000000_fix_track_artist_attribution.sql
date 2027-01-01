-- migrate:up

-- Fix track artist attribution across staging procedures and prioritize
-- healing Various Artists (0LyfQWJT6nXafLPZqxe9Of) rows on make_recs playlists.

CREATE OR REPLACE PROCEDURE staging.flatten_now_playing()
 LANGUAGE plpgsql
AS $procedure$
DECLARE
    v_api_function_name TEXT := 'now_playing';
    v_error_message TEXT;
BEGIN
    BEGIN
        INSERT INTO staging.stg_listen_history (
            track_id,
            track_name,
            album_id,
            album_name,
            artist_id,
            artist_name,
            popularity,
            duration_ms,
            incoming_isrc,
            available_market_count,
            available_in_usa,
            context_type,
            context_uri,
            played_at_utc,
            track_release,
            track_release_precision
        )
        SELECT
            src.payload->'item'->>'id' AS track_id,
            src.payload->'item'->>'name' AS track_name,
            src.payload->'item'->'album'->>'id' AS album_id,
            src.payload->'item'->'album'->>'name' AS album_name,
            src.payload->'item'->'artists'->0->>'id' AS artist_id,
            src.payload->'item'->'artists'->0->>'name' AS artist_name,
            (src.payload->'item'->>'popularity')::int AS popularity,
            (src.payload->'item'->>'duration_ms')::int AS duration_ms,
            src.payload->'item'->'external_ids'->>'isrc' AS incoming_isrc,
            jsonb_array_length(src.payload->'item'->'album'->'available_markets') AS available_market_count,
            (
                SELECT 'US' = ANY(
                    ARRAY(
                        SELECT jsonb_array_elements_text(src.payload->'item'->'album'->'available_markets')
                    )
                )
            ) AS available_in_usa,
            src.payload->'context'->>'type' AS context_type,
            src.payload->'context'->>'uri' AS context_uri,
            to_timestamp((src.payload->>'timestamp')::bigint / 1000.0) AS played_at_utc,
            src.payload->'item'->'album'->>'release_date' AS track_release,
            src.payload->'item'->'album'->>'release_date_precision' AS track_release_precision
        FROM staging.api_imports src
        WHERE src.api_function_name = v_api_function_name AND (src.payload->'item'->>'id') IS NOT NULL
        ON CONFLICT (track_id, played_at_utc)
        DO UPDATE SET
            track_name = EXCLUDED.track_name,
            album_id = EXCLUDED.album_id,
            album_name = EXCLUDED.album_name,
            artist_id = EXCLUDED.artist_id,
            artist_name = EXCLUDED.artist_name,
            popularity = EXCLUDED.popularity,
            duration_ms = EXCLUDED.duration_ms,
            incoming_isrc = EXCLUDED.incoming_isrc,
            available_market_count = EXCLUDED.available_market_count,
            available_in_usa = EXCLUDED.available_in_usa,
            context_type = EXCLUDED.context_type,
            context_uri = EXCLUDED.context_uri;

        INSERT INTO music.all_tracks (
            track_id,
            track_name,
            track_name_clean,
            track_name_search,
            track_isrc,
            artist_id,
            artist_display_name,
            album_id,
            release_date,
            available_in_us,
            total_markets,
            popularity,
            duration_ms,
            updated_at_utc
        )
        SELECT DISTINCT
            track_id,
            track_name,
            track_name_clean,
            track_name_search,
            track_isrc,
            artist_id,
            artist_display_name,
            album_id,
            release_date,
            available_in_us,
            total_markets,
            popularity,
            duration_ms,
            updated_at_utc
        FROM staging.vw_track_inserts_from_listen_history d
        ON CONFLICT (track_id)
        DO UPDATE SET
            artist_id = CASE
                WHEN EXCLUDED.artist_id IS NOT NULL
                 AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
                THEN EXCLUDED.artist_id
                ELSE music.all_tracks.artist_id
            END,
            artist_display_name = CASE
                WHEN EXCLUDED.artist_id IS NOT NULL
                 AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
                THEN EXCLUDED.artist_display_name
                ELSE music.all_tracks.artist_display_name
            END,
            track_name_clean = EXCLUDED.track_name_clean,
            track_name_search = EXCLUDED.track_name_search,
            release_date = EXCLUDED.release_date,
            available_in_us = EXCLUDED.available_in_us,
            total_markets = EXCLUDED.total_markets,
            popularity = EXCLUDED.popularity,
            duration_ms = EXCLUDED.duration_ms,
            updated_at_utc = GREATEST(music.all_tracks.updated_at_utc, EXCLUDED.updated_at_utc)
        WHERE (
            (music.all_tracks.artist_id = '0LyfQWJT6nXafLPZqxe9Of'
             AND EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of')
            OR (
                (
                    music.all_tracks.artist_id IS DISTINCT FROM EXCLUDED.artist_id
                    OR music.all_tracks.artist_display_name IS DISTINCT FROM EXCLUDED.artist_display_name
                    OR music.all_tracks.track_name_clean IS DISTINCT FROM EXCLUDED.track_name_clean
                    OR music.all_tracks.track_name_search IS DISTINCT FROM EXCLUDED.track_name_search
                    OR music.all_tracks.release_date IS DISTINCT FROM EXCLUDED.release_date
                    OR music.all_tracks.available_in_us IS DISTINCT FROM EXCLUDED.available_in_us
                    OR music.all_tracks.total_markets IS DISTINCT FROM EXCLUDED.total_markets
                    OR music.all_tracks.popularity IS DISTINCT FROM EXCLUDED.popularity
                    OR music.all_tracks.duration_ms IS DISTINCT FROM EXCLUDED.duration_ms
                )
                AND music.all_tracks.updated_at_utc < EXCLUDED.updated_at_utc
            )
        );

        INSERT INTO music.all_artists (
            artist_id,
            artist_name,
            artist_name_search,
            updated_at_utc
        )
        SELECT DISTINCT
            artist_id,
            artist_name,
            artist_name_search,
            updated_at_utc
        FROM staging.vw_artist_inserts
        ON CONFLICT (artist_id)
        DO UPDATE SET
            artist_name = EXCLUDED.artist_name,
            artist_name_search = EXCLUDED.artist_name_search,
            updated_at_utc = EXCLUDED.updated_at_utc
        WHERE (music.all_artists.updated_at_utc < EXCLUDED.updated_at_utc AND
            (music.all_artists.artist_name IS DISTINCT FROM EXCLUDED.artist_name OR
            music.all_artists.artist_name_search IS DISTINCT FROM EXCLUDED.artist_name_search));

        INSERT INTO music.all_albums (
            album_id,
            album_name,
            album_name_clean,
            album_name_search,
            updated_at_utc
        )
        SELECT DISTINCT
            album_id,
            album_name,
            album_name_clean,
            album_name_search,
            updated_at_utc
        FROM staging.vw_album_inserts
        ON CONFLICT (album_id)
        DO UPDATE SET
            album_name = EXCLUDED.album_name,
            album_name_clean = EXCLUDED.album_name_clean,
            album_name_search = EXCLUDED.album_name_search,
            updated_at_utc = EXCLUDED.updated_at_utc
        WHERE (music.all_albums.updated_at_utc < EXCLUDED.updated_at_utc AND
            (music.all_albums.album_name IS DISTINCT FROM EXCLUDED.album_name OR
            music.all_albums.album_name_clean IS DISTINCT FROM EXCLUDED.album_name_clean OR
            music.all_albums.album_name_search IS DISTINCT FROM EXCLUDED.album_name_search));

        DELETE FROM staging.api_imports WHERE api_function_name = v_api_function_name;

        DELETE FROM staging.stg_now_playing;

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS v_error_message = MESSAGE_TEXT;
            INSERT INTO logging.application_events (event_category, event_description, error_text)
            VALUES ('SPROC ERROR', v_api_function_name, v_error_message);
    END;
END;
$procedure$;

CREATE OR REPLACE PROCEDURE staging.listen_history_flatten(IN v_task_id integer, IN v_friendly_name text)
 LANGUAGE plpgsql
AS $procedure$
DECLARE
BEGIN
    INSERT INTO staging.stg_listen_history (
        track_id,
        track_name,
        album_id,
        album_name,
        artist_id,
        artist_name,
        popularity,
        duration_ms,
        incoming_isrc,
        available_market_count,
        available_in_usa,
        context_type,
        context_uri,
        played_at_utc,
        track_release,
        track_release_precision
    )
    SELECT
        track_id,
        track_name,
        album_id,
        album_name,
        artist_id,
        artist_name,
        popularity,
        duration_ms,
        incoming_isrc,
        available_market_count,
        available_in_usa,
        context_type,
        context_uri,
        played_at_utc,
        track_release,
        track_release_precision
    FROM (
        SELECT
            item->'track'->>'id' AS track_id,
            item->'track'->>'name' AS track_name,
            item->'track'->'album'->>'id' AS album_id,
            item->'track'->'album'->>'name' AS album_name,
            item->'track'->'artists'->0->>'id' AS artist_id,
            item->'track'->'artists'->0->>'name' AS artist_name,
            (item->'track'->>'popularity')::int AS popularity,
            (item->'track'->>'duration_ms')::int AS duration_ms,
            item->'track'->'external_ids'->>'isrc' AS incoming_isrc,
            jsonb_array_length(item->'track'->'album'->'available_markets') AS available_market_count,
            (
                SELECT 'US' = ANY(
                    ARRAY(
                        SELECT jsonb_array_elements_text(item->'track'->'album'->'available_markets')
                    )
                )
            ) AS available_in_usa,
            item->'context'->>'type' AS context_type,
            item->'context'->>'uri' AS context_uri,
            (item->>'played_at')::timestamptz AS played_at_utc,
            (item->'track'->'album'->>'release_date') AS track_release,
            (item->'track'->'album'->>'release_date_precision') AS track_release_precision,
            ROW_NUMBER() OVER (
                PARTITION BY item->'track'->>'id', COALESCE(item->'context'->>'uri',''), (item->>'played_at')::timestamptz
                ORDER BY (item->'track'->>'popularity')::int desc
            ) as row_num
        FROM staging.api_imports src
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN jsonb_typeof(src.payload->'items') = 'array'
                THEN src.payload->'items'
                ELSE '[]'::jsonb
            END
        ) AS item
        WHERE task_id = v_task_id
          AND item->'track'->>'id' IS NOT NULL
    ) AS source_data
    WHERE row_num = 1
    ON CONFLICT (track_id, played_at_utc)
    DO UPDATE SET
        track_name = EXCLUDED.track_name,
        album_id = EXCLUDED.album_id,
        album_name = EXCLUDED.album_name,
        artist_id = EXCLUDED.artist_id,
        artist_name = EXCLUDED.artist_name,
        popularity = EXCLUDED.popularity,
        duration_ms = EXCLUDED.duration_ms,
        incoming_isrc = EXCLUDED.incoming_isrc,
        available_market_count = EXCLUDED.available_market_count,
        available_in_usa = EXCLUDED.available_in_usa,
        context_type = EXCLUDED.context_type,
        context_uri = EXCLUDED.context_uri;

    INSERT INTO music.listening_history (
        played_at_utc,
        isrc,
        playlist_id
    )
    SELECT
        played_at_utc,
        isrc,
        playlist_id
    FROM staging.vw_listening_history_inserts
    ON CONFLICT(played_at_utc, isrc)
    DO NOTHING;

    INSERT INTO music.all_tracks (
        track_id,
        track_name,
        track_name_clean,
        track_name_search,
        track_isrc,
        artist_id,
        artist_display_name,
        album_id,
        release_date,
        available_in_us,
        total_markets,
        popularity,
        duration_ms,
        updated_at_utc
    )
    SELECT DISTINCT
        track_id,
        track_name,
        track_name_clean,
        track_name_search,
        track_isrc,
        artist_id,
        artist_display_name,
        album_id,
        release_date,
        available_in_us,
        total_markets,
        popularity,
        duration_ms,
        updated_at_utc
    FROM staging.vw_track_inserts_from_listen_history d
    ON CONFLICT (track_id)
    DO UPDATE SET
        artist_id = CASE
            WHEN EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
            THEN EXCLUDED.artist_id
            ELSE music.all_tracks.artist_id
        END,
        artist_display_name = CASE
            WHEN EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
            THEN EXCLUDED.artist_display_name
            ELSE music.all_tracks.artist_display_name
        END,
        track_name_clean = EXCLUDED.track_name_clean,
        track_name_search = EXCLUDED.track_name_search,
        release_date = EXCLUDED.release_date,
        available_in_us = EXCLUDED.available_in_us,
        total_markets = EXCLUDED.total_markets,
        popularity = EXCLUDED.popularity,
        duration_ms = EXCLUDED.duration_ms,
        updated_at_utc = GREATEST(music.all_tracks.updated_at_utc, EXCLUDED.updated_at_utc)
    WHERE (
        (music.all_tracks.artist_id = '0LyfQWJT6nXafLPZqxe9Of'
         AND EXCLUDED.artist_id IS NOT NULL
         AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of')
        OR (
            (
                music.all_tracks.artist_id IS DISTINCT FROM EXCLUDED.artist_id
                OR music.all_tracks.artist_display_name IS DISTINCT FROM EXCLUDED.artist_display_name
                OR music.all_tracks.track_name_clean IS DISTINCT FROM EXCLUDED.track_name_clean
                OR music.all_tracks.track_name_search IS DISTINCT FROM EXCLUDED.track_name_search
                OR music.all_tracks.release_date IS DISTINCT FROM EXCLUDED.release_date
                OR music.all_tracks.available_in_us IS DISTINCT FROM EXCLUDED.available_in_us
                OR music.all_tracks.total_markets IS DISTINCT FROM EXCLUDED.total_markets
                OR music.all_tracks.popularity IS DISTINCT FROM EXCLUDED.popularity
                OR music.all_tracks.duration_ms IS DISTINCT FROM EXCLUDED.duration_ms
            )
            AND music.all_tracks.updated_at_utc < EXCLUDED.updated_at_utc
        )
    );

    INSERT INTO music.all_artists (
        artist_id,
        artist_name,
        artist_name_search,
        updated_at_utc
    )
    SELECT DISTINCT
        artist_id,
        artist_name,
        artist_name_search,
        updated_at_utc
    FROM staging.vw_artist_inserts
    ON CONFLICT (artist_id)
    DO UPDATE SET
        artist_name = EXCLUDED.artist_name,
        artist_name_search = EXCLUDED.artist_name_search,
        updated_at_utc = EXCLUDED.updated_at_utc
    WHERE (music.all_artists.updated_at_utc < EXCLUDED.updated_at_utc AND
        (music.all_artists.artist_name IS DISTINCT FROM EXCLUDED.artist_name OR
        music.all_artists.artist_name_search IS DISTINCT FROM EXCLUDED.artist_name_search));

    INSERT INTO music.all_albums (
        album_id,
        album_name,
        album_name_clean,
        album_name_search,
        updated_at_utc
    )
    SELECT DISTINCT
        album_id,
        album_name,
        album_name_clean,
        album_name_search,
        updated_at_utc
    FROM staging.vw_album_inserts
    ON CONFLICT (album_id)
    DO UPDATE SET
        album_name = EXCLUDED.album_name,
        album_name_clean = EXCLUDED.album_name_clean,
        album_name_search = EXCLUDED.album_name_search,
        updated_at_utc = EXCLUDED.updated_at_utc
    WHERE (music.all_albums.updated_at_utc < EXCLUDED.updated_at_utc AND
        (music.all_albums.album_name IS DISTINCT FROM EXCLUDED.album_name OR
        music.all_albums.album_name_clean IS DISTINCT FROM EXCLUDED.album_name_clean OR
        music.all_albums.album_name_search IS DISTINCT FROM EXCLUDED.album_name_search));

    UPDATE api_services.function_library
    SET value_recency = (SELECT MAX(played_at_utc) FROM staging.stg_listen_history)
    WHERE friendly_name = v_friendly_name;

    CALL staging.json_sampling(v_task_id, v_friendly_name);

    DELETE FROM staging.api_imports WHERE task_id = v_task_id;

    TRUNCATE staging.stg_listen_history;
END;
$procedure$;

CREATE OR REPLACE PROCEDURE staging.track_id_search_flatten(IN v_task_id integer, IN v_friendly_name text)
 LANGUAGE plpgsql
AS $procedure$
DECLARE
BEGIN
    INSERT INTO staging.stg_listen_history (
        track_id,
        track_name,
        album_id,
        album_name,
        artist_id,
        artist_name,
        popularity,
        duration_ms,
        incoming_isrc,
        available_market_count,
        available_in_usa,
        context_type,
        context_uri,
        played_at_utc,
        track_release,
        track_release_precision
    )
    SELECT
        track_id,
        track_name,
        album_id,
        album_name,
        artist_id,
        artist_name,
        popularity,
        duration_ms,
        incoming_isrc,
        available_market_count,
        available_in_usa,
        context_type,
        context_uri,
        played_at_utc,
        track_release,
        track_release_precision
    FROM (
        SELECT
            item->>'id' AS track_id,
            item->>'name' AS track_name,
            item->'album'->>'id' AS album_id,
            item->'album'->>'name' AS album_name,
            item->'artists'->0->>'id' AS artist_id,
            item->'artists'->0->>'name' AS artist_name,
            (item->>'popularity')::int AS popularity,
            (item->>'duration_ms')::int AS duration_ms,
            item->'external_ids'->>'isrc' AS incoming_isrc,
            jsonb_array_length(item->'album'->'available_markets') AS available_market_count,
            'US' = ANY (
                ARRAY (
                    SELECT jsonb_array_elements_text(
                        item->'album'->'available_markets'
                    )
                )
            ) AS available_in_usa,
            NULL as context_type,
            NULL as context_uri,
            '1980-07-18'::TIMESTAMPTZ as played_at_utc,
            item->'album'->>'release_date' AS track_release,
            item->'album'->>'release_date_precision' AS track_release_precision,
            ROW_NUMBER() OVER (
                PARTITION BY
                    item->>'id',
                    item->'external_ids'->>'isrc'
                ORDER BY
                    event_time_utc DESC
            ) AS row_num
        FROM staging.api_imports src
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN jsonb_typeof(src.payload) = 'array'
                THEN src.payload
                ELSE '[]'::jsonb
            END
        ) AS item
        WHERE task_id = v_task_id
    ) subquery
    where row_num = 1
    ON CONFLICT (track_id, played_at_utc)
    DO UPDATE SET
        track_name = EXCLUDED.track_name,
        album_id = EXCLUDED.album_id,
        album_name = EXCLUDED.album_name,
        artist_id = EXCLUDED.artist_id,
        artist_name = EXCLUDED.artist_name,
        popularity = EXCLUDED.popularity,
        duration_ms = EXCLUDED.duration_ms,
        incoming_isrc = EXCLUDED.incoming_isrc,
        available_market_count = EXCLUDED.available_market_count,
        available_in_usa = EXCLUDED.available_in_usa,
        context_type = EXCLUDED.context_type,
        context_uri = EXCLUDED.context_uri;

    INSERT INTO music.all_tracks (
        track_id,
        track_name,
        track_name_clean,
        track_name_search,
        track_isrc,
        artist_id,
        artist_display_name,
        album_id,
        release_date,
        available_in_us,
        total_markets,
        popularity,
        duration_ms,
        updated_at_utc
    )
    SELECT DISTINCT
        track_id,
        track_name,
        track_name_clean,
        track_name_search,
        track_isrc,
        artist_id,
        artist_display_name,
        album_id,
        release_date,
        available_in_us,
        total_markets,
        popularity,
        duration_ms,
        updated_at_utc
    FROM staging.vw_track_inserts_from_listen_history d
    ON CONFLICT (track_id)
    DO UPDATE SET
        artist_id = CASE
            WHEN EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
            THEN EXCLUDED.artist_id
            ELSE music.all_tracks.artist_id
        END,
        artist_display_name = CASE
            WHEN EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
            THEN EXCLUDED.artist_display_name
            ELSE music.all_tracks.artist_display_name
        END,
        track_name_clean = EXCLUDED.track_name_clean,
        track_name_search = EXCLUDED.track_name_search,
        release_date = EXCLUDED.release_date,
        available_in_us = EXCLUDED.available_in_us,
        total_markets = EXCLUDED.total_markets,
        popularity = EXCLUDED.popularity,
        duration_ms = EXCLUDED.duration_ms,
        updated_at_utc = GREATEST(music.all_tracks.updated_at_utc, EXCLUDED.updated_at_utc)
    WHERE (
        (music.all_tracks.artist_id = '0LyfQWJT6nXafLPZqxe9Of'
         AND EXCLUDED.artist_id IS NOT NULL
         AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of')
        OR (
            (
                music.all_tracks.artist_id IS DISTINCT FROM EXCLUDED.artist_id
                OR music.all_tracks.artist_display_name IS DISTINCT FROM EXCLUDED.artist_display_name
                OR music.all_tracks.track_name_clean IS DISTINCT FROM EXCLUDED.track_name_clean
                OR music.all_tracks.track_name_search IS DISTINCT FROM EXCLUDED.track_name_search
                OR music.all_tracks.release_date IS DISTINCT FROM EXCLUDED.release_date
                OR music.all_tracks.available_in_us IS DISTINCT FROM EXCLUDED.available_in_us
                OR music.all_tracks.total_markets IS DISTINCT FROM EXCLUDED.total_markets
                OR music.all_tracks.popularity IS DISTINCT FROM EXCLUDED.popularity
                OR music.all_tracks.duration_ms IS DISTINCT FROM EXCLUDED.duration_ms
            )
            AND music.all_tracks.updated_at_utc < EXCLUDED.updated_at_utc
        )
    );

    INSERT INTO music.all_artists (
        artist_id,
        artist_name,
        artist_name_search,
        updated_at_utc
    )
    SELECT DISTINCT
        artist_id,
        artist_name,
        artist_name_search,
        updated_at_utc
    FROM staging.vw_artist_inserts
    ON CONFLICT (artist_id)
    DO UPDATE SET
        artist_name = EXCLUDED.artist_name,
        artist_name_search = EXCLUDED.artist_name_search,
        updated_at_utc = EXCLUDED.updated_at_utc
    WHERE (music.all_artists.updated_at_utc < EXCLUDED.updated_at_utc AND
        (music.all_artists.artist_name IS DISTINCT FROM EXCLUDED.artist_name OR
        music.all_artists.artist_name_search IS DISTINCT FROM EXCLUDED.artist_name_search));

    INSERT INTO music.all_albums (
        album_id,
        album_name,
        album_name_clean,
        album_name_search,
        updated_at_utc
    )
    SELECT DISTINCT
        album_id,
        album_name,
        album_name_clean,
        album_name_search,
        updated_at_utc
    FROM staging.vw_album_inserts
    ON CONFLICT (album_id)
    DO UPDATE SET
        album_name = EXCLUDED.album_name,
        album_name_clean = EXCLUDED.album_name_clean,
        album_name_search = EXCLUDED.album_name_search,
        updated_at_utc = EXCLUDED.updated_at_utc
    WHERE (music.all_albums.updated_at_utc < EXCLUDED.updated_at_utc AND
        (music.all_albums.album_name IS DISTINCT FROM EXCLUDED.album_name OR
        music.all_albums.album_name_clean IS DISTINCT FROM EXCLUDED.album_name_clean OR
        music.all_albums.album_name_search IS DISTINCT FROM EXCLUDED.album_name_search));

    UPDATE api_services.function_library
    SET value_recency = CURRENT_TIMESTAMP
    WHERE friendly_name = v_friendly_name;

    CALL staging.json_sampling(v_task_id, v_friendly_name);

    DELETE FROM staging.api_imports WHERE task_id = v_task_id;

    TRUNCATE staging.stg_listen_history;
END;
$procedure$;

CREATE OR REPLACE PROCEDURE staging.flatten_playlist_details(IN list_type text DEFAULT 'auto'::text)
 LANGUAGE plpgsql
AS $procedure$
DECLARE
    v_api_function_name TEXT := 'playlist_details';
    v_error_message TEXT;
    v_bad_ids INTEGER;
BEGIN
    BEGIN
        SELECT count(*) INTO v_bad_ids
        FROM staging.api_imports r
        WHERE api_function_name = v_api_function_name
          AND left(split_part(split_part((r.payload->>'href'), '/playlists/', 2), '/tracks', 1), 22)
              !~ '^[A-Za-z0-9]{22}$';
        IF v_bad_ids > 0 THEN
            RAISE EXCEPTION 'flatten_playlist_details: % staged payload(s) with non-22-char id — aborting, no writes (000-001 AC-8)', v_bad_ids;
        END IF;

        INSERT INTO staging.stg_playlist_details (
            playlist_id, track_id, track_name, track_order, popularity,
            duration_ms, album_id, album_name, track_release,
            track_release_precision, artist_id, artist_name, incoming_isrc,
            track_markets, fetched_at_utc
        )
        SELECT
            left(split_part(split_part((r.payload->>'href'), '/playlists/', 2), '/tracks', 1), 22) AS playlist_id,
            t.track->>'id' AS track_id,
            t.track->>'name' AS track_name,
            COALESCE(
                NULLIF(split_part(split_part((r.payload->>'href'), 'offset=', 2), '&limit', 1), ''),
                '0'
            )::INTEGER + i.item_pos AS track_order,
            (t.track->>'popularity')::INT AS popularity,
            (t.track->>'duration_ms')::INT AS duration_ms,
            t.track->'album'->>'id' AS album_id,
            t.track->'album'->>'name' AS album_name,
            (t.track->'album'->>'release_date') AS track_release,
            t.track->'album'->>'release_date_precision' AS track_release_precision,
            t.track->'artists'->0->>'id' AS artist_id,
            t.track->'artists'->0->>'name' AS artist_name,
            t.track->'external_ids'->>'isrc' AS incoming_isrc,
            ARRAY(
                SELECT jsonb_array_elements_text(t.track->'available_markets')
            ) AS track_markets,
            now() as fetched_at_utc
        FROM staging.api_imports r
        CROSS JOIN LATERAL jsonb_array_elements(r.payload->'items')
            WITH ORDINALITY AS i(item, item_pos)
        CROSS JOIN LATERAL (
            SELECT i.item->'track' AS track
        ) t
        WHERE api_function_name = v_api_function_name
        and t.track IS NOT NULL;

        INSERT INTO music.all_tracks (
            track_id,
            track_name,
            track_name_clean,
            track_name_search,
            track_isrc,
            artist_id,
            artist_display_name,
            album_id,
            release_date,
            available_in_us,
            total_markets,
            popularity,
            duration_ms,
            updated_at_utc
        )
        SELECT DISTINCT
            track_id,
            track_name,
            track_name_clean,
            track_name_search,
            track_isrc,
            artist_id,
            artist_display_name,
            album_id,
            release_date,
            available_in_us,
            total_markets,
            popularity,
            duration_ms,
            updated_at_utc
        FROM staging.vw_track_inserts d
        ON CONFLICT (track_id)
        DO UPDATE SET
            artist_id = CASE
                WHEN EXCLUDED.artist_id IS NOT NULL
                 AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
                THEN EXCLUDED.artist_id
                ELSE music.all_tracks.artist_id
            END,
            artist_display_name = CASE
                WHEN EXCLUDED.artist_id IS NOT NULL
                 AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
                THEN EXCLUDED.artist_display_name
                ELSE music.all_tracks.artist_display_name
            END,
            track_name_clean = EXCLUDED.track_name_clean,
            track_name_search = EXCLUDED.track_name_search,
            release_date = EXCLUDED.release_date,
            available_in_us = EXCLUDED.available_in_us,
            total_markets = EXCLUDED.total_markets,
            popularity = EXCLUDED.popularity,
            duration_ms = EXCLUDED.duration_ms,
            updated_at_utc = GREATEST(music.all_tracks.updated_at_utc, EXCLUDED.updated_at_utc)
        WHERE (
            (music.all_tracks.artist_id = '0LyfQWJT6nXafLPZqxe9Of'
             AND EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of')
            OR (
                (
                    music.all_tracks.artist_id IS DISTINCT FROM EXCLUDED.artist_id
                    OR music.all_tracks.artist_display_name IS DISTINCT FROM EXCLUDED.artist_display_name
                    OR music.all_tracks.track_name_clean IS DISTINCT FROM EXCLUDED.track_name_clean
                    OR music.all_tracks.track_name_search IS DISTINCT FROM EXCLUDED.track_name_search
                    OR music.all_tracks.release_date IS DISTINCT FROM EXCLUDED.release_date
                    OR music.all_tracks.available_in_us IS DISTINCT FROM EXCLUDED.available_in_us
                    OR music.all_tracks.total_markets IS DISTINCT FROM EXCLUDED.total_markets
                    OR music.all_tracks.popularity IS DISTINCT FROM EXCLUDED.popularity
                    OR music.all_tracks.duration_ms IS DISTINCT FROM EXCLUDED.duration_ms
                )
                AND music.all_tracks.updated_at_utc < EXCLUDED.updated_at_utc
            )
        );

        INSERT INTO music.all_artists (
            artist_id,
            artist_name,
            artist_name_search,
            updated_at_utc
        )
        SELECT DISTINCT
            artist_id,
            artist_name,
            artist_name_search,
            updated_at_utc
        FROM staging.vw_artist_inserts
        ON CONFLICT (artist_id)
        DO UPDATE SET
            artist_name = EXCLUDED.artist_name,
            artist_name_search = EXCLUDED.artist_name_search,
            updated_at_utc = EXCLUDED.updated_at_utc
        WHERE (music.all_artists.updated_at_utc < EXCLUDED.updated_at_utc AND
            (music.all_artists.artist_name IS DISTINCT FROM EXCLUDED.artist_name OR
            music.all_artists.artist_name_search IS DISTINCT FROM EXCLUDED.artist_name_search));

        INSERT INTO music.all_albums (
            album_id,
            album_name,
            album_name_clean,
            album_name_search,
            updated_at_utc
        )
        SELECT DISTINCT
            album_id,
            album_name,
            album_name_clean,
            album_name_search,
            updated_at_utc
        FROM staging.vw_album_inserts
        ON CONFLICT (album_id)
        DO UPDATE SET
            album_name = EXCLUDED.album_name,
            album_name_clean = EXCLUDED.album_name_clean,
            album_name_search = EXCLUDED.album_name_search,
            updated_at_utc = EXCLUDED.updated_at_utc
        WHERE (music.all_albums.updated_at_utc < EXCLUDED.updated_at_utc AND
            (music.all_albums.album_name IS DISTINCT FROM EXCLUDED.album_name OR
            music.all_albums.album_name_clean IS DISTINCT FROM EXCLUDED.album_name_clean OR
            music.all_albums.album_name_search IS DISTINCT FROM EXCLUDED.album_name_search));

        DELETE FROM music.playlist_isrcs WHERE playlist_id in (SELECT DISTINCT playlist_id from staging.stg_playlist_details);

        IF COALESCE(list_type, '') NOT IN ('once', 'seeds') THEN
            INSERT INTO music.playlist_isrcs (
                playlist_id,
                isrc,
                track_order
            )
            SELECT
                playlist_id,
                isrc,
                track_order
            FROM staging.vw_playlist_inserts;
        END IF;

        DELETE FROM staging.api_imports WHERE api_function_name = v_api_function_name;

        DELETE FROM staging.stg_playlist_details;
    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS v_error_message = MESSAGE_TEXT;
            INSERT INTO logging.application_events (event_category, event_description, error_text)
            VALUES ('SPROC ERROR', v_api_function_name, v_error_message);
            RAISE;
    END;
END;
$procedure$;

CREATE OR REPLACE PROCEDURE staging.playlist_detail_flatten(IN v_task_id integer, IN v_friendly_name text)
 LANGUAGE plpgsql
AS $procedure$
DECLARE
BEGIN
    TRUNCATE staging.stg_playlist_details;

    INSERT INTO staging.stg_playlist_details (
        playlist_id,
        track_id,
        track_name,
        track_order,
        popularity,
        duration_ms,
        album_id,
        album_name,
        track_release,
        track_release_precision,
        artist_id,
        artist_name,
        incoming_isrc,
        track_markets,
        fetched_at_utc
    )
    SELECT
        playlist_id,
        track_id,
        track_name,
        track_order,
        popularity,
        duration_ms,
        album_id,
        album_name,
        track_release,
        track_release_precision,
        artist_id,
        artist_name,
        incoming_isrc,
        track_markets,
        fetched_at_utc
    FROM (
        SELECT
            left(split_part(split_part((r.payload->>'href'), '/playlists/', 2), '/tracks', 1),22) AS playlist_id,
            t.track->>'id' AS track_id,
            t.track->>'name' AS track_name,
            COALESCE(
                NULLIF(split_part(split_part((r.payload->>'href'), 'offset=', 2), '&limit', 1), ''),
                '0'
            )::INTEGER + i.item_pos AS track_order,
            (t.track->>'popularity')::INT AS popularity,
            (t.track->>'duration_ms')::INT AS duration_ms,
            t.track->'album'->>'id' AS album_id,
            t.track->'album'->>'name' AS album_name,
            (t.track->'album'->>'release_date') AS track_release,
            t.track->'album'->>'release_date_precision' AS track_release_precision,
            t.track->'artists'->0->>'id' AS artist_id,
            t.track->'artists'->0->>'name' AS artist_name,
            t.track->'external_ids'->>'isrc' AS incoming_isrc,
            ARRAY(
                SELECT jsonb_array_elements_text(t.track->'available_markets')
            ) AS track_markets,
            CURRENT_TIMESTAMP as fetched_at_utc,
            ROW_NUMBER() OVER (
                PARTITION BY t.track->>'id', split_part(split_part((r.payload->>'href'), '/playlists/', 2), '/tracks', 1)
                ORDER BY event_time_utc desc
            ) as row_num
        FROM staging.api_imports r
        CROSS JOIN LATERAL jsonb_array_elements(r.payload->'items')
            WITH ORDINALITY AS i(item, item_pos)
        CROSS JOIN LATERAL (
            SELECT i.item->'track' AS track
        ) t
        WHERE task_id = v_task_id
          AND t.track->>'id' IS NOT NULL
    ) AS source_data
    WHERE row_num = 1;

    INSERT INTO music.all_tracks (
        track_id,
        track_name,
        track_name_clean,
        track_name_search,
        track_isrc,
        artist_id,
        artist_display_name,
        album_id,
        release_date,
        available_in_us,
        total_markets,
        popularity,
        duration_ms,
        updated_at_utc
    )
    SELECT DISTINCT
        track_id,
        track_name,
        track_name_clean,
        track_name_search,
        track_isrc,
        artist_id,
        artist_display_name,
        album_id,
        release_date,
        available_in_us,
        total_markets,
        popularity,
        duration_ms,
        updated_at_utc
    FROM staging.vw_track_inserts d
    ON CONFLICT (track_id)
    DO UPDATE SET
        artist_id = CASE
            WHEN EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
            THEN EXCLUDED.artist_id
            ELSE music.all_tracks.artist_id
        END,
        artist_display_name = CASE
            WHEN EXCLUDED.artist_id IS NOT NULL
             AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of'
            THEN EXCLUDED.artist_display_name
            ELSE music.all_tracks.artist_display_name
        END,
        track_name_clean = EXCLUDED.track_name_clean,
        track_name_search = EXCLUDED.track_name_search,
        release_date = EXCLUDED.release_date,
        available_in_us = EXCLUDED.available_in_us,
        total_markets = EXCLUDED.total_markets,
        popularity = EXCLUDED.popularity,
        duration_ms = EXCLUDED.duration_ms,
        updated_at_utc = GREATEST(music.all_tracks.updated_at_utc, EXCLUDED.updated_at_utc)
    WHERE (
        (music.all_tracks.artist_id = '0LyfQWJT6nXafLPZqxe9Of'
         AND EXCLUDED.artist_id IS NOT NULL
         AND EXCLUDED.artist_id <> '0LyfQWJT6nXafLPZqxe9Of')
        OR (
            (
                music.all_tracks.artist_id IS DISTINCT FROM EXCLUDED.artist_id
                OR music.all_tracks.artist_display_name IS DISTINCT FROM EXCLUDED.artist_display_name
                OR music.all_tracks.track_name_clean IS DISTINCT FROM EXCLUDED.track_name_clean
                OR music.all_tracks.track_name_search IS DISTINCT FROM EXCLUDED.track_name_search
                OR music.all_tracks.release_date IS DISTINCT FROM EXCLUDED.release_date
                OR music.all_tracks.available_in_us IS DISTINCT FROM EXCLUDED.available_in_us
                OR music.all_tracks.total_markets IS DISTINCT FROM EXCLUDED.total_markets
                OR music.all_tracks.popularity IS DISTINCT FROM EXCLUDED.popularity
                OR music.all_tracks.duration_ms IS DISTINCT FROM EXCLUDED.duration_ms
            )
            AND music.all_tracks.updated_at_utc < EXCLUDED.updated_at_utc
        )
    );

    INSERT INTO music.all_artists (
        artist_id,
        artist_name,
        artist_name_search,
        updated_at_utc
    )
    SELECT DISTINCT
        artist_id,
        artist_name,
        artist_name_search,
        updated_at_utc
    FROM staging.vw_artist_inserts
    ON CONFLICT (artist_id)
    DO UPDATE SET
        artist_name = EXCLUDED.artist_name,
        artist_name_search = EXCLUDED.artist_name_search,
        updated_at_utc = EXCLUDED.updated_at_utc
    WHERE (music.all_artists.updated_at_utc < EXCLUDED.updated_at_utc AND
        (music.all_artists.artist_name IS DISTINCT FROM EXCLUDED.artist_name OR
        music.all_artists.artist_name_search IS DISTINCT FROM EXCLUDED.artist_name_search));

    INSERT INTO music.all_albums (
        album_id,
        album_name,
        album_name_clean,
        album_name_search,
        updated_at_utc
    )
    SELECT DISTINCT
        album_id,
        album_name,
        album_name_clean,
        album_name_search,
        updated_at_utc
    FROM staging.vw_album_inserts
    ON CONFLICT (album_id)
    DO UPDATE SET
        album_name = EXCLUDED.album_name,
        album_name_clean = EXCLUDED.album_name_clean,
        album_name_search = EXCLUDED.album_name_search,
        updated_at_utc = EXCLUDED.updated_at_utc
    WHERE (music.all_albums.updated_at_utc < EXCLUDED.updated_at_utc AND
        (music.all_albums.album_name IS DISTINCT FROM EXCLUDED.album_name OR
        music.all_albums.album_name_clean IS DISTINCT FROM EXCLUDED.album_name_clean OR
        music.all_albums.album_name_search IS DISTINCT FROM EXCLUDED.album_name_search));

    DELETE FROM music.playlist_isrcs WHERE playlist_id in (SELECT DISTINCT playlist_id from staging.stg_playlist_details);

    UPDATE music.playlist_config SET last_synced_utc = CURRENT_TIMESTAMP where playlist_id in (SELECT DISTINCT playlist_id from staging.stg_playlist_details);

    INSERT INTO music.playlist_isrcs (
        playlist_id,
        isrc,
        track_order
    )
    SELECT
        playlist_id,
        isrc,
        track_order
    FROM staging.vw_playlist_inserts;

    UPDATE api_services.function_library
    SET value_recency = CURRENT_TIMESTAMP
    WHERE friendly_name = v_friendly_name;

    CALL staging.json_sampling(v_task_id, v_friendly_name);

    DELETE FROM staging.api_imports WHERE task_id = v_task_id;

    DELETE FROM staging.stg_playlist_details;
END;
$procedure$;

CREATE OR REPLACE VIEW music.vw_track_id_finder AS
SELECT track_isrc
FROM (
    SELECT
        t.track_isrc,
        MIN(t.id_synced_at_utc) AS oldest_sync_at,
        BOOL_OR(t.artist_id = '0LyfQWJT6nXafLPZqxe9Of') AS has_va,
        BOOL_OR(pc.make_recs IS TRUE) AS on_rec_playlist
    FROM music.all_tracks t
    LEFT JOIN music.playlist_isrcs pi ON pi.isrc = t.track_isrc
    LEFT JOIN music.playlist_config pc ON pc.playlist_id = pi.playlist_id
    WHERE t.track_isrc IS NOT NULL
    GROUP BY t.track_isrc
) q
ORDER BY
    (on_rec_playlist AND has_va) DESC,
    has_va DESC,
    oldest_sync_at ASC NULLS FIRST;

-- migrate:down

CREATE OR REPLACE VIEW music.vw_track_id_finder AS
SELECT track_isrc
FROM (
    SELECT DISTINCT all_tracks.track_isrc,
        all_tracks.id_synced_at_utc
    FROM music.all_tracks
) subquery
ORDER BY id_synced_at_utc;
