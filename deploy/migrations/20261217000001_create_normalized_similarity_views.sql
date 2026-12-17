-- Additive migration: create dynamic similarity normalization views in enrich schema.
-- Raw similarity scores remain stored in enrich.similar_artists and enrich.similar_tracks;
-- these views normalize per-source scores dynamically as enrichment data grows.
--
-- migrate:up

CREATE OR REPLACE VIEW enrich.vw_similar_artists_normalized AS
WITH source_bounds AS (
    SELECT
        source,
        MAX(similarity_score) AS max_score
    FROM enrich.similar_artists
    WHERE similarity_score IS NOT NULL
    GROUP BY source
)
SELECT
    sa.artist_id,
    sa.source,
    sa.similar_artist_name,
    sa.similar_artist_id,
    sa.similar_mbid,
    sa.similarity_score AS raw_similarity_score,
    CASE
        WHEN sa.similarity_score IS NULL THEN 0.50::numeric(5,2)
        WHEN sb.max_score IS NULL OR sb.max_score <= 0 THEN 0.50::numeric(5,2)
        WHEN sb.max_score <= 1.0 THEN ROUND(LEAST(1.0, GREATEST(0.0, sa.similarity_score))::numeric, 2)
        ELSE ROUND(LEAST(1.0, GREATEST(0.0, sa.similarity_score / sb.max_score))::numeric, 2)
    END AS normalized_similarity_score,
    sa.fetched_at
FROM enrich.similar_artists sa
LEFT JOIN source_bounds sb ON sb.source = sa.source;

COMMENT ON VIEW enrich.vw_similar_artists_normalized IS 'Per-source dynamically normalized artist similarity scores (0.00-1.00) computed from raw enrich.similar_artists.';

CREATE OR REPLACE VIEW enrich.vw_similar_tracks_normalized AS
WITH source_bounds AS (
    SELECT
        source,
        MAX(similarity_score) AS max_score
    FROM enrich.similar_tracks
    WHERE similarity_score IS NOT NULL
    GROUP BY source
)
SELECT
    st.track_id,
    st.source,
    st.similar_title,
    st.similar_artist,
    st.similar_track_id,
    st.similar_isrc,
    st.similar_mbid,
    st.similarity_score AS raw_similarity_score,
    CASE
        WHEN st.similarity_score IS NULL THEN 0.50::numeric(5,2)
        WHEN sb.max_score IS NULL OR sb.max_score <= 0 THEN 0.50::numeric(5,2)
        WHEN sb.max_score <= 1.0 THEN ROUND(LEAST(1.0, GREATEST(0.0, st.similarity_score))::numeric, 2)
        ELSE ROUND(LEAST(1.0, GREATEST(0.0, st.similarity_score / sb.max_score))::numeric, 2)
    END AS normalized_similarity_score,
    st.fetched_at
FROM enrich.similar_tracks st
LEFT JOIN source_bounds sb ON sb.source = st.source;

COMMENT ON VIEW enrich.vw_similar_tracks_normalized IS 'Per-source dynamically normalized track similarity scores (0.00-1.00) computed from raw enrich.similar_tracks.';

-- migrate:down

DROP VIEW IF EXISTS enrich.vw_similar_tracks_normalized;
DROP VIEW IF EXISTS enrich.vw_similar_artists_normalized;
