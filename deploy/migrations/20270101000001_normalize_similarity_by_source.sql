-- migrate:up

-- Normalize similarity scores within each source using PERCENT_RANK()
-- so Deezer artist matches and ListenBrainz track matches share a [0, 1] scale.

CREATE OR REPLACE VIEW enrich.vw_similar_tracks_normalized AS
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
        WHEN st.similarity_score IS NULL THEN 0.50::numeric
        ELSE ROUND(
            PERCENT_RANK() OVER (PARTITION BY st.source ORDER BY st.similarity_score)::numeric,
            2
        )
    END AS normalized_similarity_score,
    st.fetched_at
FROM enrich.similar_tracks st;

CREATE OR REPLACE VIEW enrich.vw_similar_artists_normalized AS
SELECT
    sa.artist_id,
    sa.source,
    sa.similar_artist_name,
    sa.similar_artist_id,
    sa.similar_mbid,
    sa.similarity_score AS raw_similarity_score,
    CASE
        WHEN sa.similarity_score IS NULL THEN 0.50::numeric
        ELSE ROUND(
            PERCENT_RANK() OVER (PARTITION BY sa.source ORDER BY sa.similarity_score)::numeric,
            2
        )
    END AS normalized_similarity_score,
    sa.fetched_at
FROM enrich.similar_artists sa;

-- migrate:down

CREATE OR REPLACE VIEW enrich.vw_similar_tracks_normalized AS
WITH source_bounds AS (
    SELECT similar_tracks.source,
        max(similar_tracks.similarity_score) AS max_score
    FROM enrich.similar_tracks
    WHERE similar_tracks.similarity_score IS NOT NULL
    GROUP BY similar_tracks.source
)
SELECT st.track_id,
    st.source,
    st.similar_title,
    st.similar_artist,
    st.similar_track_id,
    st.similar_isrc,
    st.similar_mbid,
    st.similarity_score AS raw_similarity_score,
    CASE
        WHEN st.similarity_score IS NULL THEN 0.50::numeric
        WHEN sb.max_score IS NULL OR sb.max_score <= 0::numeric THEN 0.50::numeric
        WHEN sb.max_score <= 1.0 THEN round(LEAST(1.0, GREATEST(0.0, st.similarity_score)), 2)
        ELSE round(LEAST(1.0, GREATEST(0.0, st.similarity_score / sb.max_score)), 2)
    END AS normalized_similarity_score,
    st.fetched_at
FROM enrich.similar_tracks st
LEFT JOIN source_bounds sb ON sb.source = st.source;

CREATE OR REPLACE VIEW enrich.vw_similar_artists_normalized AS
WITH source_bounds AS (
    SELECT similar_artists.source,
        max(similar_artists.similarity_score) AS max_score
    FROM enrich.similar_artists
    WHERE similar_artists.similarity_score IS NOT NULL
    GROUP BY similar_artists.source
)
SELECT sa.artist_id,
    sa.source,
    sa.similar_artist_name,
    sa.similar_artist_id,
    sa.similar_mbid,
    sa.similarity_score AS raw_similarity_score,
    CASE
        WHEN sa.similarity_score IS NULL THEN 0.50::numeric
        WHEN sb.max_score IS NULL OR sb.max_score <= 0::numeric THEN 0.50::numeric
        WHEN sb.max_score <= 1.0 THEN round(LEAST(1.0, GREATEST(0.0, sa.similarity_score)), 2)
        ELSE round(LEAST(1.0, GREATEST(0.0, sa.similarity_score / sb.max_score)), 2)
    END AS normalized_similarity_score,
    sa.fetched_at
FROM enrich.similar_artists sa
LEFT JOIN source_bounds sb ON sb.source = sa.source;
