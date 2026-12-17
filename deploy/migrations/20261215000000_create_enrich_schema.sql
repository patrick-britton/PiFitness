-- Additive migration: create enrich schema for external track/artist enrichment
-- and register the nightly recommendation task in tasks.task_configuration.
--
-- migrate:up

CREATE SCHEMA IF NOT EXISTS enrich;
COMMENT ON SCHEMA enrich IS 'External music enrichment payloads, crosswalks, tags, similarity edges, and popularity snapshots.';

-- 1. Raw enrichment API payloads
CREATE TABLE IF NOT EXISTS enrich.enrichment_raw (
    id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    entity_type TEXT NOT NULL CHECK (entity_type IN ('track', 'artist')),
    source_entity_id TEXT NOT NULL,
    spotify_track_id TEXT REFERENCES music.all_tracks(track_id),
    spotify_artist_id TEXT REFERENCES music.all_artists(artist_id),
    payload JSONB NOT NULL,
    http_status INTEGER,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_enrichment_raw_source_entity
    ON enrich.enrichment_raw (source, entity_type, source_entity_id, fetched_at DESC);
CREATE INDEX IF NOT EXISTS ix_enrichment_raw_track
    ON enrich.enrichment_raw (spotify_track_id)
    WHERE spotify_track_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_enrichment_raw_artist
    ON enrich.enrichment_raw (spotify_artist_id)
    WHERE spotify_artist_id IS NOT NULL;

COMMENT ON TABLE enrich.enrichment_raw IS 'Raw JSON responses fetched from external music enrichment APIs.';
COMMENT ON COLUMN enrich.enrichment_raw.id IS 'Surrogate primary key for each raw fetch record.';
COMMENT ON COLUMN enrich.enrichment_raw.source IS 'External API source identifier (e.g. musicbrainz, listenbrainz, deezer, theaudiodb, discogs).';
COMMENT ON COLUMN enrich.enrichment_raw.entity_type IS 'Entity kind fetched: track or artist.';
COMMENT ON COLUMN enrich.enrichment_raw.source_entity_id IS 'Identifier of the entity in the external source system.';
COMMENT ON COLUMN enrich.enrichment_raw.spotify_track_id IS 'Linked Spotify track_id in music.all_tracks when entity_type is track.';
COMMENT ON COLUMN enrich.enrichment_raw.spotify_artist_id IS 'Linked Spotify artist_id in music.all_artists when entity_type is artist.';
COMMENT ON COLUMN enrich.enrichment_raw.payload IS 'Full JSONB response payload returned by the external API.';
COMMENT ON COLUMN enrich.enrichment_raw.http_status IS 'HTTP status code returned by the external API.';
COMMENT ON COLUMN enrich.enrichment_raw.fetched_at IS 'UTC timestamp when the raw payload was fetched.';

-- 2. Track crosswalk
CREATE TABLE IF NOT EXISTS enrich.track_xref (
    track_id TEXT PRIMARY KEY REFERENCES music.all_tracks(track_id),
    track_isrc TEXT,
    musicbrainz_recording_id TEXT,
    musicbrainz_release_id TEXT,
    listenbrainz_recording_mbid TEXT,
    deezer_track_id BIGINT,
    theaudiodb_track_id TEXT,
    discogs_release_id BIGINT,
    match_method TEXT,
    match_confidence NUMERIC(5,4),
    enriched_at TIMESTAMPTZ,
    last_popularity_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_track_xref_mbid
    ON enrich.track_xref (musicbrainz_recording_id)
    WHERE musicbrainz_recording_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_track_xref_isrc
    ON enrich.track_xref (track_isrc)
    WHERE track_isrc IS NOT NULL;

COMMENT ON TABLE enrich.track_xref IS 'Crosswalk mapping Spotify track_id to external music database identifiers and enrichment timestamps.';
COMMENT ON COLUMN enrich.track_xref.track_id IS 'Spotify track_id primary key referencing music.all_tracks.';
COMMENT ON COLUMN enrich.track_xref.track_isrc IS 'ISRC code used for deterministic external track lookup.';
COMMENT ON COLUMN enrich.track_xref.musicbrainz_recording_id IS 'Matched MusicBrainz recording MBID.';
COMMENT ON COLUMN enrich.track_xref.musicbrainz_release_id IS 'Matched MusicBrainz release MBID.';
COMMENT ON COLUMN enrich.track_xref.listenbrainz_recording_mbid IS 'Matched ListenBrainz recording MBID.';
COMMENT ON COLUMN enrich.track_xref.deezer_track_id IS 'Matched Deezer numeric track identifier.';
COMMENT ON COLUMN enrich.track_xref.theaudiodb_track_id IS 'Matched TheAudioDB track identifier.';
COMMENT ON COLUMN enrich.track_xref.discogs_release_id IS 'Matched Discogs release identifier.';
COMMENT ON COLUMN enrich.track_xref.match_method IS 'Method used to resolve the primary crosswalk match (e.g. isrc, title_artist).';
COMMENT ON COLUMN enrich.track_xref.match_confidence IS 'Confidence score in [0, 1] for the crosswalk match.';
COMMENT ON COLUMN enrich.track_xref.enriched_at IS 'UTC timestamp of the last basic metadata enrichment.';
COMMENT ON COLUMN enrich.track_xref.last_popularity_at IS 'UTC timestamp of the last popularity stats refresh (throttled to >= 7 days).';
COMMENT ON COLUMN enrich.track_xref.updated_at IS 'UTC timestamp when this crosswalk row was last updated.';

-- 3. Artist crosswalk
CREATE TABLE IF NOT EXISTS enrich.artist_xref (
    artist_id TEXT PRIMARY KEY REFERENCES music.all_artists(artist_id),
    musicbrainz_artist_id TEXT,
    deezer_artist_id BIGINT,
    theaudiodb_artist_id TEXT,
    discogs_artist_id BIGINT,
    match_method TEXT,
    match_confidence NUMERIC(5,4),
    enriched_at TIMESTAMPTZ,
    last_popularity_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_artist_xref_mbid
    ON enrich.artist_xref (musicbrainz_artist_id)
    WHERE musicbrainz_artist_id IS NOT NULL;

COMMENT ON TABLE enrich.artist_xref IS 'Crosswalk mapping Spotify artist_id to external music database identifiers and enrichment timestamps.';
COMMENT ON COLUMN enrich.artist_xref.artist_id IS 'Spotify artist_id primary key referencing music.all_artists.';
COMMENT ON COLUMN enrich.artist_xref.musicbrainz_artist_id IS 'Matched MusicBrainz artist MBID.';
COMMENT ON COLUMN enrich.artist_xref.deezer_artist_id IS 'Matched Deezer numeric artist identifier.';
COMMENT ON COLUMN enrich.artist_xref.theaudiodb_artist_id IS 'Matched TheAudioDB artist identifier.';
COMMENT ON COLUMN enrich.artist_xref.discogs_artist_id IS 'Matched Discogs artist identifier.';
COMMENT ON COLUMN enrich.artist_xref.match_method IS 'Method used to resolve the primary artist match (e.g. name_exact, mbid).';
COMMENT ON COLUMN enrich.artist_xref.match_confidence IS 'Confidence score in [0, 1] for the artist crosswalk match.';
COMMENT ON COLUMN enrich.artist_xref.enriched_at IS 'UTC timestamp of the last basic artist metadata enrichment.';
COMMENT ON COLUMN enrich.artist_xref.last_popularity_at IS 'UTC timestamp of the last artist popularity stats refresh.';
COMMENT ON COLUMN enrich.artist_xref.updated_at IS 'UTC timestamp when this artist crosswalk row was last updated.';

-- 4. Flattened track tags
CREATE TABLE IF NOT EXISTS enrich.track_tags (
    track_id TEXT NOT NULL REFERENCES music.all_tracks(track_id),
    source TEXT NOT NULL,
    tag TEXT NOT NULL,
    weight NUMERIC(10,4),
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (track_id, source, tag)
);

CREATE INDEX IF NOT EXISTS ix_track_tags_tag
    ON enrich.track_tags (tag);

COMMENT ON TABLE enrich.track_tags IS 'Flattened genre and folksonomy tags per Spotify track from external enrichment sources.';
COMMENT ON COLUMN enrich.track_tags.track_id IS 'Spotify track_id referencing music.all_tracks.';
COMMENT ON COLUMN enrich.track_tags.source IS 'External API source that supplied the tag.';
COMMENT ON COLUMN enrich.track_tags.tag IS 'Normalized lowercase tag or genre name.';
COMMENT ON COLUMN enrich.track_tags.weight IS 'Source-supplied tag weight or vote count.';
COMMENT ON COLUMN enrich.track_tags.fetched_at IS 'UTC timestamp when the tag was last fetched.';

-- 5. Flattened artist tags
CREATE TABLE IF NOT EXISTS enrich.artist_tags (
    artist_id TEXT NOT NULL REFERENCES music.all_artists(artist_id),
    source TEXT NOT NULL,
    tag TEXT NOT NULL,
    weight NUMERIC(10,4),
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (artist_id, source, tag)
);

CREATE INDEX IF NOT EXISTS ix_artist_tags_tag
    ON enrich.artist_tags (tag);

COMMENT ON TABLE enrich.artist_tags IS 'Flattened genre and folksonomy tags per Spotify artist from external enrichment sources.';
COMMENT ON COLUMN enrich.artist_tags.artist_id IS 'Spotify artist_id referencing music.all_artists.';
COMMENT ON COLUMN enrich.artist_tags.source IS 'External API source that supplied the tag.';
COMMENT ON COLUMN enrich.artist_tags.tag IS 'Normalized lowercase tag or genre name.';
COMMENT ON COLUMN enrich.artist_tags.weight IS 'Source-supplied tag weight or vote count.';
COMMENT ON COLUMN enrich.artist_tags.fetched_at IS 'UTC timestamp when the tag was last fetched.';

-- 6. Flattened similar tracks
CREATE TABLE IF NOT EXISTS enrich.similar_tracks (
    track_id TEXT NOT NULL REFERENCES music.all_tracks(track_id),
    source TEXT NOT NULL,
    similar_title TEXT NOT NULL,
    similar_artist TEXT NOT NULL,
    similar_track_id TEXT REFERENCES music.all_tracks(track_id),
    similar_isrc TEXT,
    similar_mbid TEXT,
    similarity_score NUMERIC(10,6),
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (track_id, source, similar_artist, similar_title)
);

CREATE INDEX IF NOT EXISTS ix_similar_tracks_target
    ON enrich.similar_tracks (similar_track_id)
    WHERE similar_track_id IS NOT NULL;

COMMENT ON TABLE enrich.similar_tracks IS 'External track-to-track similarity edges flattened from enrichment responses.';
COMMENT ON COLUMN enrich.similar_tracks.track_id IS 'Source Spotify track_id referencing music.all_tracks.';
COMMENT ON COLUMN enrich.similar_tracks.source IS 'External API source that supplied the similarity edge.';
COMMENT ON COLUMN enrich.similar_tracks.similar_title IS 'Title of the similar track reported by the external source.';
COMMENT ON COLUMN enrich.similar_tracks.similar_artist IS 'Artist name of the similar track reported by the external source.';
COMMENT ON COLUMN enrich.similar_tracks.similar_track_id IS 'Resolved local Spotify track_id in music.all_tracks when matched.';
COMMENT ON COLUMN enrich.similar_tracks.similar_isrc IS 'ISRC of the similar track when provided by the source.';
COMMENT ON COLUMN enrich.similar_tracks.similar_mbid IS 'MusicBrainz recording MBID of the similar track when provided.';
COMMENT ON COLUMN enrich.similar_tracks.similarity_score IS 'Normalized similarity weight in [0, 1] or source-native score.';
COMMENT ON COLUMN enrich.similar_tracks.fetched_at IS 'UTC timestamp when the similarity edge was fetched.';

-- 7. Flattened similar artists
CREATE TABLE IF NOT EXISTS enrich.similar_artists (
    artist_id TEXT NOT NULL REFERENCES music.all_artists(artist_id),
    source TEXT NOT NULL,
    similar_artist_name TEXT NOT NULL,
    similar_artist_id TEXT REFERENCES music.all_artists(artist_id),
    similar_mbid TEXT,
    similarity_score NUMERIC(10,6),
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (artist_id, source, similar_artist_name)
);

CREATE INDEX IF NOT EXISTS ix_similar_artists_target
    ON enrich.similar_artists (similar_artist_id)
    WHERE similar_artist_id IS NOT NULL;

COMMENT ON TABLE enrich.similar_artists IS 'External artist-to-artist similarity edges flattened from enrichment responses.';
COMMENT ON COLUMN enrich.similar_artists.artist_id IS 'Source Spotify artist_id referencing music.all_artists.';
COMMENT ON COLUMN enrich.similar_artists.source IS 'External API source that supplied the similarity edge.';
COMMENT ON COLUMN enrich.similar_artists.similar_artist_name IS 'Name of the similar artist reported by the external source.';
COMMENT ON COLUMN enrich.similar_artists.similar_artist_id IS 'Resolved local Spotify artist_id in music.all_artists when matched.';
COMMENT ON COLUMN enrich.similar_artists.similar_mbid IS 'MusicBrainz artist MBID of the similar artist when provided.';
COMMENT ON COLUMN enrich.similar_artists.similarity_score IS 'Normalized similarity weight in [0, 1] or source-native score.';
COMMENT ON COLUMN enrich.similar_artists.fetched_at IS 'UTC timestamp when the similarity edge was fetched.';

-- 8. Track popularity snapshots
CREATE TABLE IF NOT EXISTS enrich.track_stats_snapshot (
    id BIGSERIAL PRIMARY KEY,
    track_id TEXT NOT NULL REFERENCES music.all_tracks(track_id),
    source TEXT NOT NULL,
    listen_count BIGINT,
    listener_count BIGINT,
    popularity_rank INTEGER,
    popularity_score NUMERIC(10,4),
    captured_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_track_stats_snapshot_lookup
    ON enrich.track_stats_snapshot (track_id, source, captured_at DESC);

COMMENT ON TABLE enrich.track_stats_snapshot IS 'Periodic snapshots of external track popularity and listen counts.';
COMMENT ON COLUMN enrich.track_stats_snapshot.id IS 'Surrogate primary key for each track popularity snapshot.';
COMMENT ON COLUMN enrich.track_stats_snapshot.track_id IS 'Spotify track_id referencing music.all_tracks.';
COMMENT ON COLUMN enrich.track_stats_snapshot.source IS 'External API source supplying the popularity metrics.';
COMMENT ON COLUMN enrich.track_stats_snapshot.listen_count IS 'Total external listen or play count reported by the source.';
COMMENT ON COLUMN enrich.track_stats_snapshot.listener_count IS 'Total unique external listener count reported by the source.';
COMMENT ON COLUMN enrich.track_stats_snapshot.popularity_rank IS 'Source-specific rank or chart position when available.';
COMMENT ON COLUMN enrich.track_stats_snapshot.popularity_score IS 'Normalized popularity score derived from source metrics.';
COMMENT ON COLUMN enrich.track_stats_snapshot.captured_at IS 'UTC timestamp when this popularity snapshot was captured.';

-- 9. Artist popularity snapshots
CREATE TABLE IF NOT EXISTS enrich.artist_stats_snapshot (
    id BIGSERIAL PRIMARY KEY,
    artist_id TEXT NOT NULL REFERENCES music.all_artists(artist_id),
    source TEXT NOT NULL,
    listener_count BIGINT,
    fan_count BIGINT,
    popularity_score NUMERIC(10,4),
    captured_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_artist_stats_snapshot_lookup
    ON enrich.artist_stats_snapshot (artist_id, source, captured_at DESC);

COMMENT ON TABLE enrich.artist_stats_snapshot IS 'Periodic snapshots of external artist popularity and fan counts.';
COMMENT ON COLUMN enrich.artist_stats_snapshot.id IS 'Surrogate primary key for each artist popularity snapshot.';
COMMENT ON COLUMN enrich.artist_stats_snapshot.artist_id IS 'Spotify artist_id referencing music.all_artists.';
COMMENT ON COLUMN enrich.artist_stats_snapshot.source IS 'External API source supplying the artist popularity metrics.';
COMMENT ON COLUMN enrich.artist_stats_snapshot.listener_count IS 'Total external listener count reported by the source.';
COMMENT ON COLUMN enrich.artist_stats_snapshot.fan_count IS 'Total external fan or follower count reported by the source.';
COMMENT ON COLUMN enrich.artist_stats_snapshot.popularity_score IS 'Normalized artist popularity score derived from source metrics.';
COMMENT ON COLUMN enrich.artist_stats_snapshot.captured_at IS 'UTC timestamp when this artist popularity snapshot was captured.';

-- 10. Register nightly automatic recommendations task
INSERT INTO tasks.task_configuration (
    task_name,
    task_description,
    task_priority,
    task_frequency,
    task_start_hour,
    task_stop_hour,
    task_interval,
    api_service_name,
    api_function_name,
    python_execution_function
)
SELECT
    'Automatic Recommendations',
    'Enriches tracks/artists and populates recommendation playlists',
    999,
    'Daily',
    4,
    23,
    4,
    'N/A',
    'N/A',
    'pifitness.worker.backend_tasks.nightly_recommendations'
WHERE NOT EXISTS (
    SELECT 1
    FROM tasks.task_configuration
    WHERE python_execution_function = 'pifitness.worker.backend_tasks.nightly_recommendations'
);

-- migrate:down

DELETE FROM tasks.task_configuration
WHERE python_execution_function = 'pifitness.worker.backend_tasks.nightly_recommendations';

DROP SCHEMA IF EXISTS enrich CASCADE;
