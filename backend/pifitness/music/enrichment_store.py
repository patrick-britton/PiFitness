"""PostgreSQL persistence and freshness queue helpers for the enrich schema."""

from __future__ import annotations

from typing import Any

from psycopg2.extras import Json

from pifitness.core.db import get_conn, sql_to_dict


def get_enrichment_queue(limit: int = 100, batch_limit: int = 500) -> dict:
    """Return basic_tracks, basic_artists, and popularity_tracks needing enrichment or >= 7 day refresh."""
    basic_tracks_sql = """
        WITH candidates AS (
            SELECT
                t.track_id,
                t.track_isrc AS isrc,
                COALESCE(t.track_name_clean, t.track_name) AS title,
                t.artist_id,
                COALESCE(a.artist_name, t.artist_display_name) AS artist_name,
                tx.musicbrainz_recording_id,
                tx.musicbrainz_release_id,
                tx.listenbrainz_recording_mbid,
                tx.deezer_track_id,
                tx.theaudiodb_track_id,
                tx.discogs_release_id,
                MAX(lh.played_at_utc) AS last_played_at,
                ROW_NUMBER() OVER (
                    PARTITION BY COALESCE(t.track_isrc, t.track_id)
                    ORDER BY
                        (tx.musicbrainz_recording_id IS NOT NULL) DESC,
                        (t.artist_id IS NOT NULL AND t.artist_id <> '0LyfQWJT6nXafLPZqxe9Of') DESC,
                        t.popularity DESC NULLS LAST,
                        t.track_id
                ) AS isrc_rank
            FROM music.playlist_config pc
            JOIN music.playlist_isrcs pi ON pi.playlist_id = pc.playlist_id
            JOIN music.all_tracks t ON t.track_isrc = pi.isrc
            LEFT JOIN music.all_artists a ON a.artist_id = t.artist_id
            LEFT JOIN enrich.track_xref tx ON tx.track_id = t.track_id
            LEFT JOIN music.listening_history lh ON lh.isrc = t.track_isrc
            WHERE pc.make_recs = TRUE
              AND (
                  tx.track_id IS NULL
                  OR tx.enriched_at IS NULL
                  OR (
                      tx.musicbrainz_recording_id IS NULL
                      AND tx.enriched_at < NOW() - INTERVAL '30 days'
                  )
              )
            GROUP BY
                t.track_id,
                t.track_isrc,
                t.track_name_clean,
                t.track_name,
                t.artist_id,
                a.artist_name,
                t.artist_display_name,
                t.popularity,
                tx.musicbrainz_recording_id,
                tx.musicbrainz_release_id,
                tx.listenbrainz_recording_mbid,
                tx.deezer_track_id,
                tx.theaudiodb_track_id,
                tx.discogs_release_id
        )
        SELECT
            track_id,
            isrc,
            title,
            artist_id,
            artist_name,
            musicbrainz_recording_id,
            musicbrainz_release_id,
            listenbrainz_recording_mbid,
            deezer_track_id,
            theaudiodb_track_id,
            discogs_release_id
        FROM candidates
        WHERE isrc_rank = 1
          AND NOT EXISTS (
              SELECT 1
              FROM music.all_tracks t2
              JOIN enrich.track_xref tx2 ON tx2.track_id = t2.track_id
              WHERE t2.track_isrc = candidates.isrc
                AND tx2.musicbrainz_recording_id IS NOT NULL
          )
        ORDER BY last_played_at DESC NULLS LAST, track_id
        LIMIT %s
    """
    basic_tracks = [dict(r) for r in (sql_to_dict(basic_tracks_sql, (limit,)) or [])]

    basic_artists_sql = """
        SELECT
            a.artist_id,
            MAX(a.artist_name) AS name,
            MAX(ax.musicbrainz_artist_id) AS musicbrainz_artist_id,
            MAX(ax.deezer_artist_id) AS deezer_artist_id,
            MAX(ax.theaudiodb_artist_id) AS theaudiodb_artist_id,
            MAX(ax.discogs_artist_id) AS discogs_artist_id
        FROM music.playlist_config pc
        JOIN music.playlist_isrcs pi ON pi.playlist_id = pc.playlist_id
        JOIN music.all_tracks t ON t.track_isrc = pi.isrc
        JOIN music.all_artists a ON a.artist_id = t.artist_id
        LEFT JOIN enrich.artist_xref ax ON ax.artist_id = a.artist_id
        LEFT JOIN music.listening_history lh ON lh.isrc = t.track_isrc
        WHERE pc.make_recs = TRUE
          AND (ax.artist_id IS NULL OR ax.enriched_at IS NULL)
        GROUP BY a.artist_id
        ORDER BY MAX(lh.played_at_utc) DESC NULLS LAST, a.artist_id
        LIMIT %s
    """
    basic_artists = [dict(r) for r in (sql_to_dict(basic_artists_sql, (limit,)) or [])]

    popularity_tracks_sql = """
        SELECT DISTINCT ON (t.track_id)
            t.track_id,
            t.track_isrc AS isrc,
            COALESCE(t.track_name_clean, t.track_name) AS title,
            COALESCE(a.artist_name, t.artist_display_name) AS artist_name,
            tx.musicbrainz_recording_id,
            tx.listenbrainz_recording_mbid,
            tx.deezer_track_id,
            tx.last_popularity_at
        FROM music.playlist_config pc
        JOIN music.playlist_isrcs pi ON pi.playlist_id = pc.playlist_id
        JOIN music.all_tracks t ON t.track_isrc = pi.isrc
        LEFT JOIN music.all_artists a ON a.artist_id = t.artist_id
        JOIN enrich.track_xref tx ON tx.track_id = t.track_id
        WHERE pc.make_recs = TRUE
          AND tx.enriched_at IS NOT NULL
          AND (tx.last_popularity_at IS NULL OR tx.last_popularity_at < NOW() - INTERVAL '7 days')
        ORDER BY t.track_id, tx.last_popularity_at NULLS FIRST
        LIMIT %s
    """
    popularity_tracks = [dict(r) for r in (sql_to_dict(popularity_tracks_sql, (batch_limit,)) or [])]

    return {
        "basic_tracks": basic_tracks,
        "basic_artists": basic_artists,
        "popularity_tracks": popularity_tracks,
    }


def _insert_raw_entries(
    cur: Any,
    entity_type: str,
    spotify_id: str,
    raw_entries: list[dict[str, Any]],
) -> None:
    """Persist raw JSON payloads into enrich.enrichment_raw."""
    spotify_track_id = spotify_id if entity_type == "track" else None
    spotify_artist_id = spotify_id if entity_type == "artist" else None
    for entry in raw_entries or []:
        payload = entry.get("payload")
        if payload is None:
            continue
        cur.execute(
            """
            INSERT INTO enrich.enrichment_raw (
                source, entity_type, source_entity_id,
                spotify_track_id, spotify_artist_id, payload, http_status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                entry.get("source"),
                entity_type,
                entry.get("source_entity_id"),
                spotify_track_id,
                spotify_artist_id,
                Json(payload),
                entry.get("http_status"),
            ),
        )


def _store_track_result(
    cur: Any,
    track_id: str,
    result: dict[str, Any],
    dynamic_only: bool,
) -> None:
    """Upsert track crosswalk, tags, similar tracks, and stats snapshots."""
    xref = result.get("xref") or {}
    stats = result.get("stats") or []
    has_stats = bool(stats) or dynamic_only

    if xref or not dynamic_only or has_stats:
        cur.execute(
            """
            INSERT INTO enrich.track_xref (
                track_id, track_isrc, musicbrainz_recording_id, musicbrainz_release_id,
                listenbrainz_recording_mbid, deezer_track_id, theaudiodb_track_id,
                discogs_release_id, match_method, match_confidence,
                enriched_at, last_popularity_at, updated_at
            )
            VALUES (
                %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s,
                CASE WHEN %s THEN NULL ELSE NOW() END,
                CASE WHEN %s THEN NOW() ELSE NULL END,
                NOW()
            )
            ON CONFLICT (track_id) DO UPDATE SET
                track_isrc = COALESCE(EXCLUDED.track_isrc, enrich.track_xref.track_isrc),
                musicbrainz_recording_id = COALESCE(
                    EXCLUDED.musicbrainz_recording_id, enrich.track_xref.musicbrainz_recording_id
                ),
                musicbrainz_release_id = COALESCE(
                    EXCLUDED.musicbrainz_release_id, enrich.track_xref.musicbrainz_release_id
                ),
                listenbrainz_recording_mbid = COALESCE(
                    EXCLUDED.listenbrainz_recording_mbid, enrich.track_xref.listenbrainz_recording_mbid
                ),
                deezer_track_id = COALESCE(EXCLUDED.deezer_track_id, enrich.track_xref.deezer_track_id),
                theaudiodb_track_id = COALESCE(EXCLUDED.theaudiodb_track_id, enrich.track_xref.theaudiodb_track_id),
                discogs_release_id = COALESCE(EXCLUDED.discogs_release_id, enrich.track_xref.discogs_release_id),
                match_method = COALESCE(EXCLUDED.match_method, enrich.track_xref.match_method),
                match_confidence = COALESCE(EXCLUDED.match_confidence, enrich.track_xref.match_confidence),
                enriched_at = CASE
                    WHEN NOT %s THEN COALESCE(enrich.track_xref.enriched_at, NOW())
                    ELSE enrich.track_xref.enriched_at
                END,
                last_popularity_at = CASE
                    WHEN %s THEN NOW()
                    ELSE enrich.track_xref.last_popularity_at
                END,
                updated_at = NOW()
            """,
            (
                track_id,
                xref.get("track_isrc"),
                xref.get("musicbrainz_recording_id"),
                xref.get("musicbrainz_release_id"),
                xref.get("listenbrainz_recording_mbid"),
                xref.get("deezer_track_id"),
                xref.get("theaudiodb_track_id"),
                xref.get("discogs_release_id"),
                xref.get("match_method"),
                xref.get("match_confidence"),
                dynamic_only,
                has_stats,
                dynamic_only,
                has_stats,
            ),
        )

    if not dynamic_only:
        for tag_row in result.get("tags") or []:
            tag = (tag_row.get("tag") or "").strip().lower()
            source = tag_row.get("source")
            if not tag or not source:
                continue
            cur.execute(
                """
                INSERT INTO enrich.track_tags (track_id, source, tag, weight, fetched_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (track_id, source, tag) DO UPDATE SET
                    weight = EXCLUDED.weight,
                    fetched_at = NOW()
                """,
                (track_id, source, tag, tag_row.get("weight")),
            )

        for sim in result.get("similar_tracks") or []:
            source = sim.get("source")
            if not source:
                continue
            sim_track_id = sim.get("similar_track_id")
            if sim_track_id:
                cur.execute(
                    "SELECT 1 FROM music.all_tracks WHERE track_id = %s",
                    (sim_track_id,),
                )
                if cur.fetchone() is None:
                    sim_track_id = None
            cur.execute(
                """
                INSERT INTO enrich.similar_tracks (
                    track_id, source, similar_title, similar_artist,
                    similar_track_id, similar_isrc, similar_mbid, similarity_score, fetched_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT DO NOTHING
                """,
                (
                    track_id,
                    source,
                    sim.get("similar_title"),
                    sim.get("similar_artist"),
                    sim_track_id,
                    sim.get("similar_isrc"),
                    sim.get("similar_mbid"),
                    sim.get("similarity_score"),
                ),
            )

    for stat in stats:
        source = stat.get("source")
        if not source:
            continue
        cur.execute(
            """
            INSERT INTO enrich.track_stats_snapshot (
                track_id, source, listen_count, listener_count,
                popularity_rank, popularity_score, captured_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, NOW())
            """,
            (
                track_id,
                source,
                stat.get("listen_count"),
                stat.get("listener_count"),
                stat.get("popularity_rank"),
                stat.get("popularity_score"),
            ),
        )


def _store_artist_result(
    cur: Any,
    artist_id: str,
    result: dict[str, Any],
    dynamic_only: bool,
) -> None:
    """Upsert artist crosswalk, tags, similar artists, and stats snapshots."""
    xref = result.get("xref") or {}
    stats = result.get("stats") or []
    has_stats = bool(stats) or dynamic_only

    if xref or not dynamic_only or has_stats:
        cur.execute(
            """
            INSERT INTO enrich.artist_xref (
                artist_id, musicbrainz_artist_id, deezer_artist_id,
                theaudiodb_artist_id, discogs_artist_id,
                match_method, match_confidence,
                enriched_at, last_popularity_at, updated_at
            )
            VALUES (
                %s, %s, %s,
                %s, %s,
                %s, %s,
                CASE WHEN %s THEN NULL ELSE NOW() END,
                CASE WHEN %s THEN NOW() ELSE NULL END,
                NOW()
            )
            ON CONFLICT (artist_id) DO UPDATE SET
                musicbrainz_artist_id = COALESCE(
                    EXCLUDED.musicbrainz_artist_id, enrich.artist_xref.musicbrainz_artist_id
                ),
                deezer_artist_id = COALESCE(EXCLUDED.deezer_artist_id, enrich.artist_xref.deezer_artist_id),
                theaudiodb_artist_id = COALESCE(
                    EXCLUDED.theaudiodb_artist_id, enrich.artist_xref.theaudiodb_artist_id
                ),
                discogs_artist_id = COALESCE(EXCLUDED.discogs_artist_id, enrich.artist_xref.discogs_artist_id),
                match_method = COALESCE(EXCLUDED.match_method, enrich.artist_xref.match_method),
                match_confidence = COALESCE(EXCLUDED.match_confidence, enrich.artist_xref.match_confidence),
                enriched_at = CASE
                    WHEN NOT %s THEN COALESCE(enrich.artist_xref.enriched_at, NOW())
                    ELSE enrich.artist_xref.enriched_at
                END,
                last_popularity_at = CASE
                    WHEN %s THEN NOW()
                    ELSE enrich.artist_xref.last_popularity_at
                END,
                updated_at = NOW()
            """,
            (
                artist_id,
                xref.get("musicbrainz_artist_id"),
                xref.get("deezer_artist_id"),
                xref.get("theaudiodb_artist_id"),
                xref.get("discogs_artist_id"),
                xref.get("match_method"),
                xref.get("match_confidence"),
                dynamic_only,
                has_stats,
                dynamic_only,
                has_stats,
            ),
        )

    if not dynamic_only:
        for tag_row in result.get("tags") or []:
            tag = (tag_row.get("tag") or "").strip().lower()
            source = tag_row.get("source")
            if not tag or not source:
                continue
            cur.execute(
                """
                INSERT INTO enrich.artist_tags (artist_id, source, tag, weight, fetched_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (artist_id, source, tag) DO UPDATE SET
                    weight = EXCLUDED.weight,
                    fetched_at = NOW()
                """,
                (artist_id, source, tag, tag_row.get("weight")),
            )

        for sim in result.get("similar_artists") or []:
            source = sim.get("source")
            if not source:
                continue
            sim_artist_id = sim.get("similar_artist_id")
            if sim_artist_id:
                cur.execute(
                    "SELECT 1 FROM music.all_artists WHERE artist_id = %s",
                    (sim_artist_id,),
                )
                if cur.fetchone() is None:
                    sim_artist_id = None
            cur.execute(
                """
                INSERT INTO enrich.similar_artists (
                    artist_id, source, similar_artist_name,
                    similar_artist_id, similar_mbid, similarity_score, fetched_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT DO NOTHING
                """,
                (
                    artist_id,
                    source,
                    sim.get("similar_artist_name"),
                    sim_artist_id,
                    sim.get("similar_mbid"),
                    sim.get("similarity_score"),
                ),
            )

    for stat in stats:
        source = stat.get("source")
        if not source:
            continue
        cur.execute(
            """
            INSERT INTO enrich.artist_stats_snapshot (
                artist_id, source, listener_count, fan_count, popularity_score, captured_at
            )
            VALUES (%s, %s, %s, %s, %s, NOW())
            """,
            (
                artist_id,
                source,
                stat.get("listener_count"),
                stat.get("fan_count"),
                stat.get("popularity_score"),
            ),
        )


def store_enrichment_result(entity_type: str, spotify_id: str, result: dict, dynamic_only: bool = False) -> None:
    """Upsert crosswalk, enrichment_raw, flattened tables, and *_stats_snapshot."""
    if not spotify_id or not isinstance(result, dict):
        return
    normalized_type = entity_type.strip().lower()
    if normalized_type not in ("track", "artist"):
        raise ValueError(f"Unsupported entity_type: {entity_type}")

    conn = get_conn()
    cur = conn.cursor()
    try:
        _insert_raw_entries(cur, normalized_type, spotify_id, result.get("raw") or [])
        if normalized_type == "track":
            _store_track_result(cur, spotify_id, result, dynamic_only=dynamic_only)
        else:
            _store_artist_result(cur, spotify_id, result, dynamic_only=dynamic_only)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
