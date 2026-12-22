"""Recommendation candidate discovery and Spotify ISRC resolution."""

from __future__ import annotations

import logging
from typing import Any

from pifitness.core.db import sql_to_dict
from pifitness.integrations.spotify.provider import get_spotify_client
from pifitness.music.queries import get_playlist_isrcs

logger = logging.getLogger(__name__)

_MAX_SPOTIFY_RESOLUTIONS = 50
_MAX_SIMILAR_ARTIST_LOOKUPS = 20


def _unwrap_spotify_client(sp: Any) -> Any:
    """Return a usable Spotipy client instance from sp or get_spotify_client()."""
    client = sp if sp is not None else get_spotify_client()
    if isinstance(client, dict):
        return client.get("client")
    return client


def get_isrc_canonical_map(isrcs: list[str] | set[str]) -> dict[str, str]:
    """Return {original_isrc: mapped_isrc} for valid mappings in music.isrc_swaps."""
    unique_isrcs = [i for i in set(isrcs) if i]
    if not unique_isrcs:
        return {}
    rows = sql_to_dict(
        """
        SELECT original_isrc, mapped_isrc
        FROM music.isrc_swaps
        WHERE valid_mapping = TRUE
          AND original_isrc = ANY(%s)
          AND mapped_isrc IS NOT NULL
        """,
        params=(unique_isrcs,),
    ) or []
    return {
        row["original_isrc"]: row["mapped_isrc"]
        for row in rows
        if row.get("original_isrc") and row.get("mapped_isrc")
    }


def get_best_track_id_map(isrcs: list[str] | set[str]) -> dict[str, str]:
    """Return {canonical_isrc: best_track_id} from music.vw_best_track_id."""
    unique_isrcs = [i for i in set(isrcs) if i]
    if not unique_isrcs:
        return {}
    rows = sql_to_dict(
        """
        SELECT isrc, best_track_id
        FROM music.vw_best_track_id
        WHERE isrc = ANY(%s)
          AND best_track_id IS NOT NULL
        """,
        params=(unique_isrcs,),
    ) or []
    return {
        row["isrc"]: row["best_track_id"]
        for row in rows
        if row.get("isrc") and row.get("best_track_id")
    }


def _canonicalize_isrc(isrc: str | None, canonical_map: dict[str, str]) -> str | None:
    """Map an ISRC to its canonical value when present in canonical_map."""
    if not isrc:
        return None
    return canonical_map.get(isrc, isrc)


def _get_excluded_isrcs(playlist_id: str) -> set[str]:
    """Return canonical ISRCs already on the playlist, excluded, or previously decided."""
    raw_excluded = set(get_playlist_isrcs(playlist_id))

    exclusion_rows = sql_to_dict(
        """
        SELECT isrc
        FROM music.playlist_recommendation_exclusions
        WHERE playlist_id = %s AND isrc IS NOT NULL
        """,
        params=(playlist_id,),
    ) or []
    raw_excluded.update(row["isrc"] for row in exclusion_rows if row.get("isrc"))

    decision_rows = sql_to_dict(
        """
        SELECT isrc
        FROM music.track_recommendation_decisions
        WHERE playlist_id = %s AND isrc IS NOT NULL
        """,
        params=(playlist_id,),
    ) or []
    raw_excluded.update(row["isrc"] for row in decision_rows if row.get("isrc"))

    canonical_map = get_isrc_canonical_map(raw_excluded)
    return {canonical_map.get(isrc, isrc) for isrc in raw_excluded if isrc}


def _get_playlist_seeds(playlist_id: str) -> tuple[list[str], list[str]]:
    """Return distinct seed track_ids and artist_ids for a playlist."""
    rows = sql_to_dict(
        """
        SELECT DISTINCT t.track_id, t.artist_id
        FROM music.playlist_isrcs pi
        JOIN music.all_tracks t ON t.track_isrc = pi.isrc
        WHERE pi.playlist_id = %s
          AND t.track_id IS NOT NULL
        """,
        params=(playlist_id,),
    ) or []
    track_ids = list({r["track_id"] for r in rows if r.get("track_id")})
    artist_ids = list({r["artist_id"] for r in rows if r.get("artist_id")})
    return track_ids, artist_ids


def _get_playlist_tags(track_ids: list[str], artist_ids: list[str]) -> set[str]:
    """Return normalized tag set characterizing the playlist's seed tracks and artists."""
    tags: set[str] = set()
    if track_ids:
        t_rows = sql_to_dict(
            "SELECT DISTINCT tag FROM enrich.track_tags WHERE track_id = ANY(%s)",
            params=(track_ids,),
        ) or []
        tags.update(r["tag"].strip().lower() for r in t_rows if r.get("tag"))
    if artist_ids:
        a_rows = sql_to_dict(
            "SELECT DISTINCT tag FROM enrich.artist_tags WHERE artist_id = ANY(%s)",
            params=(artist_ids,),
        ) or []
        tags.update(r["tag"].strip().lower() for r in a_rows if r.get("tag"))
    return tags


def _get_artist_elo_map(playlist_id: str) -> dict[str, float]:
    """Return average ELO rating per artist_id, preferring playlist-local ratings."""
    local_rows = sql_to_dict(
        """
        SELECT t.artist_id, AVG(r.elo_rating) AS avg_elo
        FROM music.ratings r
        JOIN music.all_tracks t ON t.track_isrc = r.isrc
        WHERE r.playlist_id = %s
          AND t.artist_id IS NOT NULL
          AND r.elo_rating IS NOT NULL
        GROUP BY t.artist_id
        """,
        params=(playlist_id,),
    ) or []
    elo_map = {r["artist_id"]: float(r["avg_elo"]) for r in local_rows}

    global_rows = sql_to_dict(
        """
        SELECT t.artist_id, AVG(r.elo_rating) AS avg_elo
        FROM music.ratings r
        JOIN music.all_tracks t ON t.track_isrc = r.isrc
        WHERE t.artist_id IS NOT NULL
          AND r.elo_rating IS NOT NULL
        GROUP BY t.artist_id
        """
    ) or []
    for row in global_rows:
        elo_map.setdefault(row["artist_id"], float(row["avg_elo"]))
    return elo_map


def _fetch_similar_track_candidates(seed_track_ids: list[str]) -> list[dict[str, Any]]:
    """Query enrich.vw_similar_tracks_normalized and match local tracks by ID, ISRC, or title+artist."""
    if not seed_track_ids:
        return []
    return sql_to_dict(
        """
        SELECT
            st.similar_title,
            st.similar_artist,
            st.similar_track_id,
            st.similar_isrc,
            COALESCE(st.normalized_similarity_score, 0.50)::float AS similarity_score,
            st.source,
            t.track_id AS local_track_id,
            t.track_isrc AS local_isrc,
            t.track_name AS local_track_name,
            t.artist_id AS local_artist_id,
            t.artist_display_name AS local_artist_name,
            t.popularity AS local_popularity
        FROM enrich.vw_similar_tracks_normalized st
        LEFT JOIN music.all_tracks t
            ON (st.similar_track_id IS NOT NULL AND t.track_id = st.similar_track_id)
            OR (st.similar_isrc IS NOT NULL AND t.track_isrc = st.similar_isrc)
            OR (
                st.similar_title IS NOT NULL
                AND st.similar_artist IS NOT NULL
                AND LOWER(t.track_name) = LOWER(st.similar_title)
                AND LOWER(t.artist_display_name) = LOWER(st.similar_artist)
            )
        WHERE st.track_id = ANY(%s)
        ORDER BY st.normalized_similarity_score DESC NULLS LAST
        """,
        params=(seed_track_ids,),
    ) or []


def _fetch_similar_artist_candidates(
    seed_artist_ids: list[str], sp: Any
) -> list[dict[str, Any]]:
    """Discover tracks by similar artists from local catalog and Spotify top tracks."""
    if not seed_artist_ids:
        return []
    sim_artists = sql_to_dict(
        """
        SELECT
            sa.similar_artist_id,
            sa.similar_artist_name,
            MAX(COALESCE(sa.normalized_similarity_score, 0.50))::float AS similarity_score,
            MAX(sa.source) AS source
        FROM enrich.vw_similar_artists_normalized sa
        WHERE sa.artist_id = ANY(%s)
        GROUP BY sa.similar_artist_id, sa.similar_artist_name
        ORDER BY similarity_score DESC
        LIMIT %s
        """,
        params=(seed_artist_ids, _MAX_SIMILAR_ARTIST_LOOKUPS),
    ) or []

    results: list[dict[str, Any]] = []
    sim_score_by_artist: dict[str, float] = {}
    unresolved_names: list[tuple[str, float]] = []

    for r in sim_artists:
        score = float(r["similarity_score"])
        aid = r.get("similar_artist_id")
        if aid:
            sim_score_by_artist[aid] = max(sim_score_by_artist.get(aid, 0.0), score)
        elif r.get("similar_artist_name"):
            unresolved_names.append((str(r["similar_artist_name"]).strip(), score))

    if unresolved_names:
        lower_names = list({name.lower() for name, _ in unresolved_names if name})
        local_artist_rows = (
            sql_to_dict(
                """
                SELECT artist_id, LOWER(artist_name) AS lname
                FROM music.all_artists
                WHERE LOWER(artist_name) = ANY(%s)
                  AND artist_id IS NOT NULL
                """,
                params=(lower_names,),
            )
            or []
        )
        local_by_lname = {
            row["lname"]: row["artist_id"]
            for row in local_artist_rows
            if row.get("lname") and row.get("artist_id")
        }

        still_unresolved: list[tuple[str, float]] = []
        for name, score in unresolved_names:
            aid = local_by_lname.get(name.lower())
            if aid:
                sim_score_by_artist[aid] = max(sim_score_by_artist.get(aid, 0.0), score)
            else:
                still_unresolved.append((name, score))

        if sp is not None and still_unresolved:
            for name, score in still_unresolved[:10]:
                try:
                    res = sp.search(q=f"artist:{name}", type="artist", limit=1) or {}
                    items = (res.get("artists") or {}).get("items") or []
                    if items and items[0].get("id"):
                        aid = items[0]["id"]
                        sim_score_by_artist[aid] = max(
                            sim_score_by_artist.get(aid, 0.0), score
                        )
                except Exception as exc:
                    logger.debug("Spotify artist search failed for %s: %s", name, exc)

    matched_artist_ids = list(sim_score_by_artist.keys())

    if matched_artist_ids:
        local_tracks = sql_to_dict(
            """
            SELECT
                track_id,
                track_isrc,
                track_name,
                artist_id,
                artist_display_name,
                popularity
            FROM music.all_tracks
            WHERE artist_id = ANY(%s)
              AND track_isrc IS NOT NULL
            """,
            params=(matched_artist_ids,),
        ) or []
        for row in local_tracks:
            aid = row.get("artist_id")
            results.append(
                {
                    "local_track_id": row.get("track_id"),
                    "local_isrc": row.get("track_isrc"),
                    "local_track_name": row.get("track_name"),
                    "local_artist_id": aid,
                    "local_artist_name": row.get("artist_display_name"),
                    "local_popularity": row.get("popularity"),
                    "similarity_score": sim_score_by_artist.get(aid, 0.4),
                    "source": "similar_artist_local",
                }
            )

    if sp is not None and matched_artist_ids:
        for aid in matched_artist_ids[:10]:
            try:
                top_resp = sp.artist_top_tracks(aid) or {}
                for track in (top_resp.get("tracks") or [])[:5]:
                    isrc = (track.get("external_ids") or {}).get("isrc")
                    results.append(
                        {
                            "local_track_id": track.get("id"),
                            "local_isrc": isrc,
                            "local_track_name": track.get("name"),
                            "local_artist_id": aid,
                            "local_artist_name": (
                                (track.get("artists") or [{}])[0].get("name")
                            ),
                            "local_popularity": track.get("popularity"),
                            "similarity_score": sim_score_by_artist.get(aid, 0.4),
                            "source": "spotify_artist_top_tracks",
                        }
                    )
            except Exception as exc:
                logger.debug("Spotify artist_top_tracks failed for %s: %s", aid, exc)

    return results


def resolve_candidate_spotify(candidate: dict[str, Any], sp: Any) -> dict[str, Any] | None:
    """Resolve missing Spotify track_id or ISRC using Spotipy when available."""
    track_id = candidate.get("track_id")
    isrc = candidate.get("isrc")
    track_name = candidate.get("track_name") or ""
    artist_name = candidate.get("artist_name") or ""
    artist_id = candidate.get("artist_id")
    popularity = candidate.get("spotify_popularity")

    if (not track_id or not isrc) and sp is not None:
        try:
            if track_id and not isrc:
                tr = sp.track(track_id) or {}
            elif track_name and artist_name:
                q = f"track:{track_name} artist:{artist_name}"
                search_res = sp.search(q=q, type="track", limit=1) or {}
                items = (search_res.get("tracks") or {}).get("items") or []
                tr = items[0] if items else {}
            else:
                tr = {}

            if tr:
                track_id = track_id or tr.get("id")
                isrc = isrc or (tr.get("external_ids") or {}).get("isrc")
                track_name = track_name or tr.get("name") or ""
                artists = tr.get("artists") or []
                if artists:
                    artist_id = artist_id or artists[0].get("id")
                    artist_name = artist_name or artists[0].get("name") or ""
                if popularity is None or popularity == 0.0:
                    pop_val = tr.get("popularity")
                    if pop_val is not None:
                        popularity = float(pop_val)
        except Exception as exc:
            logger.debug("Spotify resolution failed for %s - %s: %s", artist_name, track_name, exc)

    if not track_id or not isrc:
        return None

    updated = dict(candidate)
    updated["isrc"] = isrc
    updated["track_id"] = track_id
    updated["track_uri"] = f"spotify:track:{track_id}"
    updated["track_name"] = track_name
    updated["artist_id"] = artist_id
    updated["artist_name"] = artist_name
    if popularity is not None:
        updated["spotify_popularity"] = float(popularity)
        if (updated.get("popularity") or 0.0) == 0.0:
            updated["popularity"] = float(popularity)
    return updated


def _to_candidate_stub(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Convert a raw similarity row into an un-resolved candidate dict."""
    track_id = raw.get("local_track_id") or raw.get("similar_track_id")
    isrc = raw.get("local_isrc") or raw.get("similar_isrc")
    track_name = (raw.get("local_track_name") or raw.get("similar_title") or "").strip()
    artist_name = (raw.get("local_artist_name") or raw.get("similar_artist") or "").strip()
    artist_id = raw.get("local_artist_id")
    popularity = raw.get("local_popularity")

    if not (track_id and isrc) and not (track_name and artist_name):
        return None

    return {
        "isrc": isrc,
        "track_id": track_id,
        "track_uri": f"spotify:track:{track_id}" if track_id else None,
        "track_name": track_name,
        "artist_id": artist_id,
        "artist_name": artist_name,
        "spotify_popularity": float(popularity) if popularity is not None else 0.0,
        "neighbor_similarity": float(raw.get("similarity_score") or 0.0),
        "source": raw.get("source") or "enrich",
    }


def _enrich_candidate_features(
    candidates: list[dict[str, Any]],
    playlist_tags: set[str],
    artist_elo_map: dict[str, float],
) -> list[dict[str, Any]]:
    """Attach artist ELO, tag overlap, and external popularity features to candidates."""
    if not candidates:
        return []

    track_ids = list({c["track_id"] for c in candidates if c.get("track_id")})
    artist_ids = list({c["artist_id"] for c in candidates if c.get("artist_id")})

    track_tags_map: dict[str, set[str]] = {}
    if track_ids:
        t_rows = sql_to_dict(
            "SELECT track_id, tag FROM enrich.track_tags WHERE track_id = ANY(%s)",
            params=(track_ids,),
        ) or []
        for row in t_rows:
            tid = row.get("track_id")
            tag = (row.get("tag") or "").strip().lower()
            if tid and tag:
                track_tags_map.setdefault(tid, set()).add(tag)

    artist_tags_map: dict[str, set[str]] = {}
    if artist_ids:
        a_rows = sql_to_dict(
            "SELECT artist_id, tag FROM enrich.artist_tags WHERE artist_id = ANY(%s)",
            params=(artist_ids,),
        ) or []
        for row in a_rows:
            aid = row.get("artist_id")
            tag = (row.get("tag") or "").strip().lower()
            if aid and tag:
                artist_tags_map.setdefault(aid, set()).add(tag)

    track_pop_map: dict[str, tuple[int, float]] = {}
    if track_ids:
        p_rows = sql_to_dict(
            """
            SELECT DISTINCT ON (track_id)
                track_id,
                COALESCE(listen_count, 0) AS listen_count,
                COALESCE(popularity_score, 0) AS popularity_score
            FROM enrich.track_stats_snapshot
            WHERE track_id = ANY(%s)
            ORDER BY track_id, captured_at DESC
            """,
            params=(track_ids,),
        ) or []
        for row in p_rows:
            track_pop_map[row["track_id"]] = (
                int(row.get("listen_count") or 0),
                float(row.get("popularity_score") or 0.0),
            )

    for cand in candidates:
        tid = cand["track_id"]
        aid = cand.get("artist_id")
        cand["artist_elo"] = artist_elo_map.get(aid) if aid else None

        cand_tags = set(track_tags_map.get(tid, set()))
        if aid:
            cand_tags.update(artist_tags_map.get(aid, set()))

        if playlist_tags and cand_tags:
            union = playlist_tags | cand_tags
            cand["tag_overlap"] = len(playlist_tags & cand_tags) / len(union)
        else:
            cand["tag_overlap"] = 0.0

        listen_count, ext_pop = track_pop_map.get(tid, (0, 0.0))
        cand["external_listen_count"] = listen_count
        cand["external_popularity_score"] = ext_pop
        sp_pop = cand.get("spotify_popularity") or 0.0
        cand["popularity"] = max(sp_pop, ext_pop) if ext_pop > 0 else sp_pop

    return candidates


def collect_candidates_for_playlist(
    playlist_id: str, sp: Any = None, excluded_isrcs: set[str] | None = None
) -> list[dict[str, Any]]:
    """Return deduplicated, un-owned recommendation candidates prior to Spotify resolution."""
    seed_track_ids, seed_artist_ids = _get_playlist_seeds(playlist_id)
    if not seed_track_ids and not seed_artist_ids:
        return []

    client = _unwrap_spotify_client(sp)
    if excluded_isrcs is None:
        excluded_isrcs = _get_excluded_isrcs(playlist_id)
    playlist_tags = _get_playlist_tags(seed_track_ids, seed_artist_ids)
    artist_elo_map = _get_artist_elo_map(playlist_id)

    raw_candidates = _fetch_similar_track_candidates(seed_track_ids)
    raw_candidates.extend(_fetch_similar_artist_candidates(seed_artist_ids, client))

    stubs = [stub for raw in raw_candidates if (stub := _to_candidate_stub(raw)) is not None]
    canonical_map = get_isrc_canonical_map({s["isrc"] for s in stubs if s.get("isrc")})

    deduped: dict[str, dict[str, Any]] = {}

    for stub in stubs:
        isrc = _canonicalize_isrc(stub.get("isrc"), canonical_map)
        if isrc:
            stub["isrc"] = isrc
        if isrc and isrc in excluded_isrcs:
            continue

        dedupe_key = (
            f"isrc:{isrc}"
            if isrc
            else f"ta:{stub['track_name'].lower()}|{stub['artist_name'].lower()}"
        )
        existing = deduped.get(dedupe_key)
        if existing is None:
            deduped[dedupe_key] = stub
        else:
            existing["neighbor_similarity"] = max(
                existing["neighbor_similarity"], stub["neighbor_similarity"]
            )
            if not existing.get("track_id") and stub.get("track_id"):
                existing["track_id"] = stub["track_id"]
                existing["track_uri"] = stub["track_uri"]
            if not existing.get("artist_id") and stub.get("artist_id"):
                existing["artist_id"] = stub["artist_id"]

    return _enrich_candidate_features(
        list(deduped.values()), playlist_tags, artist_elo_map
    )
