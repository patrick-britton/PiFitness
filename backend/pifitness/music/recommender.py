"""Recommendation ELO scoring and (r) child playlist synchronization."""

from __future__ import annotations

import logging
import math
from typing import Any

from pifitness.core.db import get_conn, sql_to_dict
from pifitness.core.logging import log_app_event
from pifitness.integrations.spotify.provider import get_spotify_client
from pifitness.music.functions import ensure_playlist_relationships, playlist_upload
from pifitness.music.rec_candidates import (
    _get_excluded_isrcs,
    collect_candidates_for_playlist,
    get_best_track_id_map,
    get_isrc_canonical_map,
    resolve_candidate_spotify,
)

logger = logging.getLogger(__name__)

_RECOMMENDATION_TARGET_COUNT = 50
_MAX_PER_ARTIST = 5
_MAX_PER_ALBUM = 2
_MAX_POST_RANK_SPOTIFY_LOOKUPS = 100
_DEFAULT_ELO = 1500.0


def _get_playlist_avg_elo(playlist_id: str) -> float:
    """Return the mean track ELO rating for playlist_id, defaulting to 1500.0."""
    rows = sql_to_dict(
        """
        SELECT AVG(elo_rating) AS avg_elo
        FROM music.ratings
        WHERE playlist_id = %s AND elo_rating IS NOT NULL
        """,
        params=(playlist_id,),
    ) or []
    avg = rows[0].get("avg_elo") if rows else None
    return float(avg) if avg is not None else _DEFAULT_ELO


def _get_child_playlist_track_count(child_playlist_id: str, sp: Any) -> int:
    """Return current track count of the (r) child playlist via Spotify or local DB."""
    if sp is not None:
        try:
            meta = sp.playlist(child_playlist_id, fields="tracks.total") or {}
            total = (meta.get("tracks") or {}).get("total")
            if total is not None:
                return int(total)
        except Exception as exc:
            logger.debug(
                "Spotify playlist count check failed for %s: %s", child_playlist_id, exc
            )

    rows = sql_to_dict(
        """
        SELECT COUNT(*) AS cnt
        FROM music.playlist_isrcs
        WHERE playlist_id = %s
        """,
        params=(child_playlist_id,),
    ) or []
    return int(rows[0].get("cnt") or 0) if rows else 0


def _score_candidate(candidate: dict[str, Any], playlist_avg_elo: float) -> dict[str, Any]:
    """Compute elo_track_linear and elo_track_predicted from seed ELO, consensus, and artist ELO."""
    base_elo = (
        float(candidate["seed_elo"])
        if candidate.get("seed_elo") is not None
        else playlist_avg_elo
    )
    sim = min(max(float(candidate.get("neighbor_similarity") or 0.0), 0.0), 1.0)
    seed_hits = max(int(candidate.get("seed_hit_count") or 1), 1)
    tag_overlap = min(max(float(candidate.get("tag_overlap") or 0.0), 0.0), 1.0)
    pop_norm = min(max(float(candidate.get("popularity") or 0.0), 0.0), 100.0) / 100.0

    sim_adjustment = (sim - 0.5) * 150.0
    multi_seed_adjustment = min(math.log1p(seed_hits - 1) * 60.0, 120.0)
    tag_adjustment = (tag_overlap - 0.2) * 80.0
    pop_adjustment = (pop_norm - 0.5) * 60.0

    artist_elo_val = candidate.get("artist_elo")
    artist_adjustment = 0.0
    if artist_elo_val is not None:
        artist_adjustment = max(
            min((float(artist_elo_val) - playlist_avg_elo) * 0.5, 150.0),
            -250.0,
        )

    elo_linear = round(
        base_elo
        + sim_adjustment
        + multi_seed_adjustment
        + tag_adjustment
        + pop_adjustment
        + artist_adjustment,
        2,
    )
    scored = dict(candidate)
    scored["artist_elo_effective"] = (
        round(float(artist_elo_val), 2)
        if artist_elo_val is not None
        else round(base_elo, 2)
    )
    scored["elo_track_linear"] = elo_linear
    scored["elo_track_predicted"] = elo_linear
    return scored


def _persist_recommendations(playlist_id: str, top_candidates: list[dict[str, Any]]) -> None:
    """Replace stored music.track_recommendations rows for playlist_id."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM music.track_recommendations WHERE playlist_id = %s",
                (playlist_id,),
            )
            for cand in top_candidates:
                cur.execute(
                    """
                    INSERT INTO music.track_recommendations (
                        playlist_id,
                        isrc,
                        artist_id,
                        artist_elo,
                        track_name_clean,
                        popularity,
                        elo_track_linear,
                        elo_track_predicted
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        playlist_id,
                        cand["isrc"],
                        cand.get("artist_id"),
                        cand.get("artist_elo_effective"),
                        cand.get("track_name"),
                        int(round(cand.get("popularity") or 0)),
                        cand["elo_track_linear"],
                        cand["elo_track_predicted"],
                    ),
                )
        conn.commit()


def _get_target_playlists() -> list[dict[str, Any]]:
    """Return all make_recs=true playlists with their (r) child playlist_id."""
    return sql_to_dict(
        """
        SELECT
            pc.playlist_id,
            pc.playlist_name,
            pr.child_playlist_id
        FROM music.playlist_config pc
        LEFT JOIN music.playlist_relationships pr
            ON pr.parent_playlist_id = pc.playlist_id
            AND pr.child_playlist_type = 'recommendation'
        WHERE pc.make_recs = TRUE
        ORDER BY pc.playlist_name
        """
    ) or []


def refresh_all_recommendations(
    client: Any = None, force_refresh: bool = True
) -> dict[str, Any]:
    """Generate recommendations and sync (r) child playlists for all make_recs=true playlists."""
    active_client = get_spotify_client(client)
    ensured = ensure_playlist_relationships(active_client)
    if ensured is not None:
        active_client = ensured

    sp = active_client.get("client") if isinstance(active_client, dict) else active_client
    playlists = _get_target_playlists()

    summary: dict[str, Any] = {
        "playlists_checked": len(playlists),
        "playlists_updated": 0,
        "playlists_skipped_full": 0,
        "playlists_without_candidates": 0,
        "tracks_recommended": 0,
        "errors": [],
    }

    for pl in playlists:
        playlist_id = pl["playlist_id"]
        child_id = pl.get("child_playlist_id")
        if not child_id:
            summary["errors"].append(f"{playlist_id}: missing recommendation child playlist")
            continue

        try:
            if not force_refresh:
                current_count = _get_child_playlist_track_count(child_id, sp)
                if current_count >= _RECOMMENDATION_TARGET_COUNT:
                    summary["playlists_skipped_full"] += 1
                    continue

            excluded_isrcs = _get_excluded_isrcs(playlist_id)
            candidates = collect_candidates_for_playlist(
                playlist_id, sp=sp, excluded_isrcs=excluded_isrcs
            )
            if not candidates:
                summary["playlists_without_candidates"] += 1
                continue

            avg_elo = _get_playlist_avg_elo(playlist_id)
            scored = [_score_candidate(c, avg_elo) for c in candidates]
            scored.sort(
                key=lambda c: (
                    c["elo_track_predicted"],
                    c.get("neighbor_similarity") or 0.0,
                    c.get("popularity") or 0.0,
                ),
                reverse=True,
            )

            top_candidates: list[dict[str, Any]] = []
            seen_isrcs: set[str] = set()
            artist_counts: dict[str, int] = {}
            album_counts: dict[str, int] = {}
            spotify_lookups = 0
            for cand in scored:
                if len(top_candidates) >= _RECOMMENDATION_TARGET_COUNT:
                    break
                pre_artist_id = cand.get("artist_id")
                pre_artist_name = (cand.get("artist_name") or "").strip().lower()
                pre_artist_key = (
                    f"id:{pre_artist_id}"
                    if pre_artist_id
                    else (f"name:{pre_artist_name}" if pre_artist_name else None)
                )
                if pre_artist_key and artist_counts.get(pre_artist_key, 0) >= _MAX_PER_ARTIST:
                    continue
                pre_album_id = cand.get("album_id")
                if pre_album_id and album_counts.get(pre_album_id, 0) >= _MAX_PER_ALBUM:
                    continue
                needs_lookup = not (cand.get("track_id") and cand.get("isrc"))
                if needs_lookup:
                    if sp is None or spotify_lookups >= _MAX_POST_RANK_SPOTIFY_LOOKUPS:
                        continue
                    spotify_lookups += 1
                resolved = resolve_candidate_spotify(cand, sp)
                if resolved is None:
                    continue
                isrc = resolved["isrc"]
                if needs_lookup:
                    canonical_map = get_isrc_canonical_map([isrc])
                    isrc = canonical_map.get(isrc, isrc)
                    resolved["isrc"] = isrc
                if isrc in excluded_isrcs or isrc in seen_isrcs:
                    continue
                res_artist_id = resolved.get("artist_id")
                res_artist_name = (resolved.get("artist_name") or "").strip().lower()
                artist_key = (
                    f"id:{res_artist_id}"
                    if res_artist_id
                    else (f"name:{res_artist_name}" if res_artist_name else None)
                )
                if artist_key and artist_counts.get(artist_key, 0) >= _MAX_PER_ARTIST:
                    continue
                album_id = resolved.get("album_id")
                if album_id and album_counts.get(album_id, 0) >= _MAX_PER_ALBUM:
                    continue
                seen_isrcs.add(isrc)
                if artist_key:
                    artist_counts[artist_key] = artist_counts.get(artist_key, 0) + 1
                if album_id:
                    album_counts[album_id] = album_counts.get(album_id, 0) + 1
                top_candidates.append(resolved)

            if not top_candidates:
                summary["playlists_without_candidates"] += 1
                continue

            best_track_map = get_best_track_id_map(
                [c["isrc"] for c in top_candidates if c.get("isrc")]
            )
            for cand in top_candidates:
                best_tid = best_track_map.get(cand["isrc"])
                if best_tid:
                    cand["track_id"] = best_tid
                    cand["track_uri"] = f"spotify:track:{best_tid}"

            _persist_recommendations(playlist_id, top_candidates)

            if active_client is not None:
                uris = [c["track_uri"] for c in top_candidates if c.get("track_uri")]
                if uris:
                    active_client = playlist_upload(
                        client=active_client, list_id=child_id, track_list=uris
                    )
                    sp = (
                        active_client.get("client")
                        if isinstance(active_client, dict)
                        else active_client
                    )

            summary["playlists_updated"] += 1
            summary["tracks_recommended"] += len(top_candidates)
        except Exception as exc:
            logger.exception("Failed recommendation refresh for playlist %s", playlist_id)
            summary["errors"].append(f"{playlist_id}: {exc}")

    log_app_event(
        cat="Recommendations",
        desc=(
            f"checked={summary['playlists_checked']}, "
            f"updated={summary['playlists_updated']}, "
            f"skipped_full={summary['playlists_skipped_full']}, "
            f"tracks={summary['tracks_recommended']}"
        ),
    )
    return summary
