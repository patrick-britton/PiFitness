"""Nightly metadata and popularity enrichment runner for recommendation playlists."""

from __future__ import annotations

import time
from typing import Any

from pifitness.core.logging import log_app_event
from pifitness.integrations.enrichment import (
    enrich_artist,
    enrich_track,
    enrich_tracks_batch,
)
from pifitness.music.enrichment_store import (
    get_enrichment_queue,
    store_enrichment_result,
)

_TRACK_ID_KEYS = (
    "musicbrainz_recording_id",
    "musicbrainz_release_id",
    "listenbrainz_recording_mbid",
    "deezer_track_id",
    "theaudiodb_track_id",
    "discogs_release_id",
)

_ARTIST_ID_KEYS = (
    "musicbrainz_artist_id",
    "deezer_artist_id",
    "theaudiodb_artist_id",
    "discogs_artist_id",
)


def _extract_ids(row: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    """Build an external-ID dict from a queue row."""
    return {k: row[k] for k in keys if row.get(k)}


def _process_single_entities(
    items: list[dict[str, Any]],
    entity_type: str,
    id_field: str,
    id_keys: tuple[str, ...],
    enrich_fn: Any,
    dynamic_only: bool = False,
) -> tuple[int, int, str | None]:
    """Run enrichment and persistence for a list of tracks or artists."""
    processed = 0
    errors = 0
    first_error: str | None = None
    for item in items:
        entity_id = item.get(id_field)
        if not entity_id:
            continue
        try:
            ids = _extract_ids(item, id_keys)
            result = enrich_fn(item, ids, dynamic_only=dynamic_only)
            store_enrichment_result(entity_type, entity_id, result, dynamic_only=dynamic_only)
            processed += 1
        except Exception as exc:
            errors += 1
            if first_error is None:
                first_error = f"{entity_type} {entity_id}: {exc}"
            log_app_event(
                "enrichment",
                f"Failed {entity_type} enrichment for {entity_id}",
                err=str(exc),
            )
    return processed, errors, first_error


def _process_popularity_refresh(
    popularity_tracks: list[dict[str, Any]],
    single_budget: int,
) -> tuple[int, int, str | None]:
    """Refresh >= 7-day-old popularity metrics via batch first, then single-track fallback."""
    if not popularity_tracks:
        return 0, 0, None

    refreshed = 0
    errors = 0
    first_error: str | None = None
    covered_ids: set[str] = set()

    try:
        batch_results = enrich_tracks_batch(popularity_tracks)
    except Exception as exc:
        errors += 1
        first_error = f"batch popularity: {exc}"
        batch_results = {}
        log_app_event("enrichment", "Batch popularity enrichment failed", err=str(exc))

    for track_id, result in batch_results.items():
        try:
            store_enrichment_result("track", track_id, result, dynamic_only=True)
            covered_ids.add(track_id)
            refreshed += 1
        except Exception as exc:
            errors += 1
            if first_error is None:
                first_error = f"store popularity {track_id}: {exc}"
            log_app_event(
                "enrichment",
                f"Failed storing batch popularity for {track_id}",
                err=str(exc),
            )

    if single_budget > 0:
        fallback_tracks = [
            t for t in popularity_tracks
            if t.get("track_id") and t.get("track_id") not in covered_ids
        ][:single_budget]
        fallback_done, fallback_errs, fallback_first_err = _process_single_entities(
            fallback_tracks,
            "track",
            "track_id",
            _TRACK_ID_KEYS,
            enrich_track,
            dynamic_only=True,
        )
        refreshed += fallback_done
        errors += fallback_errs
        if first_error is None:
            first_error = fallback_first_err

    return refreshed, errors, first_error


def run_nightly_enrichment(single_cap: int = 100, batch_cap: int = 500) -> dict:
    """Run basic and weekly popularity enrichment and return counts processed."""
    started = time.monotonic()
    single_limit = max(0, int(single_cap))
    batch_limit = max(0, int(batch_cap))

    queue = get_enrichment_queue(limit=single_limit, batch_limit=batch_limit)
    basic_tracks = (queue.get("basic_tracks") or [])[:single_limit]
    basic_artists = (queue.get("basic_artists") or [])[:single_limit]
    popularity_tracks = (queue.get("popularity_tracks") or [])[:batch_limit]

    tracks_enriched, track_errors, track_err = _process_single_entities(
        basic_tracks,
        "track",
        "track_id",
        _TRACK_ID_KEYS,
        enrich_track,
        dynamic_only=False,
    )
    artists_enriched, artist_errors, artist_err = _process_single_entities(
        basic_artists,
        "artist",
        "artist_id",
        _ARTIST_ID_KEYS,
        enrich_artist,
        dynamic_only=False,
    )

    remaining_single_budget = max(0, single_limit - tracks_enriched)
    popularity_refreshed, pop_errors, pop_err = _process_popularity_refresh(
        popularity_tracks,
        remaining_single_budget,
    )

    total_errors = track_errors + artist_errors + pop_errors
    first_error = track_err or artist_err or pop_err
    elapsed_sec = round(time.monotonic() - started, 2)
    summary = {
        "tracks_enriched": tracks_enriched,
        "artists_enriched": artists_enriched,
        "popularity_refreshed": popularity_refreshed,
        "errors": total_errors,
        "elapsed_sec": elapsed_sec,
    }
    log_app_event(
        "enrichment",
        (
            f"Nightly enrichment complete: tracks={tracks_enriched}, "
            f"artists={artists_enriched}, popularity={popularity_refreshed}, errors={total_errors}"
        ),
        exec_time=elapsed_sec,
        data_event=summary,
        err=first_error,
    )
    if total_errors > 0:
        raise RuntimeError(
            f"Enrichment finished with {total_errors} error(s); "
            f"tracks={tracks_enriched}, artists={artists_enriched}. First error: {first_error}"
        )
    return summary
