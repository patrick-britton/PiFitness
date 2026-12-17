"""Multi-source music enrichment adapters and orchestrators.

Integrates MusicBrainz, ListenBrainz, Deezer, TheAudioDB, and Discogs (when
credentials are configured in api_services) via the shared rate-limited HTTP
client in enrichment_client.py. Last.fm is intentionally excluded.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import logging
import math
from typing import Any
from urllib.parse import quote

from pifitness.integrations._common import load_api_credentials
from pifitness.integrations.enrichment_client import (
    listenbrainz_popularity_batch,
    listenbrainz_similar_artists,
    listenbrainz_similar_tracks,
    musicbrainz_artist,
    musicbrainz_track,
    request_json,
)

logger = logging.getLogger(__name__)

DEEZER_BASE_URL = "https://api.deezer.com"
THEAUDIODB_BASE_URL = "https://www.theaudiodb.com/api/v1/json/2"
DISCOGS_BASE_URL = "https://api.discogs.com"


def _discogs_auth_headers() -> dict[str, str] | None:
    """Build Discogs Authorization header from api_services credentials, or None."""
    try:
        creds = load_api_credentials("discogs")
    except Exception as exc:
        logger.debug("Discogs credentials lookup failed: %s", exc)
        return None
    if not creds or not isinstance(creds, dict):
        return None

    token = creds.get("token") or creds.get("personal_access_token") or creds.get("api_token")
    if token:
        return {"Authorization": f"Discogs token={token}"}

    key = creds.get("consumer_key") or creds.get("key") or creds.get("api_key")
    secret = creds.get("consumer_secret") or creds.get("secret") or creds.get("api_secret")
    if key and secret:
        return {"Authorization": f"Discogs key={key}, secret={secret}"}
    return None


def _deezer_track(track: dict, ids: dict) -> dict[str, Any]:
    """Fetch track metadata and rank from Deezer by ID, ISRC, or artist+title."""
    result: dict[str, Any] = {
        "source": "deezer",
        "found": False,
        "deezer_track_id": None,
        "popularity_rank": None,
        "popularity_score": None,
        "raw_status": 0,
        "raw_payload": None,
    }
    existing_id = (ids or {}).get("deezer_track_id")
    isrc = ((track or {}).get("isrc") or (track or {}).get("track_isrc") or "").strip()
    title = ((track or {}).get("title") or (track or {}).get("track_name") or "").strip()
    artist = ((track or {}).get("artist_name") or (track or {}).get("artist") or "").strip()

    payload: dict[str, Any] | None = None
    if existing_id:
        status, data = request_json("deezer", "GET", f"{DEEZER_BASE_URL}/track/{quote(str(existing_id))}")
        result["raw_status"] = status
        if status == 200 and isinstance(data, dict) and data.get("id") and "error" not in data:
            payload = data

    if payload is None and isrc:
        status, data = request_json("deezer", "GET", f"{DEEZER_BASE_URL}/track/isrc:{quote(isrc)}")
        result["raw_status"] = status
        if status == 200 and isinstance(data, dict) and data.get("id") and "error" not in data:
            payload = data

    if payload is None and title and artist:
        query = f'artist:"{artist}" track:"{title}"'
        status, data = request_json(
            "deezer",
            "GET",
            f"{DEEZER_BASE_URL}/search/track?q={quote(query)}&limit=5",
        )
        result["raw_status"] = status
        items = (data or {}).get("data") if isinstance(data, dict) else None
        if status == 200 and items:
            payload = items[0]

    if payload is None:
        return result

    rank = payload.get("rank")
    result["found"] = True
    result["deezer_track_id"] = str(payload.get("id"))
    result["popularity_rank"] = int(rank) if isinstance(rank, (int, float)) else None
    result["popularity_score"] = (
        round(min(1.0, math.log10(max(1, int(rank))) / 6.0), 4)
        if isinstance(rank, (int, float)) and rank > 0
        else None
    )
    result["raw_payload"] = payload
    return result


def _deezer_artist(artist: dict, ids: dict, include_related: bool = True) -> dict[str, Any]:
    """Fetch artist fan counts and related artists from Deezer."""
    result: dict[str, Any] = {
        "source": "deezer",
        "found": False,
        "deezer_artist_id": None,
        "fan_count": None,
        "popularity_score": None,
        "similar_artists": [],
        "raw_status": 0,
        "raw_payload": None,
    }
    existing_id = (ids or {}).get("deezer_artist_id")
    name = ((artist or {}).get("name") or (artist or {}).get("artist_name") or "").strip()

    payload: dict[str, Any] | None = None
    if existing_id:
        status, data = request_json("deezer", "GET", f"{DEEZER_BASE_URL}/artist/{quote(str(existing_id))}")
        result["raw_status"] = status
        if status == 200 and isinstance(data, dict) and data.get("id") and "error" not in data:
            payload = data

    if payload is None and name:
        status, data = request_json("deezer", "GET", f"{DEEZER_BASE_URL}/search/artist?q={quote(name)}&limit=5")
        result["raw_status"] = status
        items = (data or {}).get("data") if isinstance(data, dict) else None
        if status == 200 and items:
            chosen = next(
                (item for item in items if (item.get("name") or "").strip().lower() == name.lower()),
                items[0],
            )
            payload = chosen

    if payload is None:
        return result

    dz_id = str(payload.get("id"))
    nb_fan = payload.get("nb_fan")
    result["found"] = True
    result["deezer_artist_id"] = dz_id
    result["fan_count"] = int(nb_fan) if isinstance(nb_fan, (int, float)) else None
    result["popularity_score"] = (
        round(min(1.0, math.log10(max(1, int(nb_fan))) / 7.0), 4)
        if isinstance(nb_fan, (int, float)) and nb_fan > 0
        else None
    )
    result["raw_payload"] = payload

    if include_related:
        rel_status, rel_data = request_json("deezer", "GET", f"{DEEZER_BASE_URL}/artist/{quote(dz_id)}/related?limit=25")
        rel_items = (rel_data or {}).get("data") if isinstance(rel_data, dict) else None
        if rel_status == 200 and rel_items:
            for rank_idx, item in enumerate(rel_items):
                rel_name = (item.get("name") or "").strip()
                rel_id = item.get("id")
                if not rel_name and not rel_id:
                    continue
                result["similar_artists"].append(
                    {
                        "source": "deezer",
                        "similar_artist_name": rel_name or None,
                        "similar_artist_id": str(rel_id) if rel_id else None,
                        "similar_mbid": None,
                        "similarity_score": round(max(0.1, 1.0 - (rank_idx * 0.03)), 4),
                    }
                )
    return result


def _theaudiodb_tags(item: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract normalized genre/style/mood tags from a TheAudioDB record."""
    tags: list[dict[str, Any]] = []
    for field, weight in (("strGenre", 1.0), ("strStyle", 0.9), ("strMood", 0.8)):
        val = (item.get(field) or "").strip().lower()
        if val and val != "none":
            tags.append({"tag": val, "weight": weight})
    return tags


def _theaudiodb_track(track: dict, ids: dict) -> dict[str, Any]:
    """Fetch track tags and listener stats from TheAudioDB."""
    result: dict[str, Any] = {
        "source": "theaudiodb",
        "found": False,
        "theaudiodb_track_id": None,
        "tags": [],
        "listener_count": None,
        "listen_count": None,
        "popularity_score": None,
        "raw_status": 0,
        "raw_payload": None,
    }
    existing_id = (ids or {}).get("theaudiodb_track_id")
    title = ((track or {}).get("title") or (track or {}).get("track_name") or "").strip()
    artist = ((track or {}).get("artist_name") or (track or {}).get("artist") or "").strip()

    item: dict[str, Any] | None = None
    if existing_id:
        status, data = request_json("theaudiodb", "GET", f"{THEAUDIODB_BASE_URL}/track.php?h={quote(str(existing_id))}")
        result["raw_status"] = status
        tracks = (data or {}).get("track") if isinstance(data, dict) else None
        if status == 200 and tracks:
            item = tracks[0]

    if item is None and title and artist:
        url = f"{THEAUDIODB_BASE_URL}/searchtrack.php?s={quote(artist)}&t={quote(title)}"
        status, data = request_json("theaudiodb", "GET", url)
        result["raw_status"] = status
        tracks = (data or {}).get("track") if isinstance(data, dict) else None
        if status == 200 and tracks:
            item = tracks[0]

    if item is None:
        return result

    result["found"] = True
    result["theaudiodb_track_id"] = str(item.get("idTrack")) if item.get("idTrack") else None
    result["tags"] = _theaudiodb_tags(item)
    for key, out_key in (("intTotalListeners", "listener_count"), ("intTotalPlays", "listen_count")):
        raw_val = item.get(key)
        try:
            if raw_val is not None and str(raw_val).strip():
                result[out_key] = int(float(raw_val))
        except (TypeError, ValueError):
            pass
    score_val = item.get("intScore")
    try:
        if score_val is not None and str(score_val).strip():
            result["popularity_score"] = round(min(1.0, float(score_val) / 10.0), 4)
    except (TypeError, ValueError):
        pass
    result["raw_payload"] = item
    return result


def _theaudiodb_artist(artist: dict, ids: dict, mbid: str | None = None) -> dict[str, Any]:
    """Fetch artist tags from TheAudioDB by MBID, ID, or name."""
    result: dict[str, Any] = {
        "source": "theaudiodb",
        "found": False,
        "theaudiodb_artist_id": None,
        "tags": [],
        "raw_status": 0,
        "raw_payload": None,
    }
    existing_id = (ids or {}).get("theaudiodb_artist_id")
    name = ((artist or {}).get("name") or (artist or {}).get("artist_name") or "").strip()

    item: dict[str, Any] | None = None
    if mbid:
        status, data = request_json("theaudiodb", "GET", f"{THEAUDIODB_BASE_URL}/artist-mb.php?i={quote(mbid)}")
        result["raw_status"] = status
        artists = (data or {}).get("artists") if isinstance(data, dict) else None
        if status == 200 and artists:
            item = artists[0]

    if item is None and existing_id:
        status, data = request_json("theaudiodb", "GET", f"{THEAUDIODB_BASE_URL}/artist.php?i={quote(str(existing_id))}")
        result["raw_status"] = status
        artists = (data or {}).get("artists") if isinstance(data, dict) else None
        if status == 200 and artists:
            item = artists[0]

    if item is None and name:
        status, data = request_json("theaudiodb", "GET", f"{THEAUDIODB_BASE_URL}/search.php?s={quote(name)}")
        result["raw_status"] = status
        artists = (data or {}).get("artists") if isinstance(data, dict) else None
        if status == 200 and artists:
            item = artists[0]

    if item is None:
        return result

    result["found"] = True
    result["theaudiodb_artist_id"] = str(item.get("idArtist")) if item.get("idArtist") else None
    result["tags"] = _theaudiodb_tags(item)
    result["raw_payload"] = item
    return result


def _discogs_track(track: dict, ids: dict, headers: dict[str, str]) -> dict[str, Any]:
    """Fetch release genres/styles and community counts from Discogs."""
    result: dict[str, Any] = {
        "source": "discogs",
        "found": False,
        "discogs_release_id": None,
        "tags": [],
        "popularity_score": None,
        "raw_status": 0,
        "raw_payload": None,
    }
    release_id = (ids or {}).get("discogs_release_id")
    title = ((track or {}).get("title") or (track or {}).get("track_name") or "").strip()
    artist = ((track or {}).get("artist_name") or (track or {}).get("artist") or "").strip()

    payload: dict[str, Any] | None = None
    if release_id:
        status, data = request_json(
            "discogs",
            "GET",
            f"{DISCOGS_BASE_URL}/releases/{quote(str(release_id))}",
            headers=headers,
        )
        result["raw_status"] = status
        if status == 200 and isinstance(data, dict) and data.get("id"):
            payload = data

    if payload is None and title and artist:
        url = f"{DISCOGS_BASE_URL}/database/search?artist={quote(artist)}&track={quote(title)}&type=release&per_page=5"
        status, data = request_json("discogs", "GET", url, headers=headers)
        result["raw_status"] = status
        hits = (data or {}).get("results") if isinstance(data, dict) else None
        if status == 200 and hits:
            payload = hits[0]

    if payload is None:
        return result

    tags: list[dict[str, Any]] = []
    for field, weight in (("genres", 1.0), ("genre", 1.0), ("styles", 0.9), ("style", 0.9)):
        for val in payload.get(field) or []:
            tag = str(val).strip().lower()
            if tag:
                tags.append({"tag": tag, "weight": weight})

    community = payload.get("community") or {}
    have = community.get("have") or 0
    want = community.get("want") or 0
    total_interest = (int(have) if isinstance(have, (int, float)) else 0) + (
        int(want) if isinstance(want, (int, float)) else 0
    )

    result["found"] = True
    result["discogs_release_id"] = str(payload.get("id")) if payload.get("id") else None
    result["tags"] = tags
    result["popularity_score"] = (
        round(min(1.0, math.log10(max(1, total_interest)) / 5.0), 4) if total_interest > 0 else None
    )
    result["raw_payload"] = payload
    return result


def _discogs_artist(artist: dict, ids: dict, headers: dict[str, str]) -> dict[str, Any]:
    """Fetch Discogs artist metadata by ID or name."""
    result: dict[str, Any] = {
        "source": "discogs",
        "found": False,
        "discogs_artist_id": None,
        "raw_status": 0,
        "raw_payload": None,
    }
    discogs_id = (ids or {}).get("discogs_artist_id")
    name = ((artist or {}).get("name") or (artist or {}).get("artist_name") or "").strip()

    payload: dict[str, Any] | None = None
    if discogs_id:
        status, data = request_json(
            "discogs",
            "GET",
            f"{DISCOGS_BASE_URL}/artists/{quote(str(discogs_id))}",
            headers=headers,
        )
        result["raw_status"] = status
        if status == 200 and isinstance(data, dict) and data.get("id"):
            payload = data

    if payload is None and name:
        url = f"{DISCOGS_BASE_URL}/database/search?q={quote(name)}&type=artist&per_page=5"
        status, data = request_json("discogs", "GET", url, headers=headers)
        result["raw_status"] = status
        hits = (data or {}).get("results") if isinstance(data, dict) else None
        if status == 200 and hits:
            payload = hits[0]

    if payload is None:
        return result

    result["found"] = True
    result["discogs_artist_id"] = str(payload.get("id")) if payload.get("id") else None
    result["raw_payload"] = payload
    return result


def enrich_track(track: dict, ids: dict, dynamic_only: bool = False) -> dict:
    """Fetch track metadata/popularity across enabled sources and return a uniform envelope."""
    known_ids = dict(ids or {})
    tags: list[dict[str, Any]] = []
    similar_tracks: list[dict[str, Any]] = []
    stats: list[dict[str, Any]] = []
    raw_entries: list[dict[str, Any]] = []

    mb_id = known_ids.get("musicbrainz_recording_id")
    mb_release_id = known_ids.get("musicbrainz_release_id")
    match_method = known_ids.get("match_method")
    match_confidence = known_ids.get("match_confidence") or 0.0

    if not dynamic_only or not mb_id:
        with ThreadPoolExecutor(max_workers=4) as pool:
            f_mb = pool.submit(musicbrainz_track, track, known_ids)
            f_dz = pool.submit(_deezer_track, track, known_ids)
            f_adb = pool.submit(_theaudiodb_track, track, known_ids) if not dynamic_only else None
            discogs_headers = _discogs_auth_headers() if not dynamic_only else None
            f_dg = pool.submit(_discogs_track, track, known_ids, discogs_headers) if discogs_headers else None

            mb_res = f_mb.result()
            dz_res = f_dz.result()
            adb_res = f_adb.result() if f_adb else None
            dg_res = f_dg.result() if f_dg else None
    else:
        mb_res = None
        dz_res = _deezer_track(track, known_ids)
        adb_res = None
        dg_res = None

    if mb_res is not None:
        if mb_res.get("raw_payload") is not None:
            raw_entries.append(
                {
                    "source": "musicbrainz",
                    "source_entity_id": mb_res.get("mbid"),
                    "http_status": mb_res.get("raw_status"),
                    "payload": mb_res["raw_payload"],
                }
            )
        if mb_res.get("found"):
            mb_id = mb_res.get("mbid") or mb_id
            mb_release_id = mb_res.get("release_mbid") or mb_release_id
            match_method = mb_res.get("match_method") or match_method
            match_confidence = max(float(match_confidence), float(mb_res.get("match_confidence") or 0.0))
            for item in mb_res.get("tags") or []:
                tags.append({"source": "musicbrainz", "tag": item["tag"], "weight": item["weight"]})

    if dz_res.get("raw_payload") is not None:
        raw_entries.append(
            {
                "source": "deezer",
                "source_entity_id": dz_res.get("deezer_track_id"),
                "http_status": dz_res.get("raw_status"),
                "payload": dz_res["raw_payload"],
            }
        )
    if dz_res.get("found"):
        known_ids["deezer_track_id"] = dz_res.get("deezer_track_id") or known_ids.get("deezer_track_id")
        if dz_res.get("popularity_rank") is not None or dz_res.get("popularity_score") is not None:
            stats.append(
                {
                    "source": "deezer",
                    "listen_count": None,
                    "listener_count": None,
                    "popularity_rank": dz_res.get("popularity_rank"),
                    "popularity_score": dz_res.get("popularity_score"),
                }
            )

    if adb_res is not None:
        if adb_res.get("raw_payload") is not None:
            raw_entries.append(
                {
                    "source": "theaudiodb",
                    "source_entity_id": adb_res.get("theaudiodb_track_id"),
                    "http_status": adb_res.get("raw_status"),
                    "payload": adb_res["raw_payload"],
                }
            )
        if adb_res.get("found"):
            known_ids["theaudiodb_track_id"] = adb_res.get("theaudiodb_track_id") or known_ids.get(
                "theaudiodb_track_id"
            )
            for item in adb_res.get("tags") or []:
                tags.append({"source": "theaudiodb", "tag": item["tag"], "weight": item["weight"]})
            if any(
                adb_res.get(k) is not None for k in ("listen_count", "listener_count", "popularity_score")
            ):
                stats.append(
                    {
                        "source": "theaudiodb",
                        "listen_count": adb_res.get("listen_count"),
                        "listener_count": adb_res.get("listener_count"),
                        "popularity_rank": None,
                        "popularity_score": adb_res.get("popularity_score"),
                    }
                )

    if dg_res is not None:
        if dg_res.get("raw_payload") is not None:
            raw_entries.append(
                {
                    "source": "discogs",
                    "source_entity_id": dg_res.get("discogs_release_id"),
                    "http_status": dg_res.get("raw_status"),
                    "payload": dg_res["raw_payload"],
                }
            )
        if dg_res.get("found"):
            known_ids["discogs_release_id"] = dg_res.get("discogs_release_id") or known_ids.get(
                "discogs_release_id"
            )
            for item in dg_res.get("tags") or []:
                tags.append({"source": "discogs", "tag": item["tag"], "weight": item["weight"]})
            if dg_res.get("popularity_score") is not None:
                stats.append(
                    {
                        "source": "discogs",
                        "listen_count": None,
                        "listener_count": None,
                        "popularity_rank": None,
                        "popularity_score": dg_res.get("popularity_score"),
                    }
                )

    if mb_id:
        lb_map = listenbrainz_popularity_batch([mb_id], "recording")
        lb_item = lb_map.get(mb_id)
        if lb_item:
            listens = lb_item.get("listen_count")
            stats.append(
                {
                    "source": "listenbrainz",
                    "listen_count": listens,
                    "listener_count": lb_item.get("listener_count"),
                    "popularity_rank": None,
                    "popularity_score": (
                        round(min(1.0, math.log10(max(1, int(listens))) / 6.0), 4)
                        if isinstance(listens, (int, float)) and listens > 0
                        else None
                    ),
                }
            )
            raw_entries.append(
                {
                    "source": "listenbrainz",
                    "source_entity_id": mb_id,
                    "http_status": 200,
                    "payload": lb_item.get("raw"),
                }
            )
        if not dynamic_only:
            similar_tracks.extend(listenbrainz_similar_tracks(mb_id))

    return {
        "entity_type": "track",
        "track_id": (track or {}).get("track_id"),
        "xref": {
            "track_isrc": (track or {}).get("isrc") or (track or {}).get("track_isrc"),
            "musicbrainz_recording_id": mb_id,
            "musicbrainz_release_id": mb_release_id,
            "listenbrainz_recording_mbid": mb_id,
            "deezer_track_id": known_ids.get("deezer_track_id"),
            "theaudiodb_track_id": known_ids.get("theaudiodb_track_id"),
            "discogs_release_id": known_ids.get("discogs_release_id"),
            "match_method": match_method,
            "match_confidence": match_confidence or None,
        },
        "tags": tags,
        "similar_tracks": similar_tracks,
        "stats": stats,
        "raw": raw_entries,
    }


def enrich_artist(artist: dict, ids: dict, dynamic_only: bool = False) -> dict:
    """Fetch artist metadata/popularity across enabled sources and return a uniform envelope."""
    known_ids = dict(ids or {})
    tags: list[dict[str, Any]] = []
    similar_artists: list[dict[str, Any]] = []
    stats: list[dict[str, Any]] = []
    raw_entries: list[dict[str, Any]] = []

    mb_id = known_ids.get("musicbrainz_artist_id")
    match_method = known_ids.get("match_method")
    match_confidence = known_ids.get("match_confidence") or 0.0

    if not dynamic_only or not mb_id:
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_mb = pool.submit(musicbrainz_artist, artist, known_ids)
            f_dz = pool.submit(_deezer_artist, artist, known_ids, not dynamic_only)
            discogs_headers = _discogs_auth_headers() if not dynamic_only else None
            f_dg = pool.submit(_discogs_artist, artist, known_ids, discogs_headers) if discogs_headers else None

            mb_res = f_mb.result()
            dz_res = f_dz.result()
            dg_res = f_dg.result() if f_dg else None
    else:
        mb_res = None
        dz_res = _deezer_artist(artist, known_ids, include_related=False)
        dg_res = None

    if mb_res is not None:
        if mb_res.get("raw_payload") is not None:
            raw_entries.append(
                {
                    "source": "musicbrainz",
                    "source_entity_id": mb_res.get("mbid"),
                    "http_status": mb_res.get("raw_status"),
                    "payload": mb_res["raw_payload"],
                }
            )
        if mb_res.get("found"):
            mb_id = mb_res.get("mbid") or mb_id
            known_ids["discogs_artist_id"] = mb_res.get("discogs_artist_id") or known_ids.get("discogs_artist_id")
            match_method = mb_res.get("match_method") or match_method
            match_confidence = max(float(match_confidence), float(mb_res.get("match_confidence") or 0.0))
            for item in mb_res.get("tags") or []:
                tags.append({"source": "musicbrainz", "tag": item["tag"], "weight": item["weight"]})

    if dz_res.get("raw_payload") is not None:
        raw_entries.append(
            {
                "source": "deezer",
                "source_entity_id": dz_res.get("deezer_artist_id"),
                "http_status": dz_res.get("raw_status"),
                "payload": dz_res["raw_payload"],
            }
        )
    if dz_res.get("found"):
        known_ids["deezer_artist_id"] = dz_res.get("deezer_artist_id") or known_ids.get("deezer_artist_id")
        similar_artists.extend(dz_res.get("similar_artists") or [])
        if dz_res.get("fan_count") is not None or dz_res.get("popularity_score") is not None:
            stats.append(
                {
                    "source": "deezer",
                    "listener_count": None,
                    "fan_count": dz_res.get("fan_count"),
                    "popularity_score": dz_res.get("popularity_score"),
                }
            )

    if not dynamic_only:
        adb_res = _theaudiodb_artist(artist, known_ids, mbid=mb_id)
        if adb_res.get("raw_payload") is not None:
            raw_entries.append(
                {
                    "source": "theaudiodb",
                    "source_entity_id": adb_res.get("theaudiodb_artist_id"),
                    "http_status": adb_res.get("raw_status"),
                    "payload": adb_res["raw_payload"],
                }
            )
        if adb_res.get("found"):
            known_ids["theaudiodb_artist_id"] = adb_res.get("theaudiodb_artist_id") or known_ids.get(
                "theaudiodb_artist_id"
            )
            for item in adb_res.get("tags") or []:
                tags.append({"source": "theaudiodb", "tag": item["tag"], "weight": item["weight"]})

    if dg_res is not None:
        if dg_res.get("raw_payload") is not None:
            raw_entries.append(
                {
                    "source": "discogs",
                    "source_entity_id": dg_res.get("discogs_artist_id"),
                    "http_status": dg_res.get("raw_status"),
                    "payload": dg_res["raw_payload"],
                }
            )
        if dg_res.get("found"):
            known_ids["discogs_artist_id"] = dg_res.get("discogs_artist_id") or known_ids.get(
                "discogs_artist_id"
            )

    if mb_id:
        lb_map = listenbrainz_popularity_batch([mb_id], "artist")
        lb_item = lb_map.get(mb_id)
        if lb_item:
            listeners = lb_item.get("listener_count")
            stats.append(
                {
                    "source": "listenbrainz",
                    "listener_count": listeners,
                    "fan_count": None,
                    "popularity_score": (
                        round(min(1.0, math.log10(max(1, int(listeners))) / 6.0), 4)
                        if isinstance(listeners, (int, float)) and listeners > 0
                        else None
                    ),
                }
            )
            raw_entries.append(
                {
                    "source": "listenbrainz",
                    "source_entity_id": mb_id,
                    "http_status": 200,
                    "payload": lb_item.get("raw"),
                }
            )
        if not dynamic_only:
            for sim in listenbrainz_similar_artists(mb_id):
                similar_artists.append(
                    {
                        "source": "listenbrainz",
                        "similar_artist_name": sim.get("similar_artist_name"),
                        "similar_artist_id": sim.get("similar_artist_id"),
                        "similar_mbid": sim.get("similar_mbid"),
                        "similarity_score": sim.get("similarity_score"),
                    }
                )

    return {
        "entity_type": "artist",
        "artist_id": (artist or {}).get("artist_id"),
        "xref": {
            "musicbrainz_artist_id": mb_id,
            "deezer_artist_id": known_ids.get("deezer_artist_id"),
            "theaudiodb_artist_id": known_ids.get("theaudiodb_artist_id"),
            "discogs_artist_id": known_ids.get("discogs_artist_id"),
            "match_method": match_method,
            "match_confidence": match_confidence or None,
        },
        "tags": tags,
        "similar_artists": similar_artists,
        "stats": stats,
        "raw": raw_entries,
    }


def enrich_tracks_batch(tracks: list[dict]) -> dict[str, dict]:
    """Batch-fetch popularity where supported (>= 5 items/call)."""
    mbid_to_tracks: dict[str, list[str]] = {}
    for trk in tracks or []:
        track_id = trk.get("track_id")
        mbid = (trk.get("musicbrainz_recording_id") or trk.get("listenbrainz_recording_mbid") or "").strip()
        if track_id and mbid:
            mbid_to_tracks.setdefault(mbid, []).append(track_id)

    mbids = list(mbid_to_tracks.keys())
    if len(mbids) < 5:
        return {}

    lb_results = listenbrainz_popularity_batch(mbids, "recording")
    out: dict[str, dict] = {}
    for mbid, lb_item in lb_results.items():
        listens = lb_item.get("listen_count")
        pop_score = (
            round(min(1.0, math.log10(max(1, int(listens))) / 6.0), 4)
            if isinstance(listens, (int, float)) and listens > 0
            else None
        )
        stat_row = {
            "source": "listenbrainz",
            "listen_count": listens,
            "listener_count": lb_item.get("listener_count"),
            "popularity_rank": None,
            "popularity_score": pop_score,
        }
        raw_row = {
            "source": "listenbrainz",
            "source_entity_id": mbid,
            "http_status": 200,
            "payload": lb_item.get("raw"),
        }
        for track_id in mbid_to_tracks.get(mbid, []):
            out[track_id] = {
                "entity_type": "track",
                "track_id": track_id,
                "stats": [stat_row],
                "raw": [raw_row],
            }
    return out
