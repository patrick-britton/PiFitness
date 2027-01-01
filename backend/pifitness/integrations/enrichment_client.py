"""Rate-limited HTTP client and MusicBrainz / ListenBrainz adapters.

Provides a thread-safe per-host throttled HTTP JSON client (<= 1 req/s per host
with exponential backoff on 429/5xx honoring Retry-After) and adapters for
MusicBrainz track/artist resolution and ListenBrainz popularity/similarity.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from typing import Any
from urllib.parse import quote

import requests

logger = logging.getLogger(__name__)

MIN_HOST_INTERVAL_S = 1.05
DEFAULT_TIMEOUT_S = 10.0
DEFAULT_MAX_RETRIES = 2
USER_AGENT = "PiFitness/1.0 (https://github.com/rickb/pifitness; contact@pifitness.local)"

MUSICBRAINZ_BASE_URL = "https://musicbrainz.org/ws/2"
LISTENBRAINZ_BASE_URL = "https://api.listenbrainz.org/1"
LISTENBRAINZ_LABS_URL = "https://labs.api.listenbrainz.org"

_HOST_LOCK = threading.Lock()
_HOST_LAST_CALL: dict[str, float] = {}
_SESSION_LOCK = threading.Lock()
_SESSION: requests.Session | None = None

_PAREN_SUFFIX_RE = re.compile(
    r"\s*[\(\[](?:feat\.?|ft\.?|remaster(?:ed)?|deluxe|live|mono|stereo|bonus|edit|version|mix)[^\)\]]*[\)\]]",
    re.IGNORECASE,
)
_DASH_SUFFIX_RE = re.compile(
    r"\s+-\s+(?:\d{4}\s+)?(?:remaster(?:ed)?|live|mono|stereo|radio edit|single version|album version).*$",
    re.IGNORECASE,
)
_DISCOGS_ID_RE = re.compile(r"discogs\.com/(?:artist|release|master)/(\d+)", re.IGNORECASE)
_WIKIDATA_ID_RE = re.compile(r"wikidata\.org/(?:wiki|entity)/(Q\d+)", re.IGNORECASE)


def _get_session() -> requests.Session:
    """Return a shared requests.Session configured with a contact User-Agent."""
    global _SESSION
    with _SESSION_LOCK:
        if _SESSION is None:
            session = requests.Session()
            session.headers.update(
                {
                    "User-Agent": USER_AGENT,
                    "Accept": "application/json",
                }
            )
            _SESSION = session
        return _SESSION


def _wait_for_host_slot(host_key: str, min_interval: float = MIN_HOST_INTERVAL_S) -> None:
    """Enforce per-host <= 1 req/s pacing across threads."""
    with _HOST_LOCK:
        now = time.monotonic()
        last = _HOST_LAST_CALL.get(host_key)
        if last is not None:
            elapsed = now - last
            if elapsed < min_interval:
                time.sleep(min_interval - elapsed)
        _HOST_LAST_CALL[host_key] = time.monotonic()


def _parse_retry_after(header_value: str | None, default_delay: float) -> float:
    """Parse numeric Retry-After header seconds, falling back to default_delay."""
    if not header_value:
        return default_delay
    try:
        parsed = float(header_value.strip())
        return max(1.0, min(parsed, 120.0))
    except (TypeError, ValueError):
        return default_delay


def request_json(host_key: str, method: str, url: str, **kwargs: Any) -> tuple[int, dict | None]:
    """Rate-limited HTTP JSON call with exponential backoff on 429/5xx.

    Honors Retry-After headers on 429/503 responses and treats 404 as a clean
    not-found result without retrying.
    """
    max_retries = int(kwargs.pop("max_retries", DEFAULT_MAX_RETRIES))
    min_interval = float(kwargs.pop("min_interval", MIN_HOST_INTERVAL_S))
    kwargs.setdefault("timeout", DEFAULT_TIMEOUT_S)

    session = _get_session()
    last_status = 0

    for attempt in range(max_retries + 1):
        _wait_for_host_slot(host_key, min_interval=min_interval)
        try:
            resp = session.request(method.upper(), url, **kwargs)
            last_status = resp.status_code
        except requests.RequestException as exc:
            if attempt >= max_retries:
                logger.warning("HTTP error for %s %s: %s", method, url, exc)
                return last_status, None
            delay = 1.5 * (2**attempt)
            time.sleep(delay)
            continue

        if resp.status_code == 404:
            return 404, None

        if resp.status_code == 429 or 500 <= resp.status_code < 600:
            if attempt >= max_retries:
                logger.warning("HTTP %s exhausted retries for %s", resp.status_code, url)
                return resp.status_code, None
            backoff = 1.5 * (2**attempt)
            delay = _parse_retry_after(resp.headers.get("Retry-After"), backoff)
            time.sleep(delay)
            continue

        if 200 <= resp.status_code < 300:
            if not resp.content:
                return resp.status_code, {}
            try:
                return resp.status_code, resp.json()
            except ValueError:
                return resp.status_code, None

        return resp.status_code, None

    return last_status, None


def _clean_title(title: str) -> str:
    """Strip common remaster/live/featuring suffixes for fallback text search."""
    cleaned = _PAREN_SUFFIX_RE.sub("", title or "").strip()
    cleaned = _DASH_SUFFIX_RE.sub("", cleaned).strip()
    return cleaned or (title or "").strip()


def _normalize_tags(raw_tags: list[dict] | None, raw_genres: list[dict] | None = None) -> list[dict[str, Any]]:
    """Combine MusicBrainz tags and genres into deduplicated {tag, weight} entries."""
    by_name: dict[str, float] = {}
    for item in (raw_tags or []) + (raw_genres or []):
        name = str(item.get("name") or "").strip().lower()
        if not name:
            continue
        count = item.get("count")
        weight = float(count) if isinstance(count, (int, float)) and count > 0 else 1.0
        if name not in by_name or weight > by_name[name]:
            by_name[name] = weight
    return [{"tag": tag, "weight": weight} for tag, weight in sorted(by_name.items())]


def _extract_mb_releases(recording: dict[str, Any]) -> tuple[str | None, list[dict[str, Any]]]:
    """Extract primary release MBID and compact release list from a recording payload."""
    releases: list[dict[str, Any]] = []
    primary_id: str | None = None
    for rel in recording.get("releases") or []:
        rel_id = rel.get("id")
        if not rel_id:
            continue
        if primary_id is None:
            primary_id = rel_id
        releases.append(
            {
                "id": rel_id,
                "title": rel.get("title"),
                "date": rel.get("date"),
                "status": rel.get("status"),
            }
        )
    return primary_id, releases


def _fetch_mb_recording_detail(mbid: str) -> tuple[int, dict[str, Any] | None]:
    url = f"{MUSICBRAINZ_BASE_URL}/recording/{quote(mbid)}?inc=artists+releases+tags+genres+url-rels&fmt=json"
    return request_json("musicbrainz", "GET", url)


def musicbrainz_track(track: dict, ids: dict) -> dict:
    """Resolve MBID, tags, genres, and releases via ISRC then cleaned title/artist."""
    result: dict[str, Any] = {
        "source": "musicbrainz",
        "found": False,
        "mbid": None,
        "release_mbid": None,
        "match_method": None,
        "match_confidence": 0.0,
        "tags": [],
        "releases": [],
        "raw_status": 0,
        "raw_payload": None,
    }

    existing_mbid = (ids or {}).get("musicbrainz_recording_id") or (track or {}).get("mbid")
    isrc = ((track or {}).get("isrc") or (track or {}).get("track_isrc") or "").strip()
    title = ((track or {}).get("title") or (track or {}).get("track_name") or "").strip()
    artist_name = ((track or {}).get("artist_name") or (track or {}).get("artist") or "").strip()

    recording: dict[str, Any] | None = None

    if existing_mbid:
        status, payload = _fetch_mb_recording_detail(existing_mbid)
        result["raw_status"] = status
        if status == 200 and isinstance(payload, dict) and payload.get("id"):
            recording = payload
            result["match_method"] = "mbid"
            result["match_confidence"] = 1.0

    if recording is None and isrc:
        url = f"{MUSICBRAINZ_BASE_URL}/isrc/{quote(isrc)}?inc=artists+releases+tags+genres&fmt=json"
        status, payload = request_json("musicbrainz", "GET", url)
        result["raw_status"] = status
        recordings = (payload or {}).get("recordings") if isinstance(payload, dict) else None
        if status != 200 or not recordings:
            logger.debug(
                "MusicBrainz ISRC lookup missed for %s (status=%s, count=%s)",
                isrc,
                status,
                len(recordings) if isinstance(recordings, list) else 0,
            )
        if status == 200 and recordings:
            candidate = recordings[0]
            candidate_id = candidate.get("id")
            if candidate_id:
                d_status, d_payload = _fetch_mb_recording_detail(candidate_id)
                if d_status == 200 and isinstance(d_payload, dict):
                    recording = d_payload
                    result["raw_status"] = d_status
                else:
                    recording = candidate
            else:
                recording = candidate
            result["match_method"] = "isrc"
            result["match_confidence"] = 0.95

    if recording is None and title and artist_name:
        cleaned = _clean_title(title)
        query = f'recording:"{cleaned}" AND artist:"{artist_name}"'
        url = f"{MUSICBRAINZ_BASE_URL}/recording?query={quote(query)}&limit=5&fmt=json"
        status, payload = request_json("musicbrainz", "GET", url)
        result["raw_status"] = status
        hits = (payload or {}).get("recordings") if isinstance(payload, dict) else None
        if status == 200 and hits:
            chosen = None
            confidence = 0.0
            for hit in hits:
                hit_title = (hit.get("title") or "").strip().lower()
                hit_artists = " ".join(
                    (ac.get("name") or "").strip().lower()
                    for ac in (hit.get("artist-credit") or [])
                    if isinstance(ac, dict)
                )
                if hit_title == cleaned.lower() and artist_name.lower() in hit_artists:
                    chosen = hit
                    confidence = 0.85
                    break
            if chosen is None and (hits[0].get("score") or 0) >= 85:
                chosen = hits[0]
                confidence = 0.70

            if chosen and chosen.get("id"):
                d_status, d_payload = _fetch_mb_recording_detail(chosen["id"])
                if d_status == 200 and isinstance(d_payload, dict):
                    recording = d_payload
                    result["raw_status"] = d_status
                else:
                    recording = chosen
                result["match_method"] = "title_artist"
                result["match_confidence"] = confidence

    if recording is None:
        return result

    release_mbid, releases = _extract_mb_releases(recording)
    result["found"] = True
    result["mbid"] = recording.get("id")
    result["release_mbid"] = release_mbid
    result["tags"] = _normalize_tags(recording.get("tags"), recording.get("genres"))
    result["releases"] = releases
    result["raw_payload"] = recording
    return result


def _fetch_mb_artist_detail(mbid: str) -> tuple[int, dict[str, Any] | None]:
    url = f"{MUSICBRAINZ_BASE_URL}/artist/{quote(mbid)}?inc=tags+genres+url-rels&fmt=json"
    return request_json("musicbrainz", "GET", url)


def _extract_artist_external_links(artist_payload: dict[str, Any]) -> tuple[str | None, str | None]:
    """Extract Discogs artist ID and Wikidata Q-ID from MusicBrainz url-rels."""
    discogs_id: str | None = None
    wikidata_id: str | None = None
    for rel in artist_payload.get("relations") or []:
        url_obj = rel.get("url") or {}
        resource = str(url_obj.get("resource") or "")
        if not resource:
            continue
        if discogs_id is None:
            m_discogs = _DISCOGS_ID_RE.search(resource)
            if m_discogs:
                discogs_id = m_discogs.group(1)
        if wikidata_id is None:
            m_wiki = _WIKIDATA_ID_RE.search(resource)
            if m_wiki:
                wikidata_id = m_wiki.group(1)
    return discogs_id, wikidata_id


def musicbrainz_artist(artist: dict, ids: dict) -> dict:
    """Resolve artist MBID, links (Discogs/Wikidata), and tags via Spotify URL or name."""
    result: dict[str, Any] = {
        "source": "musicbrainz",
        "found": False,
        "mbid": None,
        "discogs_artist_id": None,
        "wikidata_id": None,
        "match_method": None,
        "match_confidence": 0.0,
        "tags": [],
        "raw_status": 0,
        "raw_payload": None,
    }

    existing_mbid = (ids or {}).get("musicbrainz_artist_id")
    artist_id = ((artist or {}).get("artist_id") or "").strip()
    spotify_url = ((artist or {}).get("spotify_url") or "").strip()
    if not spotify_url and artist_id:
        spotify_url = f"https://open.spotify.com/artist/{artist_id}"
    name = ((artist or {}).get("name") or (artist or {}).get("artist_name") or "").strip()

    artist_payload: dict[str, Any] | None = None

    if existing_mbid:
        status, payload = _fetch_mb_artist_detail(existing_mbid)
        result["raw_status"] = status
        if status == 200 and isinstance(payload, dict) and payload.get("id"):
            artist_payload = payload
            result["match_method"] = "mbid"
            result["match_confidence"] = 1.0

    if artist_payload is None and spotify_url:
        url = f"{MUSICBRAINZ_BASE_URL}/url?resource={quote(spotify_url, safe='')}&inc=artist-rels&fmt=json"
        status, payload = request_json("musicbrainz", "GET", url)
        result["raw_status"] = status
        if status == 200 and isinstance(payload, dict):
            for rel in payload.get("relations") or []:
                rel_artist = rel.get("artist") or {}
                rel_mbid = rel_artist.get("id")
                if rel_mbid:
                    d_status, d_payload = _fetch_mb_artist_detail(rel_mbid)
                    if d_status == 200 and isinstance(d_payload, dict):
                        artist_payload = d_payload
                        result["raw_status"] = d_status
                    else:
                        artist_payload = rel_artist
                    result["match_method"] = "spotify_url"
                    result["match_confidence"] = 0.98
                    break

    if artist_payload is None and name:
        query = f'artist:"{name}"'
        url = f"{MUSICBRAINZ_BASE_URL}/artist?query={quote(query)}&limit=5&fmt=json"
        status, payload = request_json("musicbrainz", "GET", url)
        result["raw_status"] = status
        hits = (payload or {}).get("artists") if isinstance(payload, dict) else None
        if status == 200 and hits:
            chosen = None
            confidence = 0.0
            for hit in hits:
                if (hit.get("name") or "").strip().lower() == name.lower():
                    chosen = hit
                    confidence = 0.85
                    break
            if chosen is None and (hits[0].get("score") or 0) >= 90:
                chosen = hits[0]
                confidence = 0.75

            if chosen and chosen.get("id"):
                d_status, d_payload = _fetch_mb_artist_detail(chosen["id"])
                if d_status == 200 and isinstance(d_payload, dict):
                    artist_payload = d_payload
                    result["raw_status"] = d_status
                else:
                    artist_payload = chosen
                result["match_method"] = "name"
                result["match_confidence"] = confidence

    if artist_payload is None:
        return result

    discogs_id, wikidata_id = _extract_artist_external_links(artist_payload)
    result["found"] = True
    result["mbid"] = artist_payload.get("id")
    result["discogs_artist_id"] = discogs_id
    result["wikidata_id"] = wikidata_id
    result["tags"] = _normalize_tags(artist_payload.get("tags"), artist_payload.get("genres"))
    result["raw_payload"] = artist_payload
    return result


def listenbrainz_popularity_batch(mbids: list[str], entity_type: str) -> dict:
    """Batch-fetch popularity (>= 5 MBIDs per call) from ListenBrainz."""
    clean_mbids = list(dict.fromkeys(m.strip() for m in (mbids or []) if m and m.strip()))
    if not clean_mbids:
        return {}

    normalized_type = entity_type.strip().lower()
    if normalized_type not in ("recording", "artist"):
        raise ValueError(f"Unsupported ListenBrainz entity_type: {entity_type}")

    url = f"{LISTENBRAINZ_BASE_URL}/popularity/{normalized_type}"
    body_key = "recording_mbids" if normalized_type == "recording" else "artist_mbids"
    id_field = "recording_mbid" if normalized_type == "recording" else "artist_mbid"

    results: dict[str, dict[str, Any]] = {}
    batch_size = 50
    for idx in range(0, len(clean_mbids), batch_size):
        chunk = clean_mbids[idx : idx + batch_size]
        status, payload = request_json("listenbrainz", "POST", url, json={body_key: chunk})
        if status != 200 or not isinstance(payload, list):
            continue
        for item in payload:
            if not isinstance(item, dict):
                continue
            mbid = item.get(id_field)
            if not mbid:
                continue
            results[mbid] = {
                "listen_count": item.get("total_listen_count"),
                "listener_count": item.get("total_user_count"),
                "raw": item,
            }
    return results


def listenbrainz_similar_artists(artist_mbid: str, limit: int = 25) -> list[dict[str, Any]]:
    """Fetch similar artists for a MusicBrainz artist ID from ListenBrainz Labs."""
    if not artist_mbid:
        return []
    algo = "session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30"
    url = (
        f"{LISTENBRAINZ_LABS_URL}/similar-artists/json"
        f"?artist_mbids={quote(artist_mbid)}&algorithm={quote(algo)}"
    )
    status, payload = request_json("listenbrainz", "GET", url)
    if status != 200 or not isinstance(payload, list):
        return []
    similar: list[dict[str, Any]] = []
    for item in payload[:limit]:
        if not isinstance(item, dict):
            continue
        sim_name = (item.get("name") or item.get("artist_name") or "").strip()
        sim_mbid = item.get("artist_mbid") or item.get("mbid")
        score = item.get("score")
        if not sim_name and not sim_mbid:
            continue
        similar.append(
            {
                "similar_artist_name": sim_name or None,
                "similar_artist_id": None,
                "similar_mbid": sim_mbid,
                "similarity_score": float(score) if isinstance(score, (int, float)) else None,
            }
        )
    return similar


def listenbrainz_similar_tracks(recording_mbid: str, limit: int = 25) -> list[dict[str, Any]]:
    """Fetch similar recordings for a MusicBrainz recording ID from ListenBrainz Labs."""
    if not recording_mbid:
        return []
    algos = (
        "session_based_days_7500_session_300_contribution_5_threshold_15_limit_50_skip_30",
        "session_based_days_7500_session_300_contribution_5_threshold_10_limit_50_skip_30",
    )
    payload: Any = None
    for algo in algos:
        url = (
            f"{LISTENBRAINZ_LABS_URL}/similar-recordings/json"
            f"?recording_mbids={quote(recording_mbid)}&algorithm={quote(algo)}"
        )
        status, resp = request_json("listenbrainz", "GET", url)
        if status == 200 and isinstance(resp, list) and resp:
            payload = resp
            break
    if not isinstance(payload, list):
        return []
    similar: list[dict[str, Any]] = []
    for item in payload[:limit]:
        if not isinstance(item, dict):
            continue
        sim_title = (item.get("recording_name") or item.get("name") or "").strip()
        sim_artist = (item.get("artist_credit_name") or item.get("artist_name") or "").strip()
        sim_mbid = item.get("recording_mbid") or item.get("mbid")
        raw_score = item.get("score")
        if not sim_title and not sim_mbid:
            continue
        if isinstance(raw_score, (int, float)):
            sim_score: float | None = float(raw_score)
        else:
            sim_score = None
        similar.append(
            {
                "source": "listenbrainz",
                "similar_title": sim_title or None,
                "similar_artist": sim_artist or None,
                "similar_track_id": None,
                "similar_isrc": None,
                "similar_mbid": sim_mbid,
                "similarity_score": sim_score,
            }
        )
    return similar
