"""Music router actions, recent plays, album art, playlist payload validation and
related helpers with databases and Spotify mocked.
"""

import pytest
import sys
import os
import tempfile
from pathlib import Path
from unittest.mock import patch, MagicMock, call

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from fastapi.testclient import TestClient
from backend.main import app
from pifitness.music.functions import album_image_retrieval
from pifitness.core.files import album_art_path

client = TestClient(app)


# VERIFIED: Contract — POST /api/music/now-playing/skip returns 503 with no Spotify client
@pytest.mark.contract
def test_now_playing_skip_route_exists():
    """POST /api/music/now-playing/skip returns 503 when no Spotify client is available.
    """
    with patch('pifitness.music.router.get_spotify_client_for_music', return_value=None):
        response = client.post("/api/music/now-playing/skip")
        assert response.status_code == 503


# VERIFIED: Contract — POST /api/music/now-playing/promote returns ok false for non-recommendation track
@pytest.mark.contract
def test_now_playing_promote_wrong_context():
    """POST /api/music/now-playing/promote returns ok false saying it applies only to
    recommendations when the track is not a recommendation.
    """
    mock_state = {
        "playing": True,
        "track": {
            "isrc": "TEST123",
            "trackId": "tid1",
            "trackName": "Test Track",
            "context": {"relationshipType": "regular", "parentPlaylistId": None}
        }
    }
    with patch('pifitness.music.router.resolve_now_playing', return_value=mock_state):
        response = client.post("/api/music/now-playing/promote")
        assert response.status_code == 200
        data = response.json()
        assert data["ok"] is False
        assert "only applies to recommendations" in data["message"]


# VERIFIED: Contract — POST /api/music/now-playing/remove returns ok false when playlist family is empty
@pytest.mark.contract
def test_now_playing_remove_family_miss():
    """POST /api/music/now-playing/remove returns ok false saying the playlist cannot be
    found when no playlist family rows match.
    """
    mock_state = {
        "playing": True,
        "track": {
            "isrc": "TEST123",
            "trackName": "Test Track",
            "context": {"relationshipType": "regular", "playlistId": "pl123"}
        }
    }
    with patch('pifitness.music.router.resolve_now_playing', return_value=mock_state), \
         patch('pifitness.music.router.sql_to_dict', return_value=[]):
        response = client.post("/api/music/now-playing/remove")
        assert response.status_code == 200
        data = response.json()
        assert data["ok"] is False
        assert data["message"] == "the playlist cannot be found"


# VERIFIED: Regression — POST /api/music/now-playing/remove calls Spotify remove for every family playlist
@pytest.mark.regression
def test_now_playing_remove_full_flow():
    """POST /api/music/now-playing/remove removes the track from Spotify in every family
    playlist that contains it, parent and child, and reports success.
    """
    mock_state = {
        "playing": True,
        "track": {
            "isrc": "TEST123",
            "trackName": "Test Track",
            "context": {"relationshipType": "regular", "playlistId": "pl123"},
        },
    }
    # Child playlist pl123 (currently playing) + parent playlist plParent
    family_rows = [{"child_playlist_id": "pl123"}, {"child_playlist_id": "plParent"}]
    name_rows = [
        {"playlist_id": "pl123", "playlist_name": "Child Playlist"},
        {"playlist_id": "plParent", "playlist_name": "Parent Playlist"},
    ]
    mock_spotify = MagicMock()
    with patch('pifitness.music.router.resolve_now_playing', return_value=mock_state), \
         patch('pifitness.music.router.sql_to_dict', side_effect=[family_rows, name_rows]), \
         patch('pifitness.music.router.one_sql_result', return_value=1), \
         patch('pifitness.music.router.qec'), \
         patch('pifitness.music.router.sql_to_list', return_value=["tid1"]) as mock_sql_to_list, \
         patch('pifitness.music.router.get_spotify_client_for_music', return_value=mock_spotify):
        response = client.post("/api/music/now-playing/remove")
        assert response.status_code == 200
        data = response.json()
        assert data["ok"] is True
        assert "Test Track removed from playlist" in data["message"]
        # Regression guard: sql_to_list must be called with the ISRC params tuple
        mock_sql_to_list.assert_called_once()
        args, kwargs = mock_sql_to_list.call_args
        assert args[1] == ("TEST123",)
        # Spotify removal must be called for every family playlist where the track
        # was found locally — the child (currently playing) AND the parent.
        mock_spotify.playlist_remove_all_occurrences_of_items.assert_has_calls(
            [call("pl123", ["tid1"]), call("plParent", ["tid1"])],
            any_order=True,
        )
        assert mock_spotify.playlist_remove_all_occurrences_of_items.call_count == 2


# VERIFIED: Contract — POST /api/music/now-playing/rank-up returns ok false for recommendation context
@pytest.mark.contract
def test_now_playing_rank_up_wrong_context():
    """POST /api/music/now-playing/rank-up returns ok false saying it applies only to
    playlist tracks when the track is a recommendation.
    """
    mock_state = {
        "playing": True,
        "track": {
            "isrc": "TEST123",
            "trackName": "Test Track",
            "context": {"relationshipType": "recommendation", "playlistId": "pl123"}
        }
    }
    with patch('pifitness.music.router.resolve_now_playing', return_value=mock_state):
        response = client.post("/api/music/now-playing/rank-up")
        assert response.status_code == 200
        data = response.json()
        assert data["ok"] is False
        assert "only applies to playlist tracks" in data["message"]


# VERIFIED: Contract — GET /api/music/now-playing/add-targets returns eligible false when nothing is playing
@pytest.mark.contract
def test_now_playing_add_targets_no_track():
    """GET /api/music/now-playing/add-targets returns eligible false and an empty
    playlist list when nothing is playing.
    """
    with patch('pifitness.music.router.resolve_now_playing', return_value={"playing": False, "track": None}):
        response = client.get("/api/music/now-playing/add-targets")
        assert response.status_code == 200
        data = response.json()
        assert data["eligible"] is False
        assert data["playlists"] == []



# VERIFIED: Contract — GET /api/music/now-playing/add-targets returns eligible true with playlist list
@pytest.mark.contract
def test_now_playing_add_targets_with_track():
    """GET /api/music/now-playing/add-targets returns eligible true with the playlists
    that do not contain the current track.
    """
    mock_state = {
        "playing": True,
        "track": {"isrc": "TEST123"}
    }
    mock_playlists = [
        {"playlist_id": "pl1", "playlist_name": "Playlist One"},
        {"playlist_id": "pl2", "playlist_name": "Playlist Two"},
    ]
    with patch('pifitness.music.router.resolve_now_playing', return_value=mock_state), \
         patch('pifitness.music.router.get_playlists_not_containing_isrc', return_value=mock_playlists):
        response = client.get("/api/music/now-playing/add-targets")
        assert response.status_code == 200
        data = response.json()
        assert data["eligible"] is True
        assert len(data["playlists"]) == 2
        assert data["playlists"][0]["playlist_id"] == "pl1"


# ---------------------------------------------------------------------------
# T05: Recent plays rework + service status
# ---------------------------------------------------------------------------


# VERIFIED: Contract — GET /api/music/recent-plays returns plays array and rating scale
@pytest.mark.contract
def test_recent_plays_default_limit():
    """GET /api/music/recent-plays returns plays and a rating scale built from the
    returned rows.
    """
    mock_rows = [
        {
            "isrc": "ISRC1",
            "lastPlayedAtUtc": "2026-09-01T00:00:00",
            "trackName": "Track One",
            "artistName": "Artist One",
            "playlistName": "Playlist One",
            "rating": 1500,
            "playcountLast30": 5,
            "playcountTotal": 20,
            "minRating": 1400,
            "maxRating": 1600,
            "maxPlaycountLast30": 10,
            "maxPlaycountTotal": 50,
        },
    ]
    with patch('pifitness.music.router.get_recent_plays', return_value=mock_rows):
        response = client.get("/api/music/recent-plays")
        assert response.status_code == 200
        data = response.json()
        assert "plays" in data
        assert "scale" in data
        assert len(data["plays"]) == 1
        assert data["plays"][0]["isrc"] == "ISRC1"
        assert data["scale"]["minRating"] == 1400
        assert data["scale"]["maxRating"] == 1600


# VERIFIED: Contract — GET /api/music/recent-plays returns empty plays and baseline scale when no history
@pytest.mark.contract
def test_recent_plays_empty():
    """GET /api/music/recent-plays returns no plays and a baseline rating scale of 1500
    when there is no history.
    """
    with patch('pifitness.music.router.get_recent_plays', return_value=[]):
        response = client.get("/api/music/recent-plays")
        assert response.status_code == 200
        data = response.json()
        assert data["plays"] == []
        assert data["scale"]["minRating"] == 1500
        assert data["scale"]["maxRating"] == 1500
        assert data["scale"]["maxPlaycountLast30"] == 0
        assert data["scale"]["maxPlaycountTotal"] == 0


@pytest.mark.contract
# VERIFIED: Contract — GET /api/music/service-status returns rateLimited false with null clearance time
def test_service_status_not_limited():
    """GET /api/music/service-status reports Spotify as not rate limited with a null
    clearance time.
    """
    with patch('pifitness.music.router.sql_rate_limited', return_value=False):
        response = client.get("/api/music/service-status")
        assert response.status_code == 200
        data = response.json()
        assert data["spotify"]["rateLimited"] is False
        assert data["spotify"]["rateLimitClearedUtc"] is None


@pytest.mark.contract
# VERIFIED: Contract — GET /api/music/service-status returns rateLimited true with clearance timestamp
def test_service_status_limited():
    """GET /api/music/service-status reports Spotify as rate limited together with its
    clearance time.
    """
    with patch('pifitness.music.router.sql_rate_limited', return_value=True), \
         patch('pifitness.music.router.one_sql_result', return_value="2026-09-02T00:00:00"):
        response = client.get("/api/music/service-status")
        assert response.status_code == 200
        data = response.json()
        assert data["spotify"]["rateLimited"] is True
        assert data["spotify"]["rateLimitClearedUtc"] == "2026-09-02T00:00:00"


# ---------------------------------------------------------------------------
# T06: Album art serving
# ---------------------------------------------------------------------------


@pytest.mark.contract
# VERIFIED: Contract — GET /api/music/album-art/{id} serves image/jpeg when art is available
def test_album_art_cached():
    """GET /api/music/album-art/{id} serves the retrieved image file as image/jpeg."""
    with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as f:
        f.write(b"fake_jpeg_data")
        tmp_path = Path(f.name)
    with patch('pifitness.music.router.album_image_retrieval', return_value=str(tmp_path)):
        response = client.get(f"/api/music/album-art/test_album_id")
        assert response.status_code == 200
        assert response.headers["content-type"] == "image/jpeg"
    tmp_path.unlink()


@pytest.mark.contract
# VERIFIED: Contract — GET /api/music/album-art/{id} returns 404 when no image can be obtained
def test_album_art_not_found():
    """GET /api/music/album-art/{id} returns 404 when no image can be obtained."""
    with patch('pifitness.music.router.album_image_retrieval', return_value=None):
        response = client.get("/api/music/album-art/nonexistent_id")
        assert response.status_code == 404


@pytest.mark.regression
# VERIFIED: Regression — album_image_retrieval returns None when no Spotify client is available
def test_album_image_retrieval_no_client():
    """album_image_retrieval returns None when the image is not cached and no Spotify
    client is available.
    """
    with patch('os.path.exists', return_value=False), \
         patch('pifitness.music.functions.get_spotify_client', return_value=None):
        result = album_image_retrieval("nonexistent")
        assert result is None


@pytest.mark.regression
def test_album_art_path_uses_local_storage_path(monkeypatch):
    """album_art_path() resolves to <LOCAL_STORAGE_PATH>/album_art when configured."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)
        monkeypatch.setenv("LOCAL_STORAGE_PATH", str(tmp_path))
        art_dir = album_art_path()
        assert art_dir == tmp_path / "album_art"
        assert art_dir.is_dir()


@pytest.mark.regression
def test_album_art_path_falls_back_when_unset(monkeypatch):
    """album_art_path() falls back to backend/local_storage/album_art when unset."""
    monkeypatch.delenv("LOCAL_STORAGE_PATH", raising=False)
    art_dir = album_art_path()
    assert art_dir.name == "album_art"
    assert art_dir.parent.name == "local_storage"


@pytest.mark.regression
def test_album_image_retrieval_saves_to_local_storage_path(monkeypatch):
    """album_image_retrieval downloads and caches the JPEG under LOCAL_STORAGE_PATH/album_art."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)
        monkeypatch.setenv("LOCAL_STORAGE_PATH", str(tmp_path))
        mock_sp = MagicMock()
        mock_sp.album.return_value = {"images": [{"url": "https://example.com/cover.jpg"}]}
        mock_resp = MagicMock()
        mock_resp.content = b"jpeg-bytes"

        with patch('pifitness.music.functions.get_spotify_client', return_value={"client": mock_sp}), \
             patch('requests.get', return_value=mock_resp):
            result = album_image_retrieval("abc123")

        expected = tmp_path / "album_art" / "abc123.jpg"
        assert result == str(expected)
        assert expected.read_bytes() == b"jpeg-bytes"




# ---------------------------------------------------------------------------
# Playlist sync fail-loud guards (000-001 T08, AC-8)
# ---------------------------------------------------------------------------

BARE_ID = '1Rfae5pyaheNsvr7ajdeBR'  # 22 chars, matches the PRD-documented id
PAGE0_HREF = (f"https://api.spotify.com/v1/playlists/{BARE_ID}"
              "/items?offset=0&limit=50&additional_types=track")
PAGE1_HREF = (f"https://api.spotify.com/v1/playlists/{BARE_ID}"
              "/items?offset=50&limit=50&additional_types=track")
NORM0_HREF = PAGE0_HREF.replace('/items?', '/tracks?')
NORM1_HREF = PAGE1_HREF.replace('/items?', '/tracks?')

DETAIL_TD = {'task_id': 16, 'task_name': 'Playlist Detail Sync', 'api_function_name': 'playlist_items'}
HEADER_TD = {'task_id': 17, 'task_name': 'Playlist Header Sync', 'api_function_name': 'current_user_playlists'}


# VERIFIED: Regression — validate_playlist_payload returns False and skips DB work when payload is empty
@pytest.mark.regression
def test_validate_playlist_payload_empty_aborts():
    """validate_playlist_payload returns False and logs once, without touching the
    database, when the payload is empty.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log, \
            patch('pifitness.worker.json_extractors.qec') as mock_qec:
        result = validate_playlist_payload(None, HEADER_TD)
    assert result is False
    mock_log.assert_called_once()
    mock_qec.assert_not_called()  # guard performs no DB work, so no deletes


# VERIFIED: Regression — validate_playlist_payload returns False for a page with an advertised but missing successor
@pytest.mark.regression
def test_validate_playlist_payload_incomplete_paging_aborts():
    """validate_playlist_payload returns False for a page that advertises a next page
    with no successor.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    truncated_page = {
        'href': NORM0_HREF,
        'next': f"https://api.spotify.com/v1/playlists/{BARE_ID}/tracks?offset=50",
        'items': [{'track': {'id': 't1'}}],
    }
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log, \
            patch('pifitness.worker.json_extractors.qec') as mock_qec:
        result = validate_playlist_payload([truncated_page], DETAIL_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'incomplete paging' in mock_log.call_args[1].get('desc', '')
    mock_qec.assert_not_called()


# VERIFIED: Regression — validate_playlist_payload returns False when paging chain switches playlist mid-chain
@pytest.mark.regression
def test_validate_playlist_payload_truncated_chain_before_next_playlist_aborts():
    """validate_playlist_payload returns False when a paging chain is cut short by a
    page belonging to another playlist.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    other_id = '7LPPIzdYgJZgj2QTSXCCNy'
    pages = [
        {'href': NORM0_HREF, 'next': 'offset=50 page',
         'items': [{'track': {'id': 't1'}}]},
        {'href': f"https://api.spotify.com/v1/playlists/{other_id}/tracks?offset=0",
         'items': [{'track': {'id': 't2'}}]},
    ]
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log:
        result = validate_playlist_payload(pages, DETAIL_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'incomplete paging' in mock_log.call_args[1].get('desc', '')


# VERIFIED: Regression — validate_playlist_payload returns True for a fully fetched paging chain
@pytest.mark.regression
def test_validate_playlist_payload_complete_paged_chain_passes():
    """validate_playlist_payload returns True for a fully fetched paging chain whose
    intermediate pages still carry next pointers.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    pages = [
        {'href': NORM0_HREF, 'next': f".../playlists/{BARE_ID}/tracks?offset=50",
         'items': [{'track': {'id': 't1'}}]},
        {'href': NORM1_HREF, 'next': None, 'items': [{'track': {'id': 't2'}}]},
    ]
    assert validate_playlist_payload(pages, DETAIL_TD) is True


# VERIFIED: Regression — validate_playlist_payload returns False when href yields non-22-char playlist id
@pytest.mark.regression
def test_validate_playlist_payload_malformed_href_id_aborts():
    """validate_playlist_payload returns False and names the offender when a page href
    yields an id that is not a bare 22-character playlist id.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    bad_page = {
        'href': 'https://api.spotify.com/v1/playlists/abc/playlist/items',
        'items': [{'track': {'id': 't1'}}],
    }
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log:
        result = validate_playlist_payload([bad_page], DETAIL_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'non-22-char playlist_id' in mock_log.call_args[1].get('desc', '')


# VERIFIED: Regression — validate_playlist_payload returns False for a detail page missing its href
@pytest.mark.regression
def test_validate_playlist_payload_detail_missing_href_aborts():
    """validate_playlist_payload returns False for a detail page whose href cannot yield
    a playlist id.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log:
        result = validate_playlist_payload([{'items': [{'track': {'id': 't1'}}]}], DETAIL_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'non-22-char playlist_id' in mock_log.call_args[1].get('desc', '')


# VERIFIED: Regression — validate_playlist_payload accepts detail pages whose item ids are not playlist ids
@pytest.mark.regression
def test_validate_playlist_payload_detail_item_ids_are_not_playlist_ids():
    """validate_playlist_payload accepts a detail page whose item ids are not playlist
    ids, such as local files.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    page = {
        'href': NORM0_HREF,
        'items': [{'id': 'spotify:local:artist:album:track:180', 'track': {'id': 't1'}}],
    }
    assert validate_playlist_payload([page], DETAIL_TD) is True


# VERIFIED: Regression — validate_playlist_payload returns False for unnormalized /items/ href that would corrupt playlist id
@pytest.mark.regression
def test_validate_playlist_payload_unnormalized_items_href_aborts():
    """validate_playlist_payload returns False for an unnormalized items href that would
    persist a polluted playlist id.
    """
    from pifitness.worker.json_extractors import (
        derive_playlist_id_from_href,
        validate_playlist_payload,
    )
    assert derive_playlist_id_from_href(PAGE1_HREF) == f"{BARE_ID}/items"
    unnormalized_page = {'href': PAGE1_HREF, 'items': [{'track': {'id': 't2'}}]}
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log, \
            patch('pifitness.worker.json_extractors.qec') as mock_qec:
        result = validate_playlist_payload([unnormalized_page], DETAIL_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'non-22-char playlist_id' in mock_log.call_args[1].get('desc', '')
    mock_qec.assert_not_called()


# VERIFIED: Regression — validate_playlist_payload returns False for header payload with non-22-char item id
@pytest.mark.regression
def test_validate_playlist_payload_malformed_item_id_aborts():
    """validate_playlist_payload returns False for a header payload whose item id is not
    a bare 22-character id.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    bad_page = {
        'href': 'https://api.spotify.com/v1/users/someuser/playlists?offset=0&limit=50',
        'items': [{'id': 'not_22_chars', 'name': 'Bad Playlist'}],
    }
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log, \
            patch('pifitness.worker.json_extractors.qec') as mock_qec:
        result = validate_playlist_payload([bad_page], HEADER_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'in items' in mock_log.call_args[1].get('desc', '')
    mock_qec.assert_not_called()


# VERIFIED: Regression — validate_playlist_payload returns True for complete header chain with valid playlist ids
@pytest.mark.regression
def test_validate_playlist_payload_valid_header_payload_passes():
    """validate_playlist_payload returns True for a complete header chain whose item ids
    are 22-character playlist ids.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    pages = [
        {'href': 'https://api.spotify.com/v1/users/someuser/playlists?offset=0&limit=50',
         'next': 'https://api.spotify.com/v1/users/someuser/playlists?offset=50&limit=50',
         'items': [{'id': BARE_ID, 'name': 'Good Playlist'}]},
        {'href': 'https://api.spotify.com/v1/users/someuser/playlists?offset=50&limit=50',
         'next': None,
         'items': [{'id': '7LPPIzdYgJZgj2QTSXCCNy', 'name': 'Another'}]},
    ]
    assert validate_playlist_payload(pages, HEADER_TD) is True


@pytest.mark.regression
def test_validate_playlist_payload_header_missing_first_page_aborts():
    """validate_playlist_payload aborts when a header payload starts at offset > 0."""
    from pifitness.worker.json_extractors import validate_playlist_payload
    tail_page = {
        'href': 'https://api.spotify.com/v1/users/someuser/playlists?offset=50&limit=50',
        'offset': 50,
        'total': 55,
        'next': None,
        'items': [{'id': BARE_ID, 'name': 'Tail Playlist'}],
    }
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log:
        result = validate_playlist_payload([tail_page], HEADER_TD)
    assert result is False
    assert 'missing first page' in mock_log.call_args[1].get('desc', '')


@pytest.mark.regression
def test_validate_playlist_payload_header_short_of_total_aborts():
    """validate_playlist_payload aborts when header item count is less than reported total."""
    from pifitness.worker.json_extractors import validate_playlist_payload
    short_page = {
        'href': 'https://api.spotify.com/v1/users/someuser/playlists?offset=0&limit=50',
        'offset': 0,
        'total': 55,
        'next': None,
        'items': [{'id': BARE_ID, 'name': 'Only One'}],
    }
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log:
        result = validate_playlist_payload([short_page], HEADER_TD)
    assert result is False
    assert 'incomplete header payload' in mock_log.call_args[1].get('desc', '')


@pytest.mark.regression
def test_json_loading_clears_stale_task_rows_before_insert():
    """json_loading deletes prior staged rows for task_id before inserting new pages."""
    from unittest.mock import MagicMock
    from pifitness.worker import ultimate_task_executioner_v2 as ute

    mock_conn = MagicMock()
    mock_cur = MagicMock()
    with patch.object(ute, 'con_cur', return_value=(mock_conn, mock_cur)):
        ute.json_loading([{'items': []}], {'task_id': 17})

    executed = [c[0][0] for c in mock_cur.execute.call_args_list]
    assert len(executed) == 2
    assert 'DELETE FROM staging.api_imports WHERE task_id = %s' in executed[0]
    assert mock_cur.execute.call_args_list[0][0][1] == (17,)
    assert 'INSERT INTO staging.api_imports' in executed[1]
    mock_conn.commit.assert_called_once()


# VERIFIED: Regression — validate_playlist_payload returns False when every page has zero items
@pytest.mark.regression
def test_validate_playlist_payload_all_pages_empty_aborts():
    """validate_playlist_payload returns False when every page has zero items."""
    from pifitness.worker.json_extractors import validate_playlist_payload
    empty_page = {'href': NORM0_HREF, 'items': []}
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log:
        result = validate_playlist_payload([empty_page], DETAIL_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'all pages empty' in mock_log.call_args[1].get('desc', '')


# VERIFIED: Regression — validate_playlist_payload returns False instead of raising for non-list payload
@pytest.mark.regression
def test_validate_playlist_payload_unexpected_type_aborts():
    """validate_playlist_payload returns False instead of raising when given a payload
    that is not a list of pages.
    """
    from pifitness.worker.json_extractors import validate_playlist_payload
    with patch('pifitness.worker.json_extractors.log_app_event') as mock_log:
        result = validate_playlist_payload(object(), DETAIL_TD)
    assert result is False
    mock_log.assert_called_once()
    assert 'unexpected payload type' in mock_log.call_args[1].get('desc', '')


class _FakeSpotifyClient:
    """Minimal two-page playlist-items client (no network)."""

    def __init__(self, pages):
        self._pages = list(pages)

    def playlist_items(self, playlist_id=None, additional_types=None):
        assert playlist_id == BARE_ID
        return dict(self._pages[0])

    def next(self, results):
        if results.get('next') == 'page1':
            return dict(self._pages[1])
        return None


# VERIFIED: Regression — extract_json_playlist_details rewrites /items/ hrefs to /tracks/ so playlist id is bare 22 chars
@pytest.mark.regression
def test_playlist_details_extractor_normalizes_hrefs_and_passes_guard():
    """extract_json_playlist_details rewrites every page href to the tracks form so the
    derived playlist id is the bare 22-character id and the payload passes validation.
    """
    from pifitness.worker.json_extractors import (
        derive_playlist_id_from_href,
        extract_json_playlist_details,
        validate_playlist_payload,
    )
    pages = [
        {'href': PAGE0_HREF, 'next': 'page1', 'items': [{'track': {'id': 't1'}}]},
        {'href': PAGE1_HREF, 'next': None, 'items': [{'track': {'id': 't2'}}]},
    ]
    with patch('pifitness.worker.json_extractors.time.sleep'), \
            patch('pifitness.worker.json_extractors.log_app_event'):
        payload = extract_json_playlist_details(
            client=_FakeSpotifyClient(pages), list_id=BARE_ID, td=DETAIL_TD
        )

    assert len(payload) == 2
    for page in payload:
        assert '/items?' not in page['href'], f"unnormalized href: {page['href']}"
        assert '/tracks?' in page['href'], f"expected normalized href: {page['href']}"
        assert derive_playlist_id_from_href(page['href']) == BARE_ID
    assert validate_playlist_payload(payload, DETAIL_TD) is True


# VERIFIED: Regression — extract_json_playlist_details returns empty list and logs loud error when no Spotify client
@pytest.mark.regression
def test_playlist_details_extractor_no_client_aborts_loudly():
    """extract_json_playlist_details returns an empty list and logs a loud error,
    without listing playlists, when no usable Spotify client exists.
    """
    from pifitness.worker.json_extractors import extract_json_playlist_details
    with patch('pifitness.worker.json_extractors.get_spotify_client', return_value={}), \
            patch('pifitness.worker.json_extractors.log_app_event') as mock_log, \
            patch('pifitness.worker.json_extractors.get_playlist_list') as mock_list:
        result = extract_json_playlist_details(client=None, list_id=None, td=DETAIL_TD)
    assert result == []
    mock_log.assert_called_once()
    assert 'no usable Spotify client' in mock_log.call_args[1].get('desc', '')
    mock_list.assert_not_called()


NOTHING_PLAYING = {"playing": False, "track": None}


# VERIFIED: Contract — every now-playing action endpoint returns ok false when nothing is playing
@pytest.mark.contract
@pytest.mark.parametrize("path", [
    "/api/music/now-playing/promote",
    "/api/music/now-playing/soft-reject",
    "/api/music/now-playing/hard-reject",
    "/api/music/now-playing/remove",
    "/api/music/now-playing/rank-down",
    "/api/music/now-playing/add-to-playlist?playlist_id=pl123",
])
def test_now_playing_actions_report_not_ok_when_nothing_is_playing(path):
    """Every now-playing action endpoint returns ok false with status 200 when nothing
    is playing.
    """
    with patch('pifitness.music.router.resolve_now_playing', return_value=NOTHING_PLAYING):
        response = client.post(path)
    assert response.status_code == 200
    assert response.json()["ok"] is False


# VERIFIED: Contract — GET /api/music/recent-plays rejects limit below 10, above 100, or not a multiple of 10 with 422
@pytest.mark.contract
@pytest.mark.parametrize("limit", [5, 105, 15])
def test_recent_plays_rejects_invalid_limit(limit):
    """GET /api/music/recent-plays rejects a limit below 10, above 100 or not a multiple
    of 10 with 422.
    """
    response = client.get(f"/api/music/recent-plays?limit={limit}")
    assert response.status_code == 422


@pytest.mark.regression
def test_isrc_search_marks_zero_match_isrcs_synced_and_raises_no_work():
    """When Spotify returns 0 tracks for queued ISRCs without error, id_synced_at_utc
    is still updated so un-findable ISRCs do not wedge the queue, and NoWorkToSync
    is raised instead of returning an empty list.
    """
    from pifitness.worker.json_extractors import NoWorkToSync, extract_json_isrc_search

    fake_client = MagicMock()
    fake_client.search.return_value = {"tracks": {"items": []}}

    with patch("pifitness.worker.json_extractors.sql_to_list", return_value=["DEAD00000001", "DEAD00000002"]), \
            patch("pifitness.worker.json_extractors.qec") as mock_qec, \
            patch("pifitness.worker.json_extractors.time.sleep"):
        with pytest.raises(NoWorkToSync):
            extract_json_isrc_search(client=fake_client, td={"task_id": 20})

    assert mock_qec.call_count == 2
    synced_isrcs = [call.args[1][0] for call in mock_qec.call_args_list]
    assert synced_isrcs == ["DEAD00000001", "DEAD00000002"]


@pytest.mark.regression
def test_isrc_search_does_not_mark_synced_on_api_error():
    """When Spotify raises an API error for an ISRC, id_synced_at_utc is NOT updated
    and empty results are returned (preserving failure propagation).
    """
    from pifitness.worker.json_extractors import extract_json_isrc_search

    fake_client = MagicMock()
    fake_client.search.side_effect = RuntimeError("502 Bad Gateway")

    with patch("pifitness.worker.json_extractors.sql_to_list", return_value=["USAT21300895"]), \
            patch("pifitness.worker.json_extractors.qec") as mock_qec, \
            patch("pifitness.worker.json_extractors.time.sleep"):
        result = extract_json_isrc_search(client=fake_client, td={"task_id": 20})

    assert result == []
    mock_qec.assert_not_called()


@pytest.mark.regression
def test_playlist_details_skips_404_playlist_and_continues():
    """extract_json_playlist_details deactivates and skips a 404 playlist while
    still syncing subsequent playlists in the batch.
    """
    from pifitness.worker.json_extractors import extract_json_playlist_details

    class _404Error(Exception):
        http_status = 404

    good_page = {"href": PAGE0_HREF, "next": None, "items": [{"track": {"id": "t1"}}]}
    fake_client = MagicMock()
    fake_client.playlist_items.side_effect = [_404Error("Resource not found"), good_page]
    fake_client.next.return_value = None

    with patch("pifitness.worker.json_extractors.get_playlist_list", return_value=["DELETED_ID_123456789012", BARE_ID]), \
            patch("pifitness.worker.json_extractors.qec") as mock_qec, \
            patch("pifitness.worker.json_extractors.log_app_event") as mock_log, \
            patch("pifitness.worker.json_extractors.time.sleep"):
        result = extract_json_playlist_details(client=fake_client, td=DETAIL_TD)

    assert len(result) == 1
    assert "/tracks?" in result[0]["href"]
    mock_qec.assert_called_once()
    assert mock_qec.call_args.args[1] == ("DELETED_ID_123456789012",)
    assert any("404" in str(c.kwargs.get("desc", "")) for c in mock_log.call_args_list)


@pytest.mark.regression
def test_playlist_details_reraises_non_404_error():
    """Non-404 errors (e.g. 500/429) in extract_json_playlist_details still propagate."""
    from pifitness.worker.json_extractors import extract_json_playlist_details

    class _500Error(Exception):
        http_status = 500

    fake_client = MagicMock()
    fake_client.playlist_items.side_effect = _500Error("Server error")

    with patch("pifitness.worker.json_extractors.get_playlist_list", return_value=[BARE_ID]), \
            patch("pifitness.worker.json_extractors.qec") as mock_qec, \
            patch("pifitness.worker.json_extractors.log_app_event"), \
            patch("pifitness.worker.json_extractors.time.sleep"):
        with pytest.raises(_500Error):
            extract_json_playlist_details(client=fake_client, td=DETAIL_TD)

    mock_qec.assert_not_called()
