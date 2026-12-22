"""Unit tests for canonical ISRC deduplication and best_track_id selection in recommendations."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from pifitness.music import rec_candidates, recommender


@pytest.mark.regression
def test_get_excluded_isrcs_canonicalizes_all_sources():
    """Playlist, exclusion, and decision ISRCs are all canonicalized via isrc_swaps."""
    def fake_sql_to_dict(query: str, params=None):
        if "playlist_recommendation_exclusions" in query:
            return [{"isrc": "EXCL_RAW"}]
        if "track_recommendation_decisions" in query:
            return [{"isrc": "DEC_RAW"}]
        if "music.isrc_swaps" in query:
            return [
                {"original_isrc": "PL_RAW", "mapped_isrc": "PL_CANON"},
                {"original_isrc": "EXCL_RAW", "mapped_isrc": "EXCL_CANON"},
                {"original_isrc": "DEC_RAW", "mapped_isrc": "DEC_CANON"},
            ]
        return []

    with (
        patch.object(rec_candidates, "get_playlist_isrcs", return_value={"PL_RAW", "UNMAPPED"}),
        patch.object(rec_candidates, "sql_to_dict", side_effect=fake_sql_to_dict),
    ):
        excluded = rec_candidates._get_excluded_isrcs("playlist-1")

    assert excluded == {"PL_CANON", "EXCL_CANON", "DEC_CANON", "UNMAPPED"}


@pytest.mark.regression
def test_collect_candidates_excludes_and_dedupes_by_canonical_isrc():
    """Candidates matching an excluded canonical ISRC are dropped; duplicate aliases merge."""
    raw_candidates = [
        {
            "local_track_id": "t_dupe",
            "local_isrc": "USCA29900574",
            "local_track_name": "O Come All Ye Faithful",
            "local_artist_id": "a_nat",
            "local_artist_name": "Nat King Cole",
            "local_popularity": 77,
            "similarity_score": 0.9,
            "source": "similar_track",
        },
        {
            "local_track_id": "t_alias_1",
            "local_isrc": "ALIAS_1",
            "local_track_name": "Song A",
            "local_artist_id": "a_1",
            "local_artist_name": "Artist A",
            "local_popularity": 40,
            "similarity_score": 0.5,
            "source": "similar_track",
        },
        {
            "local_track_id": "t_alias_2",
            "local_isrc": "ALIAS_2",
            "local_track_name": "Song A - Remaster",
            "local_artist_id": "a_1",
            "local_artist_name": "Artist A",
            "local_popularity": 60,
            "similarity_score": 0.8,
            "source": "similar_artist_local",
        },
    ]

    def fake_canonical_map(isrcs):
        return {
            "USCA29900574": "USCA29000918",
            "ALIAS_1": "CANON_A",
            "ALIAS_2": "CANON_A",
        }

    with (
        patch.object(rec_candidates, "_get_playlist_seeds", return_value=(["seed1"], ["a_seed"])),
        patch.object(rec_candidates, "_unwrap_spotify_client", return_value=None),
        patch.object(rec_candidates, "_get_playlist_tags", return_value=set()),
        patch.object(rec_candidates, "_get_artist_elo_map", return_value={}),
        patch.object(rec_candidates, "_fetch_similar_track_candidates", return_value=raw_candidates),
        patch.object(rec_candidates, "_fetch_similar_artist_candidates", return_value=[]),
        patch.object(rec_candidates, "get_isrc_canonical_map", side_effect=fake_canonical_map),
        patch.object(rec_candidates, "_enrich_candidate_features", side_effect=lambda c, *_: c),
    ):
        results = rec_candidates.collect_candidates_for_playlist(
            "christmas", sp=None, excluded_isrcs={"USCA29000918"}
        )

    assert len(results) == 1
    assert results[0]["isrc"] == "CANON_A"
    assert results[0]["neighbor_similarity"] == 0.8


@pytest.mark.regression
def test_refresh_all_recommendations_canonicalizes_and_selects_best_track():
    """Post-rank Spotify resolution canonicalizes ISRCs and swaps in vw_best_track_id."""
    candidates = [
        {
            "isrc": None,
            "track_id": None,
            "track_uri": None,
            "track_name": "O Come All Ye Faithful",
            "artist_name": "Nat King Cole",
            "artist_id": "a_nat",
            "spotify_popularity": 77.0,
            "neighbor_similarity": 0.95,
            "tag_overlap": 0.5,
            "popularity": 77.0,
        },
        {
            "isrc": "CANON_KEEP",
            "track_id": "t_suboptimal",
            "track_uri": "spotify:track:t_suboptimal",
            "track_name": "Good Christmas Song",
            "artist_name": "Artist B",
            "artist_id": "a_b",
            "spotify_popularity": 50.0,
            "neighbor_similarity": 0.8,
            "tag_overlap": 0.4,
            "popularity": 50.0,
        },
    ]

    def fake_resolve(cand, sp):
        if cand["track_name"] == "O Come All Ye Faithful":
            return {
                **cand,
                "isrc": "USCA29900574",
                "track_id": "0H1zX27yxoDrsrQA1hk5Uq",
                "track_uri": "spotify:track:0H1zX27yxoDrsrQA1hk5Uq",
            }
        return cand

    persisted: list[tuple[str, list[dict]]] = []
    uploaded: list[list[str]] = []

    def fake_persist(playlist_id, top_candidates):
        persisted.append((playlist_id, list(top_candidates)))

    def fake_upload(client, list_id, track_list):
        uploaded.append(list(track_list))
        return client

    with (
        patch.object(recommender, "get_spotify_client", return_value={"client": MagicMock()}),
        patch.object(recommender, "ensure_playlist_relationships", side_effect=lambda c: c),
        patch.object(
            recommender,
            "_get_target_playlists",
            return_value=[{"playlist_id": "p_xmas", "playlist_name": "Christmas", "child_playlist_id": "p_xmas_r"}],
        ),
        patch.object(recommender, "_get_excluded_isrcs", return_value={"USCA29000918"}),
        patch.object(recommender, "collect_candidates_for_playlist", return_value=candidates),
        patch.object(recommender, "_get_playlist_avg_elo", return_value=1500.0),
        patch.object(recommender, "resolve_candidate_spotify", side_effect=fake_resolve),
        patch.object(recommender, "get_isrc_canonical_map", return_value={"USCA29900574": "USCA29000918"}),
        patch.object(recommender, "get_best_track_id_map", return_value={"CANON_KEEP": "t_best"}),
        patch.object(recommender, "_persist_recommendations", side_effect=fake_persist),
        patch.object(recommender, "playlist_upload", side_effect=fake_upload),
        patch.object(recommender, "log_app_event"),
    ):
        summary = recommender.refresh_all_recommendations(force_refresh=True)

    assert summary["playlists_updated"] == 1
    assert summary["tracks_recommended"] == 1
    assert len(persisted) == 1
    assert [c["isrc"] for c in persisted[0][1]] == ["CANON_KEEP"]
    assert [c["track_id"] for c in persisted[0][1]] == ["t_best"]
    assert uploaded == [["spotify:track:t_best"]]
