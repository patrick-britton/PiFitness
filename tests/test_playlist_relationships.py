"""ensure_playlist_relationships re-creates missing relationships without ever issuing a
DELETE.
"""
import pytest
import sys
import os
from unittest.mock import patch, MagicMock

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


# VERIFIED: Regression — ensure_playlist_relationships no missing rows returns None, no writes, no DELETE
@pytest.mark.regression
def test_ensure_playlist_relationships_no_delete_on_empty():
    """ensure_playlist_relationships returns None and performs no database writes when
    no relationships are missing.
    """
    from pifitness.music.functions import ensure_playlist_relationships

    with patch('pifitness.music.functions.sql_to_dict', return_value=[]) as mock_sql, \
         patch('pifitness.music.functions.qec') as mock_qec:
        result = ensure_playlist_relationships(None)

    assert result is None
    mock_sql.assert_called_once()
    mock_qec.assert_not_called()


# VERIFIED: Regression — ensure_playlist_relationships creates missing children, INSERT only, no DELETE
@pytest.mark.regression
def test_ensure_playlist_relationships_no_delete_on_rows():
    """ensure_playlist_relationships creates each missing child playlist and records it
    with a parameterized insert, never issuing a DELETE.
    """
    from pifitness.music.functions import ensure_playlist_relationships

    mock_missing = [
        {"playlist_id": "parent1", "playlist_name": "Running",
         "needs_auto": True, "needs_manual": False, "needs_recs": False},
    ]

    with patch('pifitness.music.functions.sql_to_dict', return_value=mock_missing), \
         patch('pifitness.music.functions.get_spotify_client', return_value={"client": MagicMock()}), \
         patch('pifitness.music.functions.gen_playlist', return_value=("client", "newchild123")) as mock_gen, \
         patch('pifitness.music.functions.qec') as mock_qec:
        result = ensure_playlist_relationships(None)

    # No DELETE statements on qec — only INSERTs
    for db_call in mock_qec.call_args_list:
        args, kwargs = db_call
        sql_text = args[0] if args else kwargs.get('t_sql', '')
        assert 'DELETE' not in sql_text.upper(), f"Unexpected DELETE in: {sql_text}"

    # gen_playlist was called to create the missing child
    mock_gen.assert_called_once()

    # qec was called for the INSERT with parameterized values (not interpolated)
    assert len(mock_qec.call_args_list) >= 1
    insert_call = mock_qec.call_args_list[0]
    insert_args, insert_kwargs = insert_call
    assert 'INSERT' in insert_args[0]
    assert insert_kwargs['p'] == ("parent1", "newchild123", "auto")


@pytest.mark.unit
def test_reconcile_shuffle_flags_rejects_both_auto_and_manual():
    """auto_shuffle and manual_shuffle cannot be enabled simultaneously."""
    from pifitness.music.functions import reconcile_shuffle_flags

    with patch('pifitness.music.functions.qec') as mock_qec, \
         patch('pifitness.music.functions.gen_playlist') as mock_gen:
        with pytest.raises(ValueError, match="cannot both be enabled"):
            reconcile_shuffle_flags("p1", True, True, False, False)

    mock_qec.assert_not_called()
    mock_gen.assert_not_called()


@pytest.mark.unit
def test_reconcile_shuffle_flags_creates_auto_child_when_none_exists():
    """Enabling auto_shuffle with no existing shuffle child creates '<name> (a)' on Spotify."""
    from pifitness.music.functions import reconcile_shuffle_flags

    def fake_sql_to_dict(sql, params=None):
        if "music.playlist_relationships" in sql:
            return []
        if "music.playlist_config" in sql:
            return [{"playlist_name": "Christmas"}]
        return []

    with patch('pifitness.music.functions.sql_to_dict', side_effect=fake_sql_to_dict), \
         patch('pifitness.music.functions.qec') as mock_qec, \
         patch('pifitness.music.functions.gen_playlist', return_value=("client", "child_xmas")) as mock_gen:
        child_id = reconcile_shuffle_flags("p_xmas", True, False, False, False)

    assert child_id == "child_xmas"
    mock_gen.assert_called_once_with(None, "Christmas (a)", "Auto-shuffled copy of Christmas.")

    # Expect config UPDATE, child playlist_config INSERT, and playlist_relationships INSERT
    assert len(mock_qec.call_args_list) == 3
    rel_sql, rel_params = mock_qec.call_args_list[2][0]
    assert "INSERT INTO music.playlist_relationships" in rel_sql
    assert rel_params == ("p_xmas", "child_xmas", "auto")


@pytest.mark.unit
def test_reconcile_shuffle_flags_switches_manual_to_auto_without_creating():
    """Enabling auto_shuffle when a manual child exists updates relationship type only."""
    from pifitness.music.functions import reconcile_shuffle_flags

    existing_rel = [{"child_playlist_id": "child_1", "child_playlist_type": "manual"}]

    with patch('pifitness.music.functions.sql_to_dict', return_value=existing_rel), \
         patch('pifitness.music.functions.qec') as mock_qec, \
         patch('pifitness.music.functions.gen_playlist') as mock_gen:
        child_id = reconcile_shuffle_flags("p1", True, False, False, False)

    assert child_id == "child_1"
    mock_gen.assert_not_called()
    assert len(mock_qec.call_args_list) == 2
    upd_sql, upd_params = mock_qec.call_args_list[1][0]
    assert "UPDATE music.playlist_relationships" in upd_sql
    assert upd_params == ("auto", "p1", "child_1")


@pytest.mark.unit
def test_reconcile_shuffle_flags_switches_auto_to_manual_without_creating():
    """Enabling manual_shuffle when an auto child exists updates relationship type only."""
    from pifitness.music.functions import reconcile_shuffle_flags

    existing_rel = [{"child_playlist_id": "child_1", "child_playlist_type": "auto"}]

    with patch('pifitness.music.functions.sql_to_dict', return_value=existing_rel), \
         patch('pifitness.music.functions.qec') as mock_qec, \
         patch('pifitness.music.functions.gen_playlist') as mock_gen:
        child_id = reconcile_shuffle_flags("p1", False, True, False, False)

    assert child_id == "child_1"
    mock_gen.assert_not_called()
    assert len(mock_qec.call_args_list) == 2
    upd_sql, upd_params = mock_qec.call_args_list[1][0]
    assert "UPDATE music.playlist_relationships" in upd_sql
    assert upd_params == ("manual", "p1", "child_1")


@pytest.mark.unit
def test_reconcile_shuffle_flags_uncheck_preserves_relationship():
    """Unchecking both auto and manual updates config without deleting relationships."""
    from pifitness.music.functions import reconcile_shuffle_flags

    existing_rel = [{"child_playlist_id": "child_1", "child_playlist_type": "auto"}]

    with patch('pifitness.music.functions.sql_to_dict', return_value=existing_rel), \
         patch('pifitness.music.functions.qec') as mock_qec, \
         patch('pifitness.music.functions.gen_playlist') as mock_gen:
        child_id = reconcile_shuffle_flags("p1", False, False, False, False)

    assert child_id == "child_1"
    mock_gen.assert_not_called()
    assert len(mock_qec.call_args_list) == 1
    cfg_sql, _ = mock_qec.call_args_list[0][0]
    assert "UPDATE music.playlist_config" in cfg_sql


@pytest.mark.unit
def test_shuffle_flags_endpoint_rejects_both_flags():
    """POST /api/music/shuffle/flags returns 400 when both autoShuffle and manualShuffle are true."""
    import asyncio
    from fastapi import HTTPException
    from pifitness.music.router import shuffle_flags, ShuffleFlagsBody

    body = ShuffleFlagsBody(autoShuffle=True, manualShuffle=True, makeRecs=False, seedsOnly=False)
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(shuffle_flags(body=body, playlist_id="p1"))
    assert exc_info.value.status_code == 400
