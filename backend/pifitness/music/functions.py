"""Music domain functions.

Moved from ``backend_functions/music_functions.py``.
"""

import os

from pifitness.core.db import sql_to_list, elapsed_ms, qec, sql_to_dict, one_sql_result
from pifitness.core.logging import log_app_event, start_timer
from pifitness.integrations.spotify.provider import get_spotify_client
from pifitness.integrations.spotify.provider import check_rate_limit_cached
from pifitness.worker.task_execution import json_loading, task_log
from datetime import datetime, timedelta, timezone
import time


def get_playlist_list(list_type=None):
    sql = "SELECT DISTINCT PLAYLIST_ID FROM music.vw_playlist_detail_sync_logic"
    return sql_to_list(sql)


def playlist_to_db(client=None, list_id=None):
    # Connects to Spotify API and downloads all tracks
    # Uploads JSON to DB, which is then processed via stored procedure.

    # Monitor performance, start the timer
    t0 = start_timer()

    task_name = 'Playlist Detail Sync'

    # Put the single (or multiple) playlist into a list
    if not list_id:
        playlists = get_playlist_list()
    else:
        playlists = [list_id]

    # Ensure we actually have playlists
    if not playlists:
        return client

    log_app_event(cat='Playlist Detail Sync', desc=f"Syncing songs from {len(playlists)}", exec_time=elapsed_ms(t0))
    # Refresh the client, if needed
    client = get_spotify_client(client)
    sp = client.get("client")

    # Initialize Results
    all_items = []
    e = None
    # Iterate through list of playlists
    for l in playlists:
        if l != playlists[0]:
            time.sleep(10)  # Sleep for 10 seconds between playlists
        try:
            results = sp.playlist_items(playlist_id=l, additional_types=['track'])
            log_app_event(cat='Playlist item Fetch', desc=f"ID: {l}", err=e)
        except Exception as e:
            log_app_event(cat='Playlist Fetch Failure', desc=f"ID: {l}", err=e)
            continue

        # Get the next page of results
        while results:
            all_items.append(results)
            results = sp.next(results)

    extract_ms = elapsed_ms(t0)

    # Normalize paging hrefs: Spotify now returns the playlist_items paging
    # href as ".../playlists/{id}/items?offset=..&limit=..", but
    # staging.flatten_playlist_details() derives playlist_id from href by
    # splitting on "/tracks". Without this normalization the SPROC writes
    # music.playlist_isrcs rows under a malformed id
    # ("{id}/items?offset=..&limit=..&additional_types=track") and the real
    # playlist's stored order is never refreshed.
    for page in all_items:
        href = page.get('href') or ''
        if '/items?' in href:
            page['href'] = href.replace('/items?', '/tracks?', 1)

    # Stop if no results
    if not all_items:
        task_log(task_name=task_name,
                 e_time=extract_ms,
                 l_time=None,
                 t_time=None,
                 fail_type='No playlist items',
                 fail_text=f"{len(playlists)} playlist(s) attempted: {e}")
        return client

    # 000-001 AC-8: fail-loud payload validation before staging load.
    # Lazy import to avoid circular dependency (json_extractors imports
    # get_playlist_list from this module at module load time).
    from pifitness.worker.json_extractors import validate_playlist_payload
    # Aborts (with log) when the payload is empty, incomplete, or yields a
    # non-22-char playlist id — preventing malformed rows from entering staging.
    td_stub = {'task_id': None, 'task_name': task_name, 'api_function_name': 'playlist_items'}
    if not validate_playlist_payload(all_items, td_stub):
        task_log(task_name=task_name,
                 e_time=extract_ms,
                 l_time=None,
                 t_time=None,
                 fail_type='Playlist payload validation failed',
                 fail_text='Aborting before staging load — see log_app_event ValidatePayload entry')
        return client

    # Load blob to postgres
    t0 = start_timer()
    try:
        json_loading(all_items, 'playlist_details')
        load_ms = elapsed_ms(t0)
    except Exception as e:
        task_log(task_name=task_name,
                 e_time=extract_ms,
                 l_time=elapsed_ms(t0),
                 t_time=None,
                 fail_type='No playlist items',
                 fail_text=f"{len(playlists)} playlist(s) attempted: {e}")
        return client

    # Integrate Results
    t0 = start_timer()
    try:
        sql = f"CALL staging.flatten_playlist_details();"
        qec(sql)
        transform_ms = elapsed_ms(t0)

    except Exception as e:
        task_log(task_name=task_name,
                 e_time=extract_ms,
                 l_time=load_ms,
                 t_time=elapsed_ms(t0),
                 fail_type='No playlist items',
                 fail_text=f"{len(playlists)} playlist(s) attempted: {e}")
        return client

    for l in playlists:
        up_sql = "UPDATE music.playlist_config SET last_synced = CURRENT_TIMESTAMP where playlist_id = %s"
        params = [l, ]
        qec(up_sql, params)

    task_log(task_name=task_name,
             e_time=extract_ms,
             l_time=load_ms,
             t_time=transform_ms,
             fail_type=None,
             fail_text=None)
    return client


def playlist_sync_auto(client=None):
    return playlist_to_db(client=client, list_id=None)

def playlist_sync_seeds(client=None):
    return playlist_to_db(client=client, list_id=None)


def playlist_reset(client=None, list_id=None):
    if not list_id:
        return client

    client = get_spotify_client(client)
    sp = client.get("client")
    sp.playlist_replace_items(list_id, [])
    log_app_event(cat="Playlist Reset", desc=f"id: {list_id}")
    return client

def playlist_upload(client=None, list_id=None, track_list=None):
    if not list_id or not track_list:
        return client

    sp = client.get("client")

    # 1. Take the first 100 tracks
    first_batch = track_list[:100]
    remaining_tracks = track_list[100:]

    # 2. ATOMIC REPLACE: This clears the playlist AND adds the first 100 in ONE call.
    # This is the lowest-cost "reset" possible.
    sp.playlist_replace_items(list_id, first_batch)

    # 3. Add remaining tracks in batches of 100 (POST requests)
    if remaining_tracks:
        for i in range(0, len(remaining_tracks), 100):
            batch = remaining_tracks[i:i + 100]
            # A 2-second sleep is usually enough between batches if you aren't doing
            # dozens of playlists at once.
            time.sleep(2)
            sp.playlist_add_items(list_id, batch)
    log_app_event(cat="Playlist Upload", desc=f"id: {list_id}, songs= {len(track_list)}")
    return client

def ensure_playlist_relationships(client):
    # 000-001 AC-5/AC-8: non-destructive — NO blanket DELETE of relationships.
    # Row removal for retired children is the SPROC's responsibility
    # correctness gate and the repair script are never a side effect of
    # a partial/empty input here.
    sql = """SELECT playlist_id, playlist_name, needs_auto, needs_manual, needs_recs
             FROM music.missing_relationships"""
    d = sql_to_dict(sql)
    if not d:
        return

    client = get_spotify_client(client)

    for item in d:
        id = item.get("playlist_id")
        orig_name = item.get("playlist_name")
        auto = item.get("needs_auto")
        man = item.get("needs_manual")
        rec = item.get("needs_recs")
        if auto or man:
            child_name = f"{orig_name} (a)"
            desc = f"Auto-shuffled copy of {orig_name}."
            playlist_type = 'auto' if auto else 'manual'
            client, new_id = gen_playlist(client, child_name, desc)
            ins_sql = """INSERT INTO music.playlist_relationships (
            parent_playlist_id,
            child_playlist_id,
            child_playlist_type)
            VALUES (%s, %s, %s);"""
            qec(ins_sql, p=(id, new_id, playlist_type))
        if rec:
            rec_name = f"{orig_name} (r)"
            desc = f"Auto-Recommendations for {orig_name}."
            playlist_type = 'recommendation'
            client, new_id = gen_playlist(client, rec_name, desc)
            ins_sql = """INSERT INTO music.playlist_relationships (
                        parent_playlist_id,
                        child_playlist_id,
                        child_playlist_type)
                        VALUES (%s, %s, %s);"""
            qec(ins_sql, p=(id, new_id, playlist_type))

    return client


def _create_child_playlist(
    client,
    parent_id: str,
    child_name: str,
    desc: str,
    child_type: str,
):
    """Create a child Spotify playlist and record it in config and relationships."""
    client, new_id = gen_playlist(client, child_name, desc)
    qec(
        "INSERT INTO music.playlist_config "
        "(playlist_id, playlist_name, playlist_description, track_count) "
        "VALUES (%s, %s, %s, 0) "
        "ON CONFLICT (playlist_id) DO NOTHING",
        (new_id, child_name, desc),
    )
    qec(
        "INSERT INTO music.playlist_relationships "
        "(parent_playlist_id, child_playlist_id, child_playlist_type) "
        "VALUES (%s, %s, %s)",
        (parent_id, new_id, child_type),
    )
    return client, new_id


def reconcile_shuffle_flags(
    playlist_id: str,
    auto_shuffle: bool,
    manual_shuffle: bool,
    make_recs: bool,
    seeds_only: bool,
    client=None,
):
    """Persist boolean playlist flags and reconcile shuffle/recommendation children.

    Enforces mutual exclusivity between ``auto_shuffle`` and ``manual_shuffle``:
    - If both are True, raises ``ValueError``.
    - When enabling ``auto_shuffle`` or ``manual_shuffle``:
      - If a shuffle child ('auto' or 'manual') already exists in
        ``music.playlist_relationships``, updates its ``child_playlist_type``
        if needed without creating a new Spotify playlist.
      - If no shuffle child exists, creates ``"<playlist_name> (a)"`` on Spotify
        via ``gen_playlist``, records it in ``music.playlist_config``, and
        inserts the relationship row.
    - When enabling ``make_recs``:
      - If no ``'recommendation'`` child exists in ``music.playlist_relationships``,
        creates ``"<playlist_name> (r)"`` on Spotify, records it in
        ``music.playlist_config``, and inserts the relationship row.
    Returns the resolved shuffle child ``playlist_id`` if one exists, else None.
    """
    if auto_shuffle and manual_shuffle:
        raise ValueError("autoShuffle and manualShuffle cannot both be enabled")

    qec(
        "UPDATE music.playlist_config SET "
        "auto_shuffle = %s, manual_shuffle = %s, make_recs = %s, seeds_only = %s "
        "WHERE playlist_id = %s",
        (auto_shuffle, manual_shuffle, make_recs, seeds_only, playlist_id),
    )

    existing = sql_to_dict(
        "SELECT child_playlist_id, child_playlist_type "
        "FROM music.playlist_relationships "
        "WHERE parent_playlist_id = %s "
        "AND child_playlist_type IN ('auto', 'manual')",
        (playlist_id,),
    )

    parent_name = None

    def _get_parent_name() -> str:
        nonlocal parent_name
        if parent_name is not None:
            return parent_name
        rows = sql_to_dict(
            "SELECT playlist_name FROM music.playlist_config WHERE playlist_id = %s",
            (playlist_id,),
        )
        if not rows:
            raise ValueError(f"Playlist {playlist_id} not found in music.playlist_config")
        parent_name = rows[0]["playlist_name"]
        return parent_name

    if not (auto_shuffle or manual_shuffle):
        shuffle_child_id = existing[0]["child_playlist_id"] if existing else None
    elif existing:
        shuffle_child_id = existing[0]["child_playlist_id"]
        target_type = "auto" if auto_shuffle else "manual"
        if existing[0]["child_playlist_type"] != target_type:
            qec(
                "UPDATE music.playlist_relationships "
                "SET child_playlist_type = %s "
                "WHERE parent_playlist_id = %s AND child_playlist_id = %s",
                (target_type, playlist_id, shuffle_child_id),
            )
    else:
        target_type = "auto" if auto_shuffle else "manual"
        name = _get_parent_name()
        client, shuffle_child_id = _create_child_playlist(
            client,
            playlist_id,
            f"{name} (a)",
            f"Auto-shuffled copy of {name}.",
            target_type,
        )

    if make_recs:
        rec_existing = sql_to_dict(
            "SELECT child_playlist_id "
            "FROM music.playlist_relationships "
            "WHERE parent_playlist_id = %s "
            "AND child_playlist_type = 'recommendation'",
            (playlist_id,),
        )
        if not rec_existing:
            name = _get_parent_name()
            client, _ = _create_child_playlist(
                client,
                playlist_id,
                f"{name} (r)",
                f"Auto-Recommendations for {name}.",
                "recommendation",
            )

    return shuffle_child_id


def gen_playlist(client, name, description):
    client = get_spotify_client(client)
    sp = client.get("client")
    user_id = sp.me()["id"]
    playlist = sp.user_playlist_create(user=user_id,
                                       name=name,
                                       public=False,
                                       description=description)
    playlist_id = playlist["id"]
    return client, playlist_id


CAR_PLAYLIST_ID = "1zhLhV1j8y08gIH387MA2p"


def _fetch_playlist_track_ids_and_isrcs(sp, playlist_id: str) -> tuple[set[str], set[str]]:
    """Fetch all track IDs and ISRCs currently in a Spotify playlist."""
    track_ids: set[str] = set()
    isrcs: set[str] = set()
    page = sp.playlist_items(playlist_id=playlist_id, additional_types=["track"])
    while page:
        for item in page.get("items") or []:
            track = item.get("track") or {}
            tid = track.get("id")
            if tid:
                track_ids.add(tid)
            isrc = (track.get("external_ids") or {}).get("isrc")
            if isrc:
                isrcs.add(isrc)
        page = sp.next(page) if page.get("next") else None
    return track_ids, isrcs


def sync_favorites_to_car_playlist(client) -> dict:
    """Append Spotify Favorites to Car, sync to DB, and remove confirmed tracks from Favorites."""
    sp = client.get("client") if isinstance(client, dict) else None
    if sp is None:
        return {"added": 0, "skipped": 0, "removed": 0}

    favorites: list[tuple[str, str | None]] = []
    try:
        page = sp.current_user_saved_tracks(limit=50)
        while page:
            for item in page.get("items") or []:
                track = item.get("track") or {}
                tid = track.get("id")
                if not tid:
                    continue
                isrc = (track.get("external_ids") or {}).get("isrc")
                favorites.append((tid, isrc))
            page = sp.next(page) if page.get("next") else None
    except Exception as e:
        log_app_event(cat="Favorites Sync", desc="Failed fetching Spotify Favorites", err=e)
        return {"added": 0, "skipped": 0, "removed": 0}

    if not favorites:
        return {"added": 0, "skipped": 0, "removed": 0}

    try:
        existing_ids, existing_isrcs = _fetch_playlist_track_ids_and_isrcs(sp, CAR_PLAYLIST_ID)
        to_add: list[str] = []
        seen_add: set[str] = set()
        for tid, isrc in favorites:
            if tid in existing_ids or (isrc and isrc in existing_isrcs) or tid in seen_add:
                continue
            seen_add.add(tid)
            to_add.append(tid)

        skipped = len(favorites) - len(to_add)
        for i in range(0, len(to_add), 100):
            sp.playlist_add_items(CAR_PLAYLIST_ID, to_add[i:i + 100])

        client = playlist_to_db(client=client, list_id=CAR_PLAYLIST_ID)
        sp = client.get("client") if isinstance(client, dict) else sp
        if sp is None:
            return {"added": len(to_add), "skipped": skipped, "removed": 0}

        confirmed_sp_ids, _ = _fetch_playlist_track_ids_and_isrcs(sp, CAR_PLAYLIST_ID)
        # Lazy import avoids circular dependency with queries.py importing elo_update.
        from pifitness.music.queries import get_playlist_isrcs
        confirmed_db_isrcs = get_playlist_isrcs(CAR_PLAYLIST_ID)

        to_remove = [
            tid for tid, isrc in favorites
            if tid in confirmed_sp_ids and isrc and isrc in confirmed_db_isrcs
        ]
        for i in range(0, len(to_remove), 50):
            sp.current_user_saved_tracks_delete(tracks=to_remove[i:i + 50])

        log_app_event(
            cat="Favorites Sync",
            desc=f"car={CAR_PLAYLIST_ID}, added={len(to_add)}, skipped={skipped}, removed={len(to_remove)}",
        )
        return {"added": len(to_add), "skipped": skipped, "removed": len(to_remove)}
    except Exception as e:
        log_app_event(cat="Favorites Sync", desc=f"Favorites sync failed for {CAR_PLAYLIST_ID}", err=e)
        return {"added": 0, "skipped": 0, "removed": 0}


def auto_shuffle_playlists(list_id=None, limit_minutes=True):
    client = get_spotify_client(None)
    # only execute with a valid client
    if client.get("client") is None:
        log_app_event(cat='Playlist Shuffling', desc='Could not shuffle, bad client')
        print('Client bad, cannot shuffle')
        return

    if list_id is None or list_id == CAR_PLAYLIST_ID:
        sync_favorites_to_car_playlist(client)

    if list_id:
        playlists = [list_id]
    else:
        sql = "SELECT DISTINCT playlist_id from music.vw_playlist_shuffle_eligibility "
        playlists = sql_to_list(sql)
        print('Starting Autoshuffle')
        if not playlists:
            print('No Playlists found to shuffle')
            return

        print(f"{len(playlists)} Playlists to shuffle")

    # Playlist is a list of 'parent' playlists with autoshuffle enabled
    # The target_playlist_id returned is the child autoshuffle version of that playlist.
    for l in playlists:
        print(f'Pulling new order for list: {l}')
        # Parameterized (%s) query preserving default_new_order.
        # When limit_minutes is True, respects minutes_to_sync when between 1 and 9998.
        if limit_minutes:
            sql = """SELECT DISTINCT target_playlist_id, track_id, default_new_order
                FROM music.vw_playlist_isrc_stats
                WHERE playlist_id = %s
                  AND (
                    minutes_to_sync IS NULL
                    OR minutes_to_sync = 0
                    OR minutes_to_sync >= 9999
                    OR cumulative_playlist_minutes <= minutes_to_sync
                  )
                ORDER BY default_new_order asc;"""
        else:
            sql = """SELECT DISTINCT target_playlist_id, track_id,
                default_new_order
                FROM music.vw_playlist_isrc_stats WHERE playlist_id = %s
                ORDER BY default_new_order asc;"""
        # sql_to_dict returns a list of dicts in result order, preserving default_new_order.
        rows = sql_to_dict(sql, params=[l])
        if not rows:
            print(f'No songs found for list: {l}')
            continue

        id = rows[0].get("target_playlist_id")
        print(f"Target Playlist ID: {id} -- sourced from {l}")
        track_list = [r.get("track_id") for r in rows]
        if not track_list:
            print(f'No tracks found for list {id}')
        else:
            print(f"{len(track_list)} tracks found for list {id}")

        if l != playlists[0]:
            print(f"Sleeping for 5 seconds to avoid rate limits")
            time.sleep(5)
        print('Sending track list to Spotify')
        client = playlist_upload(client, id, track_list)
        print(f"List {l}/{id} successfully shuffled.")
        up_sql = f"""UPDATE music.playlist_config SET last_auto_shuffled_utc = CURRENT_TIMESTAMP
                    WHERE playlist_id in (%s, %s)"""
        qec(up_sql, p=[l, id])
        log_app_event(cat='Playlist Shuffling', desc=f"Id = {id}")
        continue
    return


def get_now_playing(client=None):
    # Gets the currently playing trackId and playlistID from spotify
    client = get_spotify_client(client)
    sp = client.get("client")

    playback = sp.current_user_playing_track()

    if playback is None or playback.get("item") is None:
        return None

    track = playback["item"]

    # Send song information to database
    try:
        json_loading(playback, 'now_playing')
        print('JSON loaded')
    except Exception as e:
        print(f'JSON Failed to load: {e}')
        return

    try:
        result = qec("call staging.flatten_now_playing();")
        print(f'JSON Flattened')
    except Exception as e:
        result = f"JSON failed to flatten: {e}"

    print(result)

    # Extract track-level info
    track_id = track["id"]
    track_isrc = track['external_ids'].get('isrc')
    t0 = start_timer()
    progress = playback["progress_ms"]
    # If playback is happening in a playlist, extract it
    context = playback.get("context")
    playlist_id = None
    playlist_name = None
    print(context)
    if context and context.get("type") == "playlist":
        playlist_uri = context.get("uri")  # e.g. spotify:playlist:12345
        if playlist_uri and playlist_uri.startswith("spotify:playlist:"):
            playlist_id = playlist_uri.split(":")[-1]
            try:
                playlist_data = sp.playlist(playlist_id, fields="name")
                playlist_name = playlist_data.get("name")
            except Exception:
                playlist_name = None
                playlist_id = None

    # Look up ISRC ratings from sql
    sql = f"SELECT isrc FROM music.vw_track_id_to_isrc WHERE track_id = '{track_id}';"
    isrc = one_sql_result(sql)
    print(f"From API: {track_isrc}")
    print(f"From SQL: {isrc}")
    duration_ms = track.get("duration_ms")
    complete_at = t0 + (duration_ms - progress)
    done_in_s = round((duration_ms - progress) / 1000, 1)

    # Lookup best track info from database
    sql = f"""SELECT DISTINCT
                b.track_isrc as isrc,
                b.track_id,
                b.track_name_clean as track_name,
                b.artist_display_name as artist_name,
                alb.album_name_clean as album_name,
                b.album_id
            FROM music.vw_best_track_id bt
                INNER JOIN music.all_tracks b on b.track_id = bt.best_track_id
                INNER JOIN music.all_albums alb on alb.album_id = b.album_id
            WHERE b.track_isrc = '{isrc}' """

    track_dict = sql_to_dict(sql)[0]
    track_name = track_dict.get("track_name")
    best_track_id = track_dict.get("track_id")
    artist_name = track_dict.get("artist_name")
    album_name = track_dict.get("album_name")
    album_id = track_dict.get("album_id")

    # Get rating & playlist info
    elo = 1500
    child_id = None
    parent_id = None
    playlist_type = None
    if playlist_name:
        sql = f"""SELECT child_playlist_id, parent_playlist_id, child_playlist_type FROM
                music.playlist_relationships
                 WHERE child_playlist_id = '{playlist_id}';"""
        temp_d = sql_to_dict(sql)
        if temp_d:
            playlist_dict = temp_d[0]
            if playlist_dict:
                parent_id = playlist_dict.get("parent_playlist_id")
                playlist_type = playlist_dict.get("child_playlist_type")
                print(f"Playlist Type 1 : {playlist_type} : eval {playlist_type == 'recommendation'}")
            fetch_id = parent_id if parent_id else playlist_id
            if playlist_type == 'recommendation':
                sql = f"""SELECT elo_track_predicted as elo_rating FROM music.track_recommendations
                        WHERE isrc='{isrc}' and playlist_id='{fetch_id}';"""
            else:
                sql = f"""SELECT elo_rating from music.ratings
                        WHERE isrc='{isrc}' and playlist_id='{fetch_id}';"""
            elo = one_sql_result(sql)

    if playlist_id == '':
        playlist_id = None

    return {
        "playlistId": playlist_id,
        "trackId": track_id,
        "bestTrackId": best_track_id,
        "isrc": isrc,
        "currentELO": elo,
        "playlistName": playlist_name,
        "trackName": track_name,
        "artistName": artist_name,
        "albumName": album_name,
        "albumId": album_id,
        "isRecPlaylist": playlist_type == 'recommendation',
        'parentPlaylist': parent_id,
        'completeAtTS': complete_at,
        'doneInS': done_in_s
    }


def resolve_now_playing():
    """
    Resolve the Now Playing contract for GET /api/music/now-playing (008-001).

    Order of operations:
      1. Rate-limit gate - a rate-limited service loads no content (AC-12).
      2. Fetch current playback from Spotify.
      3. Persist the raw poll to staging and flatten it; a poll
         that cannot be recorded resolves to the idle response.
      4. Resolve ISRC -> best track -> album display data; any miss resolves
         to the idle response (contract display fields are non-null, AC-8).
      5. Resolve playlist context, family relationship, and rating source
         (ratings | predicted | 1500 baseline).

    Returns:
        dict matching the NowPlayingResponse contract in
        frontend/pifitness/src/lib/types/music.ts.
    """

    def idle_response(rate_limited_flag=False):
        return {
            "playing": False,
            "rateLimited": bool(rate_limited_flag),
            "track": None,
            "refreshedAt": datetime.now(timezone.utc).isoformat(),
        }

    # 1. Rate-limit gate
    rate_limited = bool(check_rate_limit_cached())
    if rate_limited:
        return idle_response(rate_limited)

    # 2. Spotify playback
    client = get_spotify_client(None)
    sp = client.get("client") if client else None
    if sp is None:
        return idle_response(check_rate_limit_cached())
    try:
        playback = sp.current_user_playing_track()
    except Exception as e:
        log_app_event(cat='Now Playing', desc=f"Playback fetch failed: {e}")
        return idle_response(check_rate_limit_cached())

    if not playback or playback.get("item") is None:
        return idle_response(False)

    track = playback["item"]

    # 3. Staging persist + flatten (runs regardless of what happens next)
    try:
        json_loading(playback, 'now_playing')
    except Exception as e:
        task_log(task_name='Now Playing Poll', fail_type='staging_load', fail_text=str(e))
        return idle_response(False)
    try:
        qec("call staging.flatten_now_playing();")
    except Exception as e:
        task_log(task_name='Now Playing Poll', fail_type='flatten', fail_text=str(e))

    # 4. Resolution
    track_id = track.get("id")
    duration_ms = track.get("duration_ms")
    progress_ms = playback.get("progress_ms")

    isrc = None
    if track_id:
        isrc = one_sql_result(
            "SELECT isrc FROM music.vw_track_id_to_isrc WHERE track_id = %s",
            (track_id,)
        )
    if not isrc:
        return idle_response(False)

    rows = sql_to_dict(
        """SELECT DISTINCT
                    b.track_isrc as isrc,
                    b.track_id,
                    b.track_name_clean as track_name,
                    b.artist_display_name as artist_name,
                    alb.album_name_clean as album_name,
                    b.album_id
                FROM music.vw_best_track_id bt
                    INNER JOIN music.all_tracks b on b.track_id = bt.best_track_id
                    INNER JOIN music.all_albums alb on alb.album_id = b.album_id
                WHERE b.track_isrc = %s""",
        (isrc,)
    )
    if not rows:
        return idle_response(False)
    track_dict = rows[0]
    best_track_id = track_dict.get("track_id")
    track_name = track_dict.get("track_name")
    artist_name = track_dict.get("artist_name")
    album_name = track_dict.get("album_name")
    album_id = track_dict.get("album_id")
    if not (best_track_id and track_name and artist_name and album_name and album_id):
        return idle_response(False)

    # 5. Context, family, rating
    context = playback.get("context")
    playlist_id = None
    playlist_name = None
    if context and context.get("type") == "playlist":
        playlist_uri = context.get("uri")  # e.g. spotify:playlist:12345
        if playlist_uri and playlist_uri.startswith("spotify:playlist:"):
            playlist_id = playlist_uri.split(":")[-1]
            try:
                playlist_data = sp.playlist(playlist_id, fields="name")
                playlist_name = playlist_data.get("name")
            except Exception:
                playlist_name = None
                playlist_id = None

    relationship_type = None
    parent_id = None
    parent_name = None
    if playlist_id:
        family = sql_to_dict(
            """SELECT child_playlist_id, parent_playlist_id, child_playlist_type
               FROM music.playlist_relationships
               WHERE child_playlist_id = %s""",
            (playlist_id,)
        )
        if family:
            parent_id = family[0].get("parent_playlist_id")
            ctype = family[0].get("child_playlist_type")
            relationship_type = 'recommendation' if ctype == 'recommendation' else 'regular'
            # Fetch parent playlist name for the context line label.
            if parent_id:
                parent_name = one_sql_result(
                    """SELECT playlist_name
                       FROM music.playlist_config
                       WHERE playlist_id = %s""",
                    (parent_id,)
                )
        else:
            # Playlist context with no local family mapping: treat as regular
            # so the UI's remove-guard (OQ-4 "cannot be found") is reachable.
            relationship_type = 'regular'

    rating_value = 1500
    rating_source = 'baseline'
    if relationship_type:
        fetch_id = parent_id if parent_id else playlist_id
        if relationship_type == 'recommendation':
            predicted = one_sql_result(
                """SELECT elo_track_predicted FROM music.track_recommendations
                   WHERE isrc = %s AND playlist_id = %s""",
                (isrc, fetch_id)
            )
            if predicted is not None:
                rating_value = predicted
                rating_source = 'predicted'
        else:
            rated = one_sql_result(
                """SELECT elo_rating FROM music.ratings
                   WHERE isrc = %s AND playlist_id = %s""",
                (isrc, fetch_id)
            )
            if rated is not None:
                rating_value = rated
                rating_source = 'ratings'

    completion = None
    if duration_ms is not None and progress_ms is not None:
        remaining_s = max((duration_ms - progress_ms) / 1000.0, 0.0)
        completion = {
            "doneInS": round(remaining_s, 1),
            "completeAtTS": (
                datetime.now(timezone.utc) + timedelta(seconds=remaining_s)
            ).isoformat(),
        }

    return {
        "playing": True,
        "rateLimited": False,
        "track": {
            "trackId": track_id,
            "bestTrackId": best_track_id,
            "isrc": isrc,
            "trackName": track_name,
            "artistName": artist_name,
            "albumName": album_name,
            "albumId": album_id,
            "albumArtUrl": f"/api/music/album-art/{album_id}",
            "context": {
                "isPlaylist": playlist_id is not None,
                "playlistId": playlist_id,
                "playlistName": playlist_name,
                "relationshipType": relationship_type,
                "parentPlaylistId": parent_id,
                "parentPlaylistName": parent_name,
            },
            "rating": {"value": rating_value, "source": rating_source},
            "completion": completion,
        },
        "refreshedAt": datetime.now(timezone.utc).isoformat(),
    }


def add_isrc_to_local(id, isrc):
    # Add to parent playlist locally
    ins_sql = f"""INSERT INTO music.playlist_isrcs (playlist_id, isrc) VALUES (%s, %s)"""
    params = (id, isrc)
    es = qec(ins_sql, params)
    return es

def record_recommendation_decision(id, isrc, was_promoted):
    # Record decision
    ins_sql = """
    INSERT INTO music.track_recommendation_decisions (
        playlist_id,
        isrc,
        elo_track_linear,
        elo_track_rf,
        elo_track_neural_net,
        elo_track_pairwise,
        elo_track_predicted,
        elo_artist_snap,
        elo_genre_snap,
        popularity_snap,
        was_promoted,
        model_version,
        notes
    )
    SELECT
        playlist_id,
        isrc,
        elo_track_linear,
        elo_track_random_forest,
        elo_track_neural_net,
        elo_track_pairwise,
        elo_track_predicted,
        artist_elo,
        genre_elo,
        popularity,
        %s,
        'second',
        NULL
    FROM music.track_recommendations
    WHERE playlist_id = %s AND isrc = %s;
    """
    qec(ins_sql, [was_promoted, id, isrc])

    return

def remove_recommendation(id, isrc):
    del_sql = f"""DELETE FROM music.track_recommendations WHERE playlist_id = %s and isrc = %s;"""
    params = (id, isrc)
    qec(del_sql, params)
    return

def add_into_current_ratings(id, isrc, elo):
    rat_sql = f"""INSERT INTO music.ratings (playlist_id, isrc, elo_rating, rating_count, wins,
                 losses) VALUES (%s, %s, %s, %s, %s, %s)"""
    params = (id, isrc, elo, 0, 0, 0)
    qec(rat_sql, params)
    return


def save_matchup_results(hd, ad, mr):

    if ad:
        home_new_elo, away_new_elo = elo_update(
            home_elo=hd.get("currentELO"),
            away_elo=ad.get("currentELO"),
            result=mr
        )
        hd["newELO"] = home_new_elo
        hd["matchResult"] = mr
        hd["isrcVS"] = ad.get("isrc")
        ad["newELO"] = away_new_elo
        ad["isrcVS"] = hd.get("isrc")
        ad["matchResult"] = -mr  # corrected: home win = +1 → away = -1
        two_d = [hd, ad]
    else:
        home_new_elo, away_new_elo = elo_update(
            home_elo=hd.get("currentELO") or 1500,
            away_elo=hd.get("currentELO") or 1500,
            result=mr
        )

        hd["newELO"] = home_new_elo
        hd["matchResult"] = mr
        hd["isrcVS"] = 'strawman'
        two_d = [hd]

    # Use a single shared connection and explicit transaction
    try:
        for d in two_d:
            playlist_id = d.get("playlistId")
            isrc = d.get("isrc")
            isrc_vs = d.get("isrcVS")
            old_elo = d.get("currentELO") or 1500
            new_elo = d.get("newELO")
            match_result = d.get("matchResult")
            params = (playlist_id, isrc, isrc_vs,
                      int(old_elo), int(new_elo), match_result)

            insert_sql = """
                INSERT INTO music.ratings_history (
                    playlist_id, isrc, isrc_vs, elo_old, elo_new, rating_result
                )
                VALUES (%s, %s, %s, %s, %s, %s);
            """
            qec(insert_sql, params)

            # Merge ratings
            params = (isrc, playlist_id)
            update_sql = """INSERT INTO music.ratings (
                            playlist_id,
                            isrc,
                            elo_rating,
                            rating_count,
                            rating_wins,
                            rating_losses,
                            last_rated_utc
                            )
                        SELECT * FROM music.vw_ratings_update
                        WHERE isrc = %s AND playlist_id = %s
                        ON CONFLICT (playlist_id, isrc)
                        DO UPDATE SET
                            elo_rating=EXCLUDED.elo_rating,
                            rating_count=EXCLUDED.rating_count,
                            rating_wins=EXCLUDED.rating_wins,
                            rating_losses=EXCLUDED.rating_losses,
                            last_rated_utc=EXCLUDED.last_rated_utc
                        WHERE music.ratings.last_rated_utc IS DISTINCT FROM EXCLUDED.last_rated_utc;"""
            qec(update_sql, params)

    except Exception as e:
        log_app_event(cat='Ratings', desc="Error saving matchup results", err=e)
        raise

    return

def elo_update(home_elo, away_elo, result, k=100):
    # Takes in the starting ratings & match result, spits out the new ratings

    # Expected scores based on ELO difference
    expected_home = 1 / (1 + 10 ** ((away_elo - home_elo) / 400))
    expected_away = 1 - expected_home

    # Scale result to [0,1], where 0 = home lost, 1 = home won
    # matchResult = 0 gives 0.5 (draw)
    actual_home = (result + 5) / 10
    actual_away = 1 - actual_home

    # Scale adjustment by margin of victory
    margin_multiplier = 1 + (abs(result) / 5)  # between 1x and 2x impact

    # Update ratings
    homeNewELO = round(home_elo + k * margin_multiplier * (actual_home - expected_home), 0)
    awayNewELO = round(away_elo + k * margin_multiplier * (actual_away - expected_away), 0)

    return homeNewELO, awayNewELO

def remove_track_from_spotify_playlist(isrc, list_id, client):

    # Remove from specified list
    playlist_family = sql_to_list(f"""SELECT DISTINCT child_playlist_id FROM music.vw_playlist_families WHERE playlist_id = '{list_id}'""")

    sql = f"SELECT DISTINCT track_id FROM music.all_tracks where track_isrc = '{isrc}';"
    track_list = sql_to_list(sql)

    for id in playlist_family:
        del_sql = "DELETE FROM music.playlist_isrcs WHERE playlist_id = %s and isrc = %s"
        params = (id, isrc)
        qec(del_sql, params)
        exclude_sql = "INSERT INTO music.playlist_recommendation_exclusions (playlist_id, isrc) VALUES (%s, %s) ON CONFLICT (playlist_id, isrc) DO NOTHING;"
        qec(exclude_sql, params)

        if not track_list:
            continue
        sp = client.get("client")
        sp.playlist_remove_all_occurrences_of_items(list_id, track_list)
        log_app_event(cat='Playlist Track Removal', desc=f"List: {id} || ISRC: {isrc}, {len(track_list)} potential tracks")
    return

def get_matchup_dictionary(i):
    if i:
        sql = f"SELECT isrc, playlist_id FROM music.vw_rating_eligible where playlist_id = '{i}' LIMIT 1"
    else:
        sql = "SELECT isrc, playlist_id FROM music.vw_rating_eligible LIMIT 1"
    id = sql_to_dict(sql)
    if not id:
        return None

    if not id[0]:
        return None

    isrc = id[0]["isrc"]
    playlist_id = id[0]["playlist_id"]

    matchup_sql = f"""
                    SELECT
                        sub.playlist_id,
                        pc.playlist_name,
                        sub.isrc,
                        sub.isrc_elo,
                        at1.track_name_clean as isrc_track,
                        at1.artist_display_name as isrc_artist,
                        at1.album_id as isrc_album_id,
                        sub.isrc_vs,
                        sub.isrc_vs_elo,
                        at2.track_name_clean as isrc_vs_track,
                        at2.artist_display_name as isrc_vs_artist,
                        at2.album_id as isrc_vs_album_id
                        FROM (
                            SELECT
                                i.isrc,
                                COALESCE(ri2.elo_rating,1500) as isrc_elo,
                                i.playlist_id,
                                i2.isrc as isrc_vs,
                                COALESCE(ri2.elo_rating,1500) as isrc_vs_elo,
                                ROW_NUMBER() OVER (PARTITION BY i.playlist_id ORDER BY abs(COALESCE(ri.elo_rating,1500)-COALESCE(ri2.elo_rating,1500))) as row_num
                            FROM music.playlist_isrcs i
                                LEFT JOIN music.ratings ri on ri.isrc = i.isrc and ri.playlist_id = i.playlist_id
                                INNER JOIN music.playlist_isrcs i2 on i.playlist_id = i2.playlist_id and i2.isrc != '{isrc}'
                                LEFT JOIN music.ratings ri2 on ri2.isrc = i2.isrc and ri2.playlist_id = i2.playlist_id
                            WHERE i.playlist_id = '{playlist_id}' and i.isrc = '{isrc}'
                                ) sub
                            INNER JOIN music.playlist_config pc on pc.playlist_id = sub.playlist_id
                            INNER JOIN music.vw_best_track_id bt1 on bt1.isrc = sub.isrc
                            INNER JOIN music.all_tracks at1 on at1.track_isrc = bt1.isrc
                            INNER JOIN music.vw_best_track_id bt2 on bt2.isrc = sub.isrc_vs
                            INNER JOIN music.all_tracks at2 on at2.track_isrc = bt2.isrc
                        WHERE row_num = 1

            """

    matchup_dict = sql_to_dict(matchup_sql)
    if not matchup_dict:
        return None

    if not matchup_dict[0]:
        return None

    return matchup_dict[0]


def nightly_track_id_maintenance():

    qec('CALL music.isrc_duplicate_finder();')
    return


def album_image_retrieval(album_id):
    """
    Resolve an album id to a local JPEG path, downloading on first need.

        Ported from frontend_functions/music_module.py (OQ-1 Option A).
    Single writer to the disk cache; reuses existing Spotify auth path.
    Returns the filepath string, or None if the image cannot be obtained.
    """
    import requests

    from pifitness.core.files import album_art_path

    filename = f"{album_id}.jpg"
    filepath = os.path.join(str(album_art_path()), filename)

    # Return immediately if file already exists
    if os.path.exists(filepath):
        return filepath

    # Fetch album info from Spotify
    client = get_spotify_client(None)
    if not client:
        return None
    sp = client.get("client")
    if sp is None:
        return None

    try:
        album = sp.album(album_id)
        images = album.get("images", [])
        if not images:
            return None
        image_url = images[0]["url"]
    except Exception:
        return None

    # Download and save
    try:
        resp = requests.get(image_url)
        resp.raise_for_status()
        with open(filepath, "wb") as f:
            f.write(resp.content)
        return filepath
    except Exception:
        return None
