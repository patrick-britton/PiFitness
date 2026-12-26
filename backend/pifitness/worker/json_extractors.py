import ast
import hashlib
import re
import time
from datetime import date, timedelta, datetime
import pytz

from pifitness.core.db import sql_to_dict, qec, sql_to_list, start_timer, elapsed_ms
from pifitness.core.utils import get_sync_dates, random_sleep, safe_parse
from pifitness.core.logging import log_app_event
from pifitness.music.functions import get_playlist_list
from pifitness.integrations.spotify.provider import get_spotify_client
from pifitness.integrations.garmin.endpoints import resolve_endpoint


class NoWorkToSync(Exception):
    """The extractor's work-queue iterator is empty — nothing was requested.

    Distinct from an API failure (004-005 OQ-4a / Bug 004-005-6): the runner
    treats this as a successful no-op (informational log, success reconcile)
    instead of 'No API response to load'.
    """


def extract_json_limit_50(client=None, td=None):
    curr_ts = int(datetime.now(pytz.UTC).timestamp() * 1000)
    args= {
        'limit': 50,
        'before': curr_ts
    }
    return extract_with_args(client, td, args)

def extract_json_limit_offset(client=None, td=None):
    function = td.get('api_function_name')
    offset = 0
    limit = 50
    all_json = []
    while True:
        # Ensure we're being good API Citizens
        if offset != 0:
            time.sleep(1)
        args = {'limit': limit, 'offset': offset}
        raw_json = getattr(client, function)(**args)
        if isinstance(raw_json, dict):
            all_json.append(raw_json)
        elif isinstance(raw_json, list):
            all_json.extend(raw_json)
        elif raw_json is not None:
            break

        if raw_json.get('next'):
            offset += 50
        else:
            break
    return all_json


def extract_json_playlist_details(client=None, td=None, list_id=None):

    # Connects to Spotify API and downloads all tracks
    # Uploads JSON to DB, which is then processed via stored procedure.

    # Monitor performance, start the timer

    if not client:
        # get_spotify_client() returns a client *dict* ({'client': <spotipy>, ...})
        # while this extractor needs the raw spotipy client. Previously this
        # assigned the function object itself, so the no-client path raised
        # AttributeError: 'function' object has no attribute 'playlist_items'.)
        client = (get_spotify_client() or {}).get('client')

    if not client:
        log_app_event(cat='Playlist Sync',
                      desc='Aborting playlist detail extraction — no usable Spotify client',
                      err='get_spotify_client() returned no client',
                      data_event='ValidatePayload')
        return []

    task_name = 'Playlist Detail Sync'

    # Put the single (or multiple) playlist into a list
    if not list_id:
        playlists = get_playlist_list()
    else:
        playlists = [list_id]

    # Ensure we actually have playlists
    if not playlists:
        log_app_event(cat='Playlist Sync',
                      desc='Aborting playlist detail extraction — no playlists to sync',
                      err='get_playlist_list() returned no playlist ids',
                      data_event='ValidatePayload')
        return []

    log_app_event(cat='Playlist Sync',
                  desc=f"{len(playlists)} playlists found")

    # Initialize Results
    all_items = []
    skipped_404 = 0

    # Iterate through list of playlists
    for l in playlists:
        if l != playlists[0]:
            time.sleep(2)  # Sleep between playlists

        try:
            results = client.playlist_items(playlist_id=l, additional_types=['track'])

            # Get the next page of results
            while results:
                all_items.append(results)
                results = client.next(results)
                time.sleep(1)
        except Exception as e:
            if getattr(e, 'http_status', None) == 404:
                skipped_404 += 1
                log_app_event(
                    cat='Playlist Sync',
                    desc=f'Playlist {l} not found (404) — deactivating and skipping',
                    err=str(e),
                    task_id=(td or {}).get('task_id'),
                    data_event='Extract',
                )
                qec(
                    "UPDATE music.playlist_config SET is_active = FALSE WHERE playlist_id = %s",
                    (l,),
                )
                continue
            raise

    if not all_items and skipped_404 > 0:
        raise NoWorkToSync("All queued playlists returned 404 (not found)")

    # normalize paging hrefs before the staging load.
    # Spotify's playlist_items paging href uses "/items?offset=.." for page 2+,
    # but staging.flatten_playlist_details derives playlist_id as
    # split_part(split_part(href,'/playlists/',2),'/tracks',1) — so an
    # un-normalized href persists "{id}/items?offset=..&limit=.." into
    # music.playlist_isrcs.playlist_id. This mirrors the
    # rewrite in music_functions.playlist_to_db.
    for page in all_items:
        if isinstance(page, dict):
            href = page.get('href') or ''
            if '/items?' in href:
                page['href'] = href.replace('/items?', '/tracks?', 1)

    return all_items


PLAYLIST_ID_RE = re.compile(r'^[A-Za-z0-9]{22}$')


def derive_playlist_id_from_href(href):
    """Derive a playlist id the same way the live flatten SPROC does.

    staging.flatten_playlist_details computes
    ``split_part(split_part(href, '/playlists/', 2), '/tracks', 1)``; with an
    un-normalized paging href (``.../playlists/{id}/items?offset=50&limit=50``)
    that yields ``{id}/items?offset=50&limit=50`` and pollutes
    ``music.playlist_isrcs.playlist_id``. This helper mirrors
    the SPROC derivation and trims any query string, so a caller can tell whether
    the payload would persist a bare 22-char id.

    Returns the derived token, or None when the href carries no '/playlists/'.
    """
    if not href or '/playlists/' not in href:
        return None
    derived = href.split('/playlists/', 1)[1].split('/tracks', 1)[0]
    return derived.split('?', 1)[0]


def validate_playlist_payload(json_data, td):
    """Fail-loud guard (AC-8) for playlist sync payloads.

    Called between extraction and the staging load by the live task runner
    (ultimate_task_executioner_v2.extract_load_flatten) and by
    music_functions.playlist_to_db. Aborts (returns False + logs) when the
    payload is empty, has a truncated page chain (paging not exhausted), or
    yields a non-22-char playlist id — so no malformed row reaches staging and
    no downstream delete can run.

    Args:
        json_data: list of page dicts from the extractor
        td: task dictionary (for task_id/task_name logging context)

    Returns:
        True if the payload is valid and safe to load, False to abort.
    """
    task_id = td.get('task_id')
    task_name = td.get('task_name')
    api_function_name = td.get('api_function_name', '')

    def _abort(desc, err):
        log_app_event(
            cat=f"Task #{task_id}: {task_name}",
            desc=desc,
            err=err,
            task_id=task_id,
            data_event='ValidatePayload'
        )
        return False

    # --- Empty payload: abort with no deletes ---
    if not json_data:
        return _abort(
            "Aborting playlist sync — empty payload",
            f"api_function_name={api_function_name}; no data returned from API"
        )

    # --- Normalise to list ---
    if isinstance(json_data, dict):
        json_data = [json_data]

    if not isinstance(json_data, (list, tuple)):
        return _abort(
            "Aborting playlist sync — unexpected payload type",
            f"api_function_name={api_function_name}; type={type(json_data).__name__}"
        )

    # --- Validate page ids (detail payloads) and item ids (header payloads) ---
    # Detail payloads ('playlist_items'): the page href is the only source of the
    # playlist id the flatten SPROC persists, so it must resolve to a bare
    # 22-char id. Header payloads ('current_user_playlists'): pages point at the
    # user's playlist collection ('/users/{id}/playlists?offset=..'), so the
    # playlist ids live on the items.
    is_header_payload = api_function_name == 'current_user_playlists'

    non_empty_pages = 0
    derived_ids = []
    header_item_count = 0
    reported_total = None
    for page in json_data:
        items = page.get('items', []) if isinstance(page, dict) else []
        if items:
            non_empty_pages += 1

        page_href = page.get('href', '') if isinstance(page, dict) else ''
        derived = derive_playlist_id_from_href(page_href)

        if not is_header_payload and (derived is None or not PLAYLIST_ID_RE.match(derived)):
            return _abort(
                "Aborting playlist sync — non-22-char playlist_id",
                (f"api_function_name={api_function_name}; href={page_href[:120]}; "
                 f"derived_id={str(derived)[:40]}")
            )
        derived_ids.append(derived)

        if is_header_payload:
            if isinstance(page, dict):
                page_total = page.get('total')
                if isinstance(page_total, int) and not isinstance(page_total, bool):
                    reported_total = page_total if reported_total is None else max(reported_total, page_total)
            header_item_count += len(items)
            for item in items:
                if isinstance(item, dict):
                    item_id = item.get('id')
                    if item_id and not PLAYLIST_ID_RE.match(str(item_id)):
                        return _abort(
                            "Aborting playlist sync — non-22-char playlist_id in items",
                            f"api_function_name={api_function_name}; item_id={str(item_id)[:30]}"
                        )

    # --- Header payloads must start at offset=0 and match reported total ---
    if is_header_payload and json_data and isinstance(json_data[0], dict):
        first_offset = json_data[0].get('offset')
        if first_offset is None:
            href_match = re.search(r'[?&]offset=(\d+)', json_data[0].get('href', '') or '')
            if href_match:
                first_offset = int(href_match.group(1))
        if isinstance(first_offset, int) and not isinstance(first_offset, bool) and first_offset != 0:
            return _abort(
                f"Aborting playlist sync — header payload missing first page (offset={first_offset})",
                f"api_function_name={api_function_name}; first_page_offset={first_offset}"
            )
        if reported_total is not None and header_item_count < reported_total:
            return _abort(
                f"Aborting playlist sync — incomplete header payload (items={header_item_count}, total={reported_total})",
                f"api_function_name={api_function_name}; items={header_item_count} < total={reported_total}"
            )

    # --- Paging must be exhausted for every playlist chain ---
    # A page that advertises a 'next' href is only fine when its successor page
    # was already fetched (intermediate pages of a paged payload keep their
    # pointer). A page whose successor is missing, or belongs to a different
    # playlist, means extraction stopped early — abort (no load, no deletes).
    for i, page in enumerate(json_data):
        next_url = page.get('next') if isinstance(page, dict) else None
        if next_url and (i + 1 >= len(json_data) or derived_ids[i + 1] != derived_ids[i]):
            return _abort(
                f"Aborting playlist sync — incomplete paging (page {i} has next={str(next_url)[:80]})",
                f"api_function_name={api_function_name}; pages not exhausted"
            )

    # --- At least one page must carry items ---
    if non_empty_pages == 0:
        return _abort(
            "Aborting playlist sync — all pages empty",
            f"api_function_name={api_function_name}; {len(json_data)} page(s) with 0 items"
        )

    return True




def extract_with_args(client=None, td=None, args=None):
    function = td.get('api_function_name')
    if args:
        return getattr(client, function)(**args)
    else:
        return getattr(client, function)()

def extract_json_range(client=None, td=None, daily=False):
    function = td.get('api_function_name')

    date_list = get_sync_dates(td.get('value_recency'), 'range')
    all_json = []
    for date_val in date_list:
        # pause for 2 seconds during each loop
        if date_val != date_list[0]:
            time.sleep(2)

        # If I can pull a range of values, the result will be a tuple.
        if not isinstance(date_val, (list, tuple)) or len(date_val) != 2:
            d1, d2 = default_range()
        else:
            d1, d2 = date_val

        if d1 is None or d2 is None:
            d1, d2 = default_range()

        args = [str(d1), str(d2)]
        if daily:
            args.append('daily')

        raw_json = getattr(client, function)(*args)

        # Append the results
        if isinstance(raw_json, dict):
            all_json.append(raw_json)
        elif isinstance(raw_json, list):
            all_json.extend(raw_json)
        elif raw_json is not None:
            break

    return all_json


def extract_json_range_daily(client=None, td=None):
    return extract_json_range(client, td, daily=True)


def extract_json_day(client=None, td=None):
    function = td.get('api_function_name')
    date_list = get_sync_dates(td.get('value_recency'), 'single_day')
    all_json = []
    for date_val in date_list:
        # pause for 2 seconds during each loop
        if date_val != date_list[0]:
            time.sleep(2)

        args = [date_val,]
        raw_json = getattr(client, function)(*args)

        # Append the results
        if isinstance(raw_json, dict):
            all_json.append(raw_json)
        elif isinstance(raw_json, list):
            all_json.extend(raw_json)
        elif raw_json is not None:
            break

    return all_json


def default_range():
    d2 = date.today()
    d1 = d2 - timedelta(days=1)
    return d1, d2


def to_params(param_list=None, search_val=None, replace_val=None, return_type='list'):
    if isinstance(param_list, list):
        temp_list = param_list
    else:
        temp_list = [param.strip() for param in param_list.split(',')]

    rb_list = []
    for p in temp_list:
        if search_val in p:
            rb_list.append(p.replace(search_val, str(replace_val)))
        else:
            rb_list.append(p)

    if return_type == 'list':
        return rb_list
    elif return_type == 'dict':
        return dict(p.split("=", 1) for p in rb_list)
    else:
        return ", ".join(rb_list)


def extract_json_activity_details(client=None, td=None, aid=None):

    # Connects to Spotify API and downloads all tracks
    # Uploads JSON to DB, which is then processed via stored procedure.

    # Monitor performance, start the timer

    task_name = 'Running Detail Sync'

    # Put the single (or multiple) playlist into a list
    if not aid:
        activities = sql_to_dict(query_str="SELECT * FROM activities.vw_activity_ids_to_sync")
    else:
        activities = [{'activity_id': aid, 'max_points': 99999}]

    # Ensure we actually have playlists
    if not activities:
        return client

    log_app_event(cat='Activity Detail Sync',
                  desc=f"{len(activities)} activities to download")

    # Initialize Results
    all_items = []

    # Iterate through list of playlists
    for a in activities:
        if a != activities[0]:
            time.sleep(2)  # Sleep for 10 seconds between playlists
        print(f'Syncing activity: {a.get('activity_id')}')
        results = client.get_activity_details(activity_id=int(a.get('activity_id')),
                                                                maxchart=int(a.get('max_points')),
                                                                maxpoly=int(a.get('max_points')))

        # Get the next page of results
        if results:
            all_items.append(results)
            print('Info Appended.')

    return all_items


def extract_json_isrc_search(client=None, td=None, aid=None):
    # Takes 50 isrcs at a time and pulls any and all track information
    batch_size = 50
    isrc_list = sql_to_list(
        "SELECT track_isrc FROM music.vw_track_id_finder "
        "WHERE track_isrc IS NOT NULL LIMIT %s",
        (batch_size,),
    )
    if not isrc_list:
        raise NoWorkToSync("No ISRCs queued for refresh")

    results = []
    had_api_error = False
    for idx, isrc in enumerate(isrc_list):
        if idx > 0:
            time.sleep(1)
        print(f'Searching for isrc: {isrc}')
        seen_hashes = set()
        offset = 0
        limit = 50
        market_val = None
        isrc_results = []  # Track results for this specific ISRC
        search_succeeded = False

        while True:
            try:
                query = f"isrc:{isrc}"
                # Perform the search for this specific ISRC
                response = client.search(q=query, type='track', limit=limit, offset=offset, market=market_val)
                if not response:
                    print(f'No response, breaking {isrc}')
                    break

                search_succeeded = True
                tracks_data = response.get('tracks', {})
                tracks = tracks_data.get('items', [])
                num_returned = len(tracks)

                batch_hash = hashlib.md5(str([t['id'] for t in tracks]).encode()).hexdigest() if tracks else None
                if batch_hash in seen_hashes:
                    print(f"Duplicate batch detected at offset {offset}, breaking.")
                    break
                if batch_hash:
                    seen_hashes.add(batch_hash)

                if tracks:
                    isrc_results.append(tracks)
                else:
                    break

                # did we find less track than the limit?
                if num_returned < limit:
                    print('Acceptable break: under limit')
                    break

                offset += limit
                if offset >= 1000 and market_val is None:
                    seen_hashes = set()
                    offset = 0
                    limit = 50
                    market_val = 'US'
                    print(f"Reset batch, searching again for just US")
                elif offset >= 1000:
                    print(f'US search results also exceed 1000')
                    break

            except Exception as e:
                had_api_error = True
                print(f'Error searching ISRC: {isrc} err={e}')
                break

        if isrc_results:
            results.extend(isrc_results)
        # Mark synced on any clean Spotify response (including 0-match) so
        # un-findable ISRCs rotate out of the head of vw_track_id_finder.
        if isrc_results or search_succeeded:
            qec(
                "UPDATE music.all_tracks SET id_synced_at_utc = CURRENT_TIMESTAMP WHERE track_isrc = %s",
                (isrc,),
            )

    if not results and not had_api_error:
        raise NoWorkToSync("ISRC search completed with 0 matching tracks")

    return results


def get_garmin_data(client, endpoint, path_params=None, query_params=None):
    """Fetch data from Garmin via the vendored integrations.garmin client.
    
    Uses the passed-in GarminClient directly instead of spinning up a
    separate CLI invocation. The client handles auth, token refresh,
    and 401 retry internally.
    
    Args:
        client: pifitness.integrations.garmin.client.GarminClient instance (authenticated)
        endpoint: Endpoint key string (e.g. 'usersummary.daily')
        path_params: Dict of path placeholder values
        query_params: Dict of query parameter values
    
    Returns:
        tuple: (response_json, None) on success, (None, error_msg) on failure
    """

    try:
        endpoint_def = resolve_endpoint(endpoint)
    except KeyError as e:
        return None, str(e)

    # Build path and query params
    resolved_path = endpoint_def.path
    if path_params:
        for key, val in path_params.items():
            placeholder = "{" + key + "}"
            if placeholder in resolved_path:
                resolved_path = resolved_path.replace(placeholder, str(val))
            else:
                # Raise error for unknown placeholders
                pass

    # Merge defaults with query params
    all_params = dict(endpoint_def.defaults)
    if query_params:
        all_params.update(query_params)

    try:
        result = client.request_json(
            host=endpoint_def.host,
            path=resolved_path,
            params=all_params if all_params else None,
        )
        return result, None
    except Exception as e:
        return None, str(e)

def gen_activity_list(aid=None):
    if not aid:
        return sql_to_list(query_str="SELECT DISTINCT activity_id FROM activities.vw_activity_ids_to_sync")
    else:
        return [aid]


def extract_garmin_universal(client=None, td=None, aid=None):
    """
    A single, metadata-driven orchestrator for all Garmin endpoints.
    """
    t0 = start_timer()
    endpoint = td.get('api_function_name')
    loop_strategy = td.get('loop_strategy')
    all_json = []

    # 1. Initialize the correct iterator based on metadata
    if loop_strategy == 'single_day':
        iter_list = get_sync_dates(td.get('value_recency'), 'single_day')
    elif loop_strategy == 'range':
        iter_list = get_sync_dates(td.get('value_recency'), 'range')
    elif loop_strategy == 'activity':
        iter_list = gen_activity_list(aid)
    elif loop_strategy == 'single_run':
        iter_list = [None]  # Executes the loop exactly once without variables
    else:
        print(f"Unknown loop strategy: {loop_strategy}")
        return []

    if not iter_list:
        # Empty work queue (e.g. vw_activity_ids_to_sync has no eligible rows):
        # nothing was requested, so this is a successful no-op — NOT an API
        # failure. The runner catches NoWorkToSync and reconciles success.
        # (004-005 OQ-4a / Bug 004-005-6; canonical message, distinct from
        # 'No API response to load'.)
        raise NoWorkToSync(
            f"No work to sync for Task #{td.get('task_id')}: "
            f"{td.get('task_name')} (loop_strategy={loop_strategy}; "
            f"work queue is empty)"
        )

    # 2. Extract routing instructions
    path_keys = safe_parse(td.get('iter_path_keys'), [])
    query_keys = safe_parse(td.get('iter_query_keys'), [])
    static_path = safe_parse(td.get('static_path_params'), {})
    static_query = safe_parse(td.get('static_query_params'), {})

    # 3. Execution Loop
    for idx, val in enumerate(iter_list):
        if idx > 0:
            random_sleep(500,5000)

        # Clone the static parameters so we don't overwrite the original dictionary
        current_path = static_path.copy()
        current_query = static_query.copy()

        if val is not None:
            # Ensure the loop variable is iterable (handles single strings vs tuples)
            vals = val if isinstance(val, tuple) else (val,)

            # Map the loop values to their designated path or query keys
            for i, key in enumerate(path_keys):
                if i < len(vals): current_path[key] = vals[i]

            for i, key in enumerate(query_keys):
                if i < len(vals): current_query[key] = vals[i]

        # Call get_garmin_data with the authenticated GarminClient
        # The client is passed from extract_load_flatten via the executioner's
        # single login call — no separate auth needed here
        raw_json, error = get_garmin_data(
            client=client,
            endpoint=endpoint,
            path_params=current_path if current_path else None,
            query_params=current_query if current_query else None
        )

        # Handle Error / Logging Protocol
        if error:
            log_app_event(
                cat=f"Task #{td.get('task_id')}: {td.get('task_name')}",
                desc=f"Extraction Failure for : {val}",
                exec_time=elapsed_ms(t0),
                task_id=td.get('task_id'),
                data_event='Extraction Failure'
            )
            print(f"Error on {endpoint} [{val}]: {error}")
            continue

        if isinstance(raw_json, dict):
            all_json.append(raw_json)
        elif isinstance(raw_json, list):
            all_json.extend(raw_json)
        elif raw_json is not None:
            log_app_event(
                cat=f"Task #{td.get('task_id')}: {td.get('task_name')}",
                desc=f"Unexpected Payload for : {val}",
                exec_time=elapsed_ms(t0),
                task_id=td.get('task_id'),
                data_event=f'Unexpected response {raw_json}'
            )
            print(f"Bad JSON for {val}: {raw_json}")
        else:
            print(f"No JSON returned for {val}")

    return all_json


# Compat shim for DB dispatch until INT-35 migration script runs at PRD.
# Remove in a follow-up after migration confirmed.
extract_pirate_universal = extract_garmin_universal
