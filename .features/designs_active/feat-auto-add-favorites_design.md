---
feature-id: feat-auto-add-favorites
title: Auto-add-favorites
category: New Capability
status: in-progress
created: 2026-12-14
last-updated: 2026-12-14
surfaces: backend/pifitness/music/functions.py, music.playlist_isrcs
points: 5
request: .features/descriptions/feat-auto-add-favorites.md
---

# Design: Auto-add-favorites

## Resume Here
**progress:** 3/3 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `py:backend/pifitness/music/functions.py::auto_shuffle_playlists`: lineage shows upstream `get_spotify_client`, `playlist_upload`, `music.vw_playlist_shuffle_eligibility`, `music.vw_playlist_isrc_stats`; exact file `backend/pifitness/music/functions.py:248-315`; touches `auto_shuffle_playlists(list_id=None, limit_minutes=True)` and adds helper `sync_favorites_to_car_playlist(client)` `(new)`; nearest pattern `playlist_to_db(client=None, list_id=None)` in `backend/pifitness/music/functions.py:22-146`.
- `py:backend/pifitness/music/functions.py::playlist_to_db`: lineage shows it calls `sp.playlist_items`, `validate_playlist_payload`, `json_loading`, and `CALL staging.flatten_playlist_details()` which writes `music.playlist_isrcs`; exact file `backend/pifitness/music/functions.py:22-146`.
- `table:music.playlist_config`: queried once during design (`playlist_name = 'Car'`) to resolve the hard-coded target `CAR_PLAYLIST_ID = "1zhLhV1j8y08gIH387MA2p"` (`is_active = t`, `auto_shuffle = t`); not queried at runtime.
- `table:music.playlist_isrcs`: lineage shows columns `(playlist_id, isrc, track_order, updated_at_utc)`, populated by `staging.flatten_playlist_details` and queried by `music.vw_playlist_isrc_stats` and `GET /api/music/playlists/{playlist_id}/tracks`.
- `backend/pifitness/integrations/spotify/provider.py::get_spotify_token`: lines 195-205 already request `user-library-read`, `user-library-modify`, `playlist-modify-private`, `playlist-modify-public` scopes.
- Gotcha: `auto_shuffle_playlists` only shuffles playlists returned by `music.vw_playlist_shuffle_eligibility` unless `list_id` is passed; `playlist_to_db` sleeps 10s only between multiple playlists, so calling it with `list_id=car_id` has no inter-playlist sleep.

### Principles Alignment
- `docs/ARCHITECTURE.md` (backend): music domain logic lives in `backend/pifitness/music/functions.py` and DB queries in `backend/pifitness/music/queries.py`.
- `docs/INTEGRATION_PRINCIPLES.md` (integrations): reuse `get_spotify_client` and respect Spotify rate-limit checks and batching limits (50 for saved tracks, 100 for playlist add).

### Approach
1. Before the shuffle loop in `auto_shuffle_playlists(list_id=None, limit_minutes=True)` (when `list_id is None` or `list_id` is Car), call `sync_favorites_to_car_playlist(client)`.
2. Target the hard-coded `"Car"` parent playlist ID `1zhLhV1j8y08gIH387MA2p` (`CAR_PLAYLIST_ID`).
3. Fetch all saved track IDs (and ISRCs) from Spotify via `sp.current_user_saved_tracks` (paginated, limit 50). If none, return early.
4. Fetch current Car playlist tracks from Spotify (`sp.playlist_items`) to skip tracks already present on Spotify, and append only new track IDs via `sp.playlist_add_items` (batched by 100).
5. Run `playlist_to_db(client=client, list_id=car_playlist_id)` so Spotify playlist state is flattened into `music.playlist_isrcs` (and `music.all_tracks`).
6. Confirm each candidate track is present in both Spotify's Car playlist items and `music.playlist_isrcs` (by ISRC) for `car_playlist_id`.
7. Remove only confirmed tracks from Spotify Favorites via `sp.current_user_saved_tracks_delete` (batched by 50) and log an app event.
8. Continue `auto_shuffle_playlists` so `music.vw_playlist_isrc_stats` includes the newly synced Car tracks before uploading to `Car (a)`.

### Data and Migrations
- None

### API Changes
- None

## Acceptance Criteria
- [ ] AC-1: Like a track on Spotify Favorites, then run the `auto_shuffle_playlists` task -> the track is appended to the end of the `"Car"` playlist on Spotify and appears in the `"Car"` playlist's auto-shuffled child playlist (`Car (a)`) when Car is eligible for shuffle (covers B1)
  - auto: `python -m py_compile backend/pifitness/music/functions.py`
- [ ] AC-2: After `auto_shuffle_playlists` runs with a track in Spotify Favorites -> the track appears on both Spotify's `"Car"` playlist and in the local playlist-details page (`GET /api/music/playlists/{car_id}/tracks` / `music.playlist_isrcs`) before being removed from Spotify Favorites (covers B2, B3)
  - auto: `python -m py_compile backend/pifitness/music/functions.py`
- [ ] AC-3: Simulate or observe a failure where the track is not confirmed in both Spotify's `"Car"` playlist and `music.playlist_isrcs` -> the track remains in Spotify Favorites and is not deleted (covers B3)
  - auto: `python -m py_compile backend/pifitness/music/functions.py`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: When `auto_shuffle_playlists` runs, a new subroutine will pull your Spotify Favorites (Liked Songs), append them to the `"Car"` playlist before shuffling so they can be picked up by the auto-shuffled child playlist, sync `"Car"` to the local database, and remove those tracks from Favorites only after confirming they exist on both Spotify and in the local database (`music.playlist_isrcs`). Existing autoshuffle behavior for other playlists and non-removal of tracks from `"Car"` stay the same. I am assuming: scope is strictly B1 to B3 with no UI changes and no new API endpoints. Is this right? Default: yes, this is right.
  - **Answer:** correct.
  - **Decision:** Confirmed scope is B1-B3 as restated, with no UI or API changes.
  - **Rationale:** Any scope correction changes the architecture and acceptance criteria.
  - **Status:** resolved

- **OQ-2** How to identify the "Car" playlist
  - **Question:** Should the target playlist be matched by `playlist_name = 'Car'` (with `is_active = true`) in `music.playlist_config`, or should we add a configurable `auto_add_favorites` boolean column to `music.playlist_config`? Default: match `playlist_name = 'Car'` (active parent playlist in `music.playlist_config`).
  - **Answer:** Pull the currently named 'Car' playlist one time during development, and hard-code the playlist_id just for this playlist.
  - **Decision:** Hard-code the `"Car"` `playlist_id` (`1zhLhV1j8y08gIH387MA2p`) from `music.playlist_config` instead of querying by name or adding a config column.
  - **Rationale:** Adding a boolean column requires a database migration and UI/config support; matching by name needs no migration.
  - **Status:** resolved

- **OQ-3** When the favorites subroutine runs during `auto_shuffle_playlists`
  - **Question:** Should the favorites-to-Car subroutine run on every `auto_shuffle_playlists()` task run (when `list_id is None`, or when `list_id` is Car), or only when `"Car"` is in `music.vw_playlist_shuffle_eligibility` for that run? Default: run on every `auto_shuffle_playlists()` task run (when `list_id is None`, or when `list_id` is Car).
  - **Answer:** Always check for new favorites, but exit and stop processing the subroutine if there are no tracks in the favorites list (this is why we remove the tracks from favorites after adding)
  - **Decision:** Always run the favorites check on `auto_shuffle_playlists()` (when `list_id is None` or `list_id` is Car), and exit the subroutine early if Favorites is empty.
  - **Rationale:** Running on every task run ensures Favorites are moved into `"Car"` even if `"Car"` wasn't played since the last shuffle, whereas gating on eligibility defers moving Favorites until `"Car"` is eligible to shuffle.
  - **Status:** resolved

- **OQ-4** Duplicate tracks already in "Car"
  - **Question:** If a track in Spotify Favorites is already present in the `"Car"` playlist, should we skip re-adding it to `"Car"` and still remove it from Favorites once confirmed in `"Car"` on Spotify and in the local database? Default: yes, skip re-adding duplicates and remove from Favorites once confirmed.
  - **Answer:** yes, skip adding and remove it from the favorites.
  - **Decision:** Skip re-adding tracks already present in `"Car"`, and remove them from Favorites once confirmed in `"Car"` on Spotify and in `music.playlist_isrcs`.
  - **Rationale:** Prevents duplicate tracks in `"Car"` while still clearing Favorites for tracks already confirmed in `"Car"`.
  - **Status:** resolved

## Task Plan

### T01 Add local playlist ISRC lookup helper
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 1
- **Depends-on:** none
- **Traces-to:** AC-2, AC-3
- **Anchors:**
  - `modify`: `backend/pifitness/music/queries.py` `add_isrc_to_local_playlist`
  - `read`: `backend/pifitness/music/queries.py` `get_rating_eligible_count`
- **Detail:** Add a query helper that returns the set of ISRCs currently stored in `music.playlist_isrcs` for a given `playlist_id` so the sync subroutine can confirm local database membership before deleting from Spotify Favorites.
  Interface: `get_playlist_isrcs(playlist_id: str) -> set[str]` returns the set of non-null `isrc` strings in `music.playlist_isrcs` for `playlist_id`.
  Finding: `music.playlist_isrcs` has columns `(playlist_id, isrc, track_order, updated_at_utc)`.
  Finding: `sql_to_list` from `pifitness.core.db` is already imported at line 11 of `backend/pifitness/music/queries.py`.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/queries.py
- **Status:** complete

### T02 Add sync_favorites_to_car_playlist subroutine
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** T01
- **Traces-to:** AC-1, AC-2, AC-3
- **Anchors:**
  - `modify`: `backend/pifitness/music/functions.py` `playlist_to_db`
  - `planned` <- T01 `backend/pifitness/music/queries.py` `get_playlist_isrcs(playlist_id: str) -> set[str]`
  - `read`: `backend/pifitness/integrations/spotify/provider.py` `get_spotify_token`
- **Detail:** Add `CAR_PLAYLIST_ID = "1zhLhV1j8y08gIH387MA2p"` and `sync_favorites_to_car_playlist(client)` in `backend/pifitness/music/functions.py` to pull paginated Spotify Favorites, append only non-duplicate tracks to `"Car"`, sync `"Car"` to Postgres via `playlist_to_db`, and delete from Favorites only tracks confirmed in both Spotify `"Car"` items and `music.playlist_isrcs`. Return early without modifying Spotify or DB if Favorites is empty.
  Interface: `sync_favorites_to_car_playlist(client) -> dict` returns summary counts (`added`, `skipped`, `removed`) or exits early when Favorites is empty or client is missing.
  Finding: `backend/pifitness/music/queries.py` imports `elo_update` from `pifitness.music.functions` at top level, so import `get_playlist_isrcs` lazily inside `sync_favorites_to_car_playlist` to avoid a circular import.
  Finding: `sp.current_user_saved_tracks(limit=50)` and `sp.current_user_saved_tracks_delete(tracks=...)` are capped at 50 items per call; `sp.playlist_add_items` is capped at 100.
  Finding: `playlist_to_db(client=client, list_id=CAR_PLAYLIST_ID)` flattens Spotify items into `music.playlist_isrcs` via `staging.flatten_playlist_details()` with no inter-playlist sleep when given a single `list_id`.
  Finding: Confirm each candidate track by checking its `track_id` in fresh `sp.playlist_items(CAR_PLAYLIST_ID)` results AND its `isrc` in `get_playlist_isrcs(CAR_PLAYLIST_ID)` before deleting from Favorites.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/functions.py
- **Status:** complete

### T03 Wire favorites sync into auto_shuffle_playlists
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** T02
- **Traces-to:** AC-1, AC-2, AC-3
- **Anchors:**
  - `modify`: `backend/pifitness/music/functions.py` `auto_shuffle_playlists`
  - `planned` <- T02 `backend/pifitness/music/functions.py` `sync_favorites_to_car_playlist(client) -> dict`
- **Detail:** Update `auto_shuffle_playlists(list_id=None, limit_minutes=True)` to acquire the Spotify client and call `sync_favorites_to_car_playlist(client)` before the shuffle eligibility early-return and shuffle loop whenever `list_id is None` or `list_id == CAR_PLAYLIST_ID`. Keep existing shuffle behavior and error logging unchanged for all playlists.
  Finding: Currently `auto_shuffle_playlists` (`backend/pifitness/music/functions.py:248-266`) checks `if not playlists: return` before calling `get_spotify_client(None)`; moving client acquisition and the `sync_favorites_to_car_playlist(client)` call before that return ensures Favorites are always checked even when no playlists are eligible for shuffle.
  Finding: `auto_shuffle_playlists` already logs and returns early when `client.get("client") is None`.
- **Verify:** C:\users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/functions.py
- **Status:** complete
