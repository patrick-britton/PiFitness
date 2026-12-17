---
feature-id: feat-automatic-recommendations
title: Automatic Recommendations
category: New Capability
status: in-progress
created: 2026-12-15
last-updated: 2026-12-16
surfaces: music.playlist_config, music.playlist_relationships, music.all_tracks, music.all_artists, music.ratings, music.track_recommendations, music.track_recommendation_decisions, music.playlist_recommendation_exclusions, NowPlayingView.tsx, PlaylistShuffleView.tsx, backend_tasks.py
points: 32
request: .features/descriptions/feat-automatic-recommendations.md
---

# Design: Automatic Recommendations

## Resume Here
**progress:** 13/13 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `music.playlist_config`: [lineage] `make_recs boolean` column already exists; updated via `reconcile_shuffle_flags` (`backend/pifitness/music/functions.py:236-316`) and `shuffle_flags` (`POST /api/music/shuffle/flags`).
- `music.playlist_relationships`: [lineage] links `parent_playlist_id`, `child_playlist_id`, `child_playlist_type` (`'recommendation'`); populated by `ensure_playlist_relationships(client)` (`backend/pifitness/music/functions.py:191-233`) from `music.missing_relationships`.
- `music.all_tracks` & `music.all_artists`: [lineage] Spotify master tables keyed by `track_id` (`track_isrc`, `artist_id`) and `artist_id`; no external enrichment columns or `enrich` schema exist yet (pattern: `C:\Users\rickb\Downloads\spotify recommendations\README.md`).
- `music.ratings`: [lineage] stores `(playlist_id, isrc, elo_rating, rating_count, wins, losses)` used to score candidate similarity and artist affinity.
- `music.track_recommendations`: [lineage] dynamic table read by `resolve_now_playing` (`backend/pifitness/music/functions.py:615-812`) and deleted from by `remove_recommendation(playlist_id: str, isrc: str)` (`backend/pifitness/music/queries.py:423-436`).
- `music.track_recommendation_decisions`: [lineage] learning log (`was_promoted`, `elo_track_*`, `*_snap` columns). Gotcha: `record_recommendation_decision(playlist_id: str, isrc: str, was_promoted: bool)` (`backend/pifitness/music/queries.py:388-421`, duplicated in `functions.py:822-844`) currently inserts into `music.track_recommendations` instead of `music.track_recommendation_decisions`.
- `music.playlist_recommendation_exclusions`: [lineage] stores rejected `(playlist_id, isrc, elo_track_predicted, decision_timestamp)`; written by `add_soft_rejection_exclusion` (`backend/pifitness/music/queries.py:558-577`).
- `NowPlayingView.tsx::ContextControls`: [lineage] `frontend/pifitness/src/app/music/components/NowPlayingView.tsx:162-257` already renders `Promote`, `Soft Reject`, and `Hard Reject` when `relationshipType === 'recommendation'`, wired to `POST /api/music/now-playing/promote`, `soft-reject`, `hard-reject` (`backend/pifitness/music/router.py:519-633`).
- `backend_tasks.py::nightly_maintenance` & `ultimate_task_executioner_v2.py`: [lineage] `backend/pifitness/worker/ultimate_task_executioner_v2.py` dispatches scheduled `tasks.vw_task_info` Python jobs; `playlist_upload(client, list_id, track_list)` (`backend/pifitness/music/functions.py:166-189`) replaces Spotify playlist tracks.

### Principles Alignment
- `docs/DATABASE_PRINCIPLES.md`: additive migrations for enrichment raw/crosswalk/snapshot tables.
- `docs/INTEGRATION_PRINCIPLES.md`: per-host <= 1 req/s throttling, exponential backoff on 429/5xx, graceful degradation when optional keys are absent.
- `docs/ARCHITECTURE.md`: keep business logic in `music/` services/modules, worker tasks in `worker/`.
- `docs/UI_PRINCIPLES.md`: Now Playing controls and Playlist Config (`PlaylistShuffleView.tsx`) mobile-friendly selection/preview controls.

### Approach
- Add `enrich` schema tables (crosswalk `track_xref`/`artist_xref`, `enrichment_raw`, flattened tags/similarity, and `*_stats_snapshot` for weekly popularity).
- Implement free-API enrichment client for keyless sources (MusicBrainz, ListenBrainz, Deezer, TheAudioDB) plus Discogs (registered `discogs` service), excluding Last.fm, with <= 1 req/s per-host limiter and exponential backoff.
- Add nightly worker job: queue un-enriched tracks/artists from `make_recs=true` playlists (basic once, popularity >= 7 days), cap at 100 tracks/night (or 500 when batch >= 5 is supported), then for each playlist whose `(r)` child playlist has < 50 tracks, score candidates into `music.track_recommendations` (`elo_track_linear` / `elo_track_predicted` from external similarity, artist ELO, tag overlap, popularity; no/low-weight musicality), excluding existing, excluded, and decided tracks, and push top 50 via `playlist_upload`.
- Keep Promote / Soft Reject / Hard Reject in `NowPlayingView.tsx` (shown only for recommendation playlists) and fix `record_recommendation_decision` insert target bug.
- Update `reconcile_shuffle_flags` to create the `<Playlist Name> (r)` child playlist on Spotify and `music.playlist_relationships` when `make_recs` is enabled for the first time, add `GET /api/music/recommendations/preview`, and update `PlaylistShuffleView.tsx` to collapse unselected playlists behind an `×` back button and toggle between Auto Shuffle and Recommendations previews when both are selected.

### Data and Migrations
- Additive migration creating `enrich` schema tables (`enrichment_raw`, `track_xref`, `artist_xref`, flattened tag/similarity tables, `*_stats_snapshot`) and registering the nightly task in `tasks`.

### API Changes
- Add `GET /api/music/recommendations/preview?playlist_id=<id>` returning current `music.track_recommendations` rows (and `(r)` `targetPlaylistId`) for the Playlist Config preview toggle. Existing `POST /api/music/now-playing/promote`, `soft-reject`, `hard-reject`, and `POST /api/music/shuffle/flags` endpoints are reused/extended.

## Acceptance Criteria
- [ ] AC-1: Run nightly enrichment for a playlist with `make_recs=true` -> un-enriched tracks and their artists on that playlist are enriched with genre, tag, similarity, and popularity data from MusicBrainz, ListenBrainz, Deezer, TheAudioDB, and Discogs (no Last.fm) stored in `enrich` tables, respecting <= 1 req/s and exponential backoff on 429/5xx (covers B1, B2, B7, B8)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m pytest tests/ -m "not slow and not integration and not live" -q`
- [ ] AC-2: Re-run nightly enrichment on already-enriched tracks -> basic enrichment is skipped if already present, popularity snapshot is refreshed at most once per 7 days, and at most 100 tracks (or 500 for batch >= 5 endpoints) are processed per nightly run (covers B3, B4)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m pytest tests/ -m "not slow and not integration and not live" -q`
- [ ] AC-3: Run recommendation generation for any `make_recs=true` playlist -> playlists whose `(r)` child playlist already has 50 tracks exit early; otherwise `music.track_recommendations` is populated with scored candidates (external similarity, highly rated artist tracks, predicted ELO) not already on the playlist or excluded/decided, and the top 50 ISRCs are pushed to the `(r)` child playlist on Spotify (covers B5, B7, B9)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m pytest tests/ -m "not slow and not integration and not live" -q`
- [ ] AC-4: Play a track from a `(r)` recommendation child playlist in Now Playing at 360x740 and 448x875 -> Promote, Soft Reject, and Hard Reject controls appear only during recommendation playlist playback; Promote adds to parent playlist and records `was_promoted=true` in `music.track_recommendation_decisions`; Soft Reject records exclusion without skipping; Hard Reject records `was_promoted=false` and skips track; next refresh removes promoted/rejected tracks from `(r)` and never re-recommends them (covers B6)
  - auto: `npx tsc --noEmit`
- [ ] AC-5: In Playlist Config (`PlaylistShuffleView.tsx`, including mobile/portrait), clicking a playlist hides all other playlists and shows an `×` button to return; checking `Generate Rec` (`make_recs`) for the first time creates `<Playlist Name> (r)` with a `'recommendation'` row in `music.playlist_relationships`; when both `Auto Shuffle` and `Generate Rec` are checked, the user can toggle the preview between the autoshuffled order and the current recommendations
  - auto: `npx tsc --noEmit`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: Playlists configured with `make_recs=true` will nightly enrich their tracks and artists from free public music APIs (basic data once, popularity monthly, 20-30 tracks/night), score and populate candidate recommendations into `music.track_recommendations` using your ELO ratings, and push the top 50 to each playlist's `(r)` child playlist. From Now Playing, promoting or rejecting a recommended track records the decision so it is not recommended again and feeds future scoring, while autoshuffling and all other UI screens stay unchanged. I am assuming: scope is exactly B1 through B9, no paid APIs, and no UI changes outside Now Playing. Is this right? Default: yes, this is right.
  - **Answer:** correct
  - **Decision:** Confirmed: scope is B1-B9, no paid APIs, no UI changes outside Now Playing.
  - **Rationale:** Scope, boundaries, or affected surfaces change if any part of this summary is wrong.
  - **Status:** resolved

- **OQ-2** Now Playing recommendation buttons
  - **Question:** `NowPlayingView.tsx` and `music/router.py` already have three recommendation buttons (`Promote`, `Soft Reject`, `Hard Reject`), while B6 mentions two buttons (add to parent playlist, and reject). Should we keep the existing three buttons (`Promote`, `Soft Reject`, `Hard Reject`) and fix the `record_recommendation_decision` insert-target bug, or consolidate to two buttons (`Promote` and `Reject`)? Default: keep the existing three buttons (`Promote`, `Soft Reject`, `Hard Reject`) and fix `record_recommendation_decision`.
  - **Answer:** keep the three but ensure they show only during the playback of a recommendation playlist. Soft reject is a reject, but allows the song to keep playing on spotify. hard reject skips the song as well as rejecting it. 
  - **Decision:** Keep Promote, Soft Reject, and Hard Reject (shown only during recommendation playlist playback); Soft Reject excludes without skipping, Hard Reject records decision and skips track; fix record_recommendation_decision insert target.
  - **Rationale:** Changes `NowPlayingView.tsx::ContextControls`, `music/router.py`, and AC-4 behavior.
  - **Status:** resolved

- **OQ-3** External enrichment sources and API keys
  - **Question:** The reference code supports MusicBrainz, ListenBrainz, Deezer, and TheAudioDB (no personal keys needed), plus Last.fm (`LASTFM_API_KEY`) and Discogs (`DISCOGS_TOKEN`). Should we enable MusicBrainz, ListenBrainz, Deezer, and TheAudioDB by default, and enable Last.fm/Discogs automatically when their env keys are present in `backend/.env`? Default: yes, enable keyless sources always and Last.fm/Discogs when keys are configured.
  - **Answer:** I've just learned Last.fm requires a paid account to generate a token, so it's out. Discogs is registered and logged as the discogs service in the libary. Enable keyless sources everywhere possible. 
  - **Decision:** Exclude Last.fm; enable keyless sources (MusicBrainz, ListenBrainz, Deezer, TheAudioDB) and Discogs via the existing discogs service.
  - **Rationale:** Determines which API adapters are implemented and required in `backend/.env`.
  - **Status:** resolved

- **OQ-4** Nightly enrichment batch size
  - **Question:** B4 specifies processing 20-30 songs nightly. Should the nightly enrichment job cap at 25 tracks per run (plus their un-enriched artists), configurable via environment/task settings? Default: 25 tracks per nightly run.
  - **Answer:** Let's raise the cap to 100 songs per night -- this is assuming we cannot batch and must process 1 track at a time and must never query faster than 1 api call per second. If we can batch requests, then we can raise to 500 songs per night (assuming at least 5 songs/artists per batch). For tracks already enriched, do not check popularity more than once per week.
  - **Decision:** Cap nightly enrichment at 100 tracks/night (or 500/night for batch >= 5 endpoints) at <= 1 req/sec per host; refresh popularity at most once per 7 days.
  - **Rationale:** Sets the exact nightly cap and AC-2 verification threshold.
  - **Status:** resolved

- **OQ-5** Recommendation scoring model
  - **Question:** `music.track_recommendations` has columns for linear, random forest, neural net, and pairwise ELO predictions. For this feature, should we start with a weighted heuristic + linear regression model (`elo_track_linear` / `elo_track_predicted`) using neighbor similarity, artist ELO, tag overlap, and popularity, or also train random forest and neural net models? Default: start with weighted heuristic + linear regression (`elo_track_linear` / `elo_track_predicted`).
  - **Answer:** Those columns were for when we would generate our own models based on musicality. I don't know if you would plan to incorporate musicality again, but if so, it should be a low-weight compared to whatever other similarity and popularity metrics we get from the external services.
  - **Decision:** Score recommendations using external similarity, artist ELO, tag overlap, and popularity (elo_track_linear / elo_track_predicted); omit or low-weight legacy musicality features.
  - **Rationale:** Determines model complexity, dependencies on the Pi, and which columns are populated in `music.track_recommendations`.
  - **Status:** resolved

- **OQ-6** Child recommendation playlist refresh cadence
  - **Question:** Should recomputing `music.track_recommendations` and pushing the top 50 tracks to each `(r)` child playlist via `playlist_upload` run nightly right after the enrichment batch? Default: yes, run nightly after enrichment.
  - **Answer:** It should attempt to run nightly, but if it detects 50 tracks already on the recommendations playlist (nothing has been promoted or rejected during the day), then it can exit early with no new generation or playlist population.
  - **Decision:** Run recommendation generation nightly after enrichment, exiting early for any playlist whose (r) child playlist already has 50 tracks.
  - **Rationale:** Determines worker scheduling and when promoted/rejected tracks disappear from the Spotify `(r)` playlist.
  - **Status:** resolved

## Task Plan

### T01 Add enrich schema migration and nightly task registration
- **Surface:** database
- **Skill:** postgres
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-1, AC-2, AC-3
- **Anchors:**
  - `create`: `deploy/migrations/20261215000000_create_enrich_schema.sql`
  - `pattern`: `deploy/migrations/20261214093000_fix_playlist_header_flatten_guard.sql`
- **Detail:** Create an additive SQL migration adding the `enrich` schema (`enrichment_raw`, `track_xref`, `artist_xref`, flattened tag/similarity tables, `track_stats_snapshot`, `artist_stats_snapshot`) with a `COMMENT` on every table and column, and registering the nightly recommendation task in `tasks`.
  - Finding: Follow `deploy/migrations/YYYYMMDDHHMMSS_*.sql` naming and `docs/DATABASE_PRINCIPLES.md` additive-only rules.
  - Finding: Crosswalk tables key on Spotify `track_id` / `artist_id` so they join cleanly to `music.all_tracks` and `music.all_artists`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe tools/db/dev_reset.py
- **Status:** complete

### T02 Create rate-limited HTTP client and MusicBrainz/ListenBrainz adapters
- **Surface:** integration
- **Skill:** python
- **Points:** 3
- **Depends-on:** none
- **Traces-to:** AC-1
- **Anchors:**
  - `create`: `backend/pifitness/integrations/enrichment_client.py`
  - `pattern`: `backend/pifitness/integrations/spotify/provider.py`
- **Detail:** Implement a per-host <= 1 req/s throttled HTTP client with exponential backoff on 429/5xx (honoring `Retry-After`) plus MusicBrainz (ISRC/Spotify-URL/name match) and ListenBrainz (single + batch popularity/similarity) adapters.
  - Interface: `request_json(host_key: str, method: str, url: str, **kwargs) -> tuple[int, dict | None]` — rate-limited HTTP JSON call with exponential backoff on 429/5xx.
  - Interface: `musicbrainz_track(track: dict, ids: dict) -> dict` — resolve MBID, tags, genres, and releases via ISRC then cleaned title/artist.
  - Interface: `musicbrainz_artist(artist: dict, ids: dict) -> dict` — resolve artist MBID, links (Discogs/Wikidata), and tags via Spotify URL or name.
  - Interface: `listenbrainz_popularity_batch(mbids: list[str], entity_type: str) -> dict` — batch-fetch popularity (>= 5 MBIDs per call) from ListenBrainz.
  - Finding: MusicBrainz requires a contact User-Agent and strict <= 1 req/s throttling; 404 means not found rather than error.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/integrations/enrichment_client.py
- **Status:** complete

### T03 Create Deezer, TheAudioDB, and Discogs enrichment orchestrator
- **Surface:** integration
- **Skill:** python
- **Points:** 3
- **Depends-on:** T02
- **Traces-to:** AC-1
- **Anchors:**
  - `create`: `backend/pifitness/integrations/enrichment.py`
  - `planned` <- T02 `backend/pifitness/integrations/enrichment_client.py` `request_json(host_key: str, method: str, url: str, **kwargs) -> tuple[int, dict | None]`
  - `read`: `backend/pifitness/integrations/_common.py` `load_api_credentials`
- **Detail:** Implement Deezer, TheAudioDB, and Discogs adapters (excluding Last.fm) using the shared rate-limited client, and expose the uniform `enrich_track`, `enrich_artist`, and `enrich_tracks_batch` orchestrators.
  - Interface: `enrich_track(track: dict, ids: dict, dynamic_only: bool = False) -> dict` — fetch track metadata/popularity across enabled sources and return a uniform envelope.
  - Interface: `enrich_artist(artist: dict, ids: dict, dynamic_only: bool = False) -> dict` — fetch artist metadata/popularity across enabled sources and return a uniform envelope.
  - Interface: `enrich_tracks_batch(tracks: list[dict]) -> dict[str, dict]` — batch-fetch popularity where supported (>= 5 items/call).
  - Finding: Load Discogs credentials via `load_api_credentials('discogs')` in `backend/pifitness/integrations/_common.py`; degrade gracefully if absent.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/integrations/enrichment.py
- **Status:** complete

### T04 Add enrichment persistence and freshness queries
- **Surface:** backend
- **Skill:** postgres
- **Points:** 2
- **Depends-on:** T01
- **Traces-to:** AC-1, AC-2
- **Anchors:**
  - `create`: `backend/pifitness/music/enrichment_store.py`
  - `read`: `backend/pifitness/core/db.py` `qec`
  - `pattern`: `backend/pifitness/music/queries.py`
- **Detail:** Add DB helpers to queue un-enriched tracks/artists from `make_recs=true` playlists, skip basic enrichment when already stored, refresh popularity snapshots only when >= 7 days old, and persist raw JSON, crosswalk IDs, flattened tags/similarity, and stats snapshots.
  - Interface: `get_enrichment_queue(limit: int = 100, batch_limit: int = 500) -> dict` — return `basic_tracks`, `basic_artists`, and `popularity_tracks` needing enrichment or >= 7 day refresh.
  - Interface: `store_enrichment_result(entity_type: str, spotify_id: str, result: dict, dynamic_only: bool = False) -> None` — upsert crosswalk, `enrichment_raw`, flattened tables, and `*_stats_snapshot`.
  - Finding: Source candidate tracks/artists dynamically from playlists where `music.playlist_config.make_recs = true`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/enrichment_store.py
- **Status:** complete

### T05 Implement nightly enrichment runner
- **Surface:** backend
- **Skill:** python
- **Points:** 3
- **Depends-on:** T03, T04
- **Traces-to:** AC-1, AC-2
- **Anchors:**
  - `create`: `backend/pifitness/music/enrichment_job.py`
  - `planned` <- T03 `backend/pifitness/integrations/enrichment.py` `enrich_track(track: dict, ids: dict, dynamic_only: bool = False) -> dict`
  - `planned` <- T04 `backend/pifitness/music/enrichment_store.py` `get_enrichment_queue(limit: int = 100, batch_limit: int = 500) -> dict`
- **Detail:** Orchestrate the nightly enrichment batch, enforcing the 100-track single-request cap (or 500-track cap for batch >= 5 endpoints) and 7-day popularity cadence, and logging progress via `log_app_event`.
  - Interface: `run_nightly_enrichment(single_cap: int = 100, batch_cap: int = 500) -> dict` — run basic + weekly popularity enrichment and return counts processed.
  - Finding: Basic enrichment runs once per track/artist; popularity refresh runs at most once per 7 days.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/enrichment_job.py
- **Status:** complete

### T06 Implement recommendation candidate discovery and Spotify ISRC resolution
- **Surface:** backend
- **Skill:** python
- **Points:** 3
- **Depends-on:** T04
- **Traces-to:** AC-3
- **Anchors:**
  - `create`: `backend/pifitness/music/rec_candidates.py`
  - `read`: `backend/pifitness/music/queries.py` `get_playlist_isrcs`
  - `read`: `backend/pifitness/integrations/spotify/provider.py` `get_spotify_client`
- **Detail:** Discover candidate tracks for a `make_recs=true` playlist from `enrich` similar-track/similar-artist/artist-top-tracks data, resolve external candidates to Spotify track IDs and ISRCs when needed, and filter out tracks already on the playlist, excluded, or previously decided.
  - Interface: `collect_candidates_for_playlist(playlist_id: str, sp=None) -> list[dict]` — return deduplicated, un-owned candidate dicts with ISRC, track URI/ID, artist ELO, neighbor similarity, tag overlap, and popularity features.
  - Finding: Exclude ISRCs already in `music.playlist_isrcs`, `music.playlist_recommendation_exclusions`, or `music.track_recommendation_decisions` for that parent playlist.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/rec_candidates.py
- **Status:** complete

### T07 Implement recommendation ELO scoring and child playlist sync
- **Surface:** backend
- **Skill:** python
- **Points:** 3
- **Depends-on:** T05, T06
- **Traces-to:** AC-3
- **Anchors:**
  - `create`: `backend/pifitness/music/recommender.py`
  - `planned` <- T06 `backend/pifitness/music/rec_candidates.py` `collect_candidates_for_playlist(playlist_id: str, sp=None) -> list[dict]`
  - `read`: `backend/pifitness/music/functions.py` `playlist_upload`
- **Detail:** For each `make_recs=true` playlist, exit early if its `(r)` child playlist already has 50 tracks; otherwise score candidates into `music.track_recommendations` (`elo_track_linear`, `elo_track_predicted`) from external similarity, artist ELO, tag overlap, and popularity, and push the top 50 via `playlist_upload`.
  - Interface: `refresh_all_recommendations(client=None) -> dict` — generate recommendations and sync `(r)` child playlists for all `make_recs=true` playlists.
  - Finding: Use `ensure_playlist_relationships` if a `make_recs=true` playlist is missing its `(r)` child playlist in `music.playlist_relationships`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/recommender.py
- **Status:** complete

### T08 Wire nightly enrichment and recommendation job into worker
- **Surface:** backend
- **Skill:** python
- **Points:** 3
- **Depends-on:** T05, T07
- **Traces-to:** AC-1, AC-2, AC-3
- **Anchors:**
  - `modify`: `backend/pifitness/worker/backend_tasks.py` `nightly_maintenance`
  - `planned` <- T05 `backend/pifitness/music/enrichment_job.py` `run_nightly_enrichment(single_cap: int = 100, batch_cap: int = 500) -> dict`
  - `planned` <- T07 `backend/pifitness/music/recommender.py` `refresh_all_recommendations(client=None) -> dict`
- **Detail:** Add a `nightly_recommendations()` entry point in `backend_tasks.py` (callable by `ultimate_task_executioner_v2.py` via `tasks.vw_task_info`) that runs `run_nightly_enrichment()` followed by `refresh_all_recommendations()`.
  - Finding: `ultimate_task_executioner_v2.py` dispatches `run_python` callables configured in `tasks.vw_task_info`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/worker/backend_tasks.py
- **Status:** complete

### T09 Fix record_recommendation_decision insert target bug
- **Surface:** backend
- **Skill:** postgres
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-4
- **Anchors:**
  - `modify`: `backend/pifitness/music/queries.py` `record_recommendation_decision`
  - `modify`: `backend/pifitness/music/functions.py` `record_recommendation_decision`
  - `read`: `backend/pifitness/music/router.py` `now_playing_promote`
- **Detail:** Fix `record_recommendation_decision` in both `queries.py` and `functions.py` so it inserts into `music.track_recommendation_decisions` (matching `elo_track_rf`, `artist_elo_snap`, `genre_elo_snap`, `popularity_snap`, `was_promoted`, `model_version`, `notes`) instead of `music.track_recommendations`.
  - Finding: `queries.py:420` and `functions.py:841` currently run `INSERT INTO music.track_recommendations SELECT ... FROM music.track_recommendations`, which fails/miswrites decisions.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/queries.py backend/pifitness/music/functions.py
- **Status:** complete

### T10 Verify Now Playing recommendation controls and exclusion behavior
- **Surface:** frontend
- **Skill:** react
- **Points:** 1
- **Depends-on:** T09
- **Traces-to:** AC-4
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/music/components/NowPlayingView.tsx` `ContextControls`
  - `read`: `frontend/pifitness/src/app/music/components/NowPlayingView.tsx` `getContextMode`
- **Detail:** Confirm `ContextControls` renders `Promote`, `Soft Reject`, and `Hard Reject` strictly when `getContextMode(track) === 'recommendation'` with responsive layout at 360x740 and 448x875, and disables buttons while `actionInProgress` is active to prevent duplicate submissions.
  - Finding: `ContextControls` in `NowPlayingView.tsx:193-217` already renders the three buttons; add `disabled={Boolean(actionInProgress)}` guard if missing and keep all other UI unchanged.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T11 Create (r) child playlist when Generate Rec is enabled in Playlist Config
- **Surface:** backend
- **Skill:** python
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-5
- **Anchors:**
  - `modify`: `backend/pifitness/music/functions.py` `reconcile_shuffle_flags`
  - `modify`: `backend/pifitness/music/router.py` `shuffle_flags`
- **Detail:** Extend `reconcile_shuffle_flags` in `functions.py` so that when `make_recs=True`, if no `'recommendation'` child exists in `music.playlist_relationships` for `playlist_id`, it creates `"<playlist_name> (r)"` on Spotify via `gen_playlist`, inserts it into `music.playlist_config` (`ON CONFLICT (playlist_id) DO NOTHING`), and inserts `(playlist_id, new_id, 'recommendation')` into `music.playlist_relationships` (matching `ensure_playlist_relationships`). Keep `reconcile_shuffle_flags` return value backwards-compatible and include `recPlaylistId` in `/shuffle/flags` response if present.
  - Finding: `reconcile_shuffle_flags` (`functions.py:236-316`) currently only creates `"(a)"` for `auto_shuffle`/`manual_shuffle` and leaves `make_recs` without a child playlist until nightly `ensure_playlist_relationships`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/functions.py backend/pifitness/music/router.py
- **Status:** complete

### T12 Add recommendations preview endpoint for Playlist Config
- **Surface:** backend
- **Skill:** postgres
- **Points:** 2
- **Depends-on:** T07
- **Traces-to:** AC-5
- **Anchors:**
  - `modify`: `backend/pifitness/music/router.py` `shuffle_preview`
  - `read`: `backend/pifitness/music/recommender.py` `_persist_recommendations`
  - `read`: `backend/pifitness/music/queries.py` `sql_to_dict`
- **Detail:** Add `GET /api/music/recommendations/preview` (`playlist_id: str`) in `backend/pifitness/music/router.py` querying `music.track_recommendations` (joined with `music.all_artists` / `music.playlist_relationships` for artist name and `'recommendation'` `targetPlaylistId`), ordered by `elo_track_predicted DESC NULLS LAST, popularity DESC NULLS LAST` (limit 50), returning `{rows, count, targetPlaylistId}`.
  - Finding: `music.track_recommendations` stores `isrc`, `artist_id`, `artist_elo`, `track_name_clean`, `popularity`, `elo_track_linear`, and `elo_track_predicted` per `playlist_id`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/router.py
- **Status:** complete

### T13 Update Playlist Config UI for mobile collapse and recommendations preview toggle
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T11, T12
- **Traces-to:** AC-5
- **Anchors:**
  - `modify`: `frontend/pifitness/src/lib/types/music.ts` `ShufflePreviewRow`
  - `modify`: `frontend/pifitness/src/lib/api-client.ts` `getShufflePreview`
  - `modify`: `frontend/pifitness/src/app/music/components/PlaylistShuffleView.tsx` `PlaylistShuffleView`
- **Detail:** In `PlaylistShuffleView.tsx`: (1) when `selectedPlaylistId` is set, hide all other playlist cards and render an `×` button beside the selected playlist to deselect and return to the full list; (2) when both `autoShuffle` and `makeRecs` are checked, render a preview mode toggle (`Auto Shuffle` / `Recommendations`), and when `Recommendations` is selected (or only `makeRecs` is active), fetch `GET /api/music/recommendations/preview?playlist_id=...` via `API.music.getRecommendationsPreview` and display the current recommended tracks (`#`, Song, Predicted ELO, Artist ELO, Popularity) or an empty-state message.
  - Finding: `PlaylistShuffleView.tsx:491-505` currently renders all `rows` even after selection, pushing options and preview far below the fold on mobile.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete
