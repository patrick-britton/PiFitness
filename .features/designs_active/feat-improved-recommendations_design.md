---
feature-id: feat-improved-recommendations
title: Improved Recommendations
category: New Capability
status: in-progress
created: 2026-12-31
last-updated: 2026-12-31
surfaces: /music (Playlist Config recommendations preview), GET /api/music/recommendations/preview, POST /api/music/recommendations/promote (new), POST /api/music/recommendations/soft-reject (new), music.track_recommendations, music.playlist_recommendation_exclusions, music.track_recommendation_decisions, music.playlist_isrcs, music.ratings, recommender.py
points: 9
request: .features/descriptions/feat-improved-recommendations.md
---

# Design: Improved Recommendations

## Resume Here
**progress:** 5/5 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `py:backend/pifitness/music/recommender.py::refresh_all_recommendations` — lineage: writes `music.track_recommendations` via `_persist_recommendations`; called by `backend_tasks.py::populate_recommendations` / `nightly_recommendations`. Constants: `_RECOMMENDATION_TARGET_COUNT = 50`, `_MAX_POST_RANK_SPOTIFY_LOOKUPS = 100`. Gotcha: currently deduplicates only by `seen_isrcs`; no artist or album count cap exists.
- `py:backend/pifitness/music/rec_candidates.py::collect_candidates_for_playlist`, `_get_artist_elo_map(playlist_id)`, `_enrich_candidate_features`, & `resolve_candidate_spotify(candidate, sp)` — lineage: feeds `refresh_all_recommendations`. Gotcha: candidate dicts do not currently carry `album_id`; `music.all_tracks` has `album_id` (confirmed in `queries.py`), and Spotipy track payload returns `album.id`. Gotcha: `_get_artist_elo_map` only returns `AVG(r.elo_rating)` for artists already in `music.ratings` (local then global); any unrated artist or candidate with `artist_id=None` falls back to `playlist_avg_elo` (or `1500.0` if the playlist has no ratings), ignoring the seed track/artist's ELO.
- `endpoint:GET /api/music/recommendations/preview` (`backend/pifitness/music/router.py:1019-1081`, `recommendations_preview(playlist_id: str)`) — lineage: reads `music.playlist_relationships`, `music.track_recommendations`, `music.all_artists`. Returns `rows` (`position`, `trackName`, `artistName`, `trackArtist`, `isrc`, `predictedElo`, `artistElo`, `popularity`), `count`, `targetPlaylistId`. Does not currently return `trackId`.
- `py:backend/pifitness/music/router.py::now_playing_promote` (`:531-577`) & `now_playing_soft_reject` (`:581-610`) — nearest pattern for promoting and soft-rejecting a recommendation. Helpers reused: `add_isrc_to_local_playlist(playlist_id, isrc)`, `record_recommendation_decision(playlist_id, isrc, was_promoted)`, `remove_recommendation(playlist_id, isrc)`, `add_into_current_ratings(playlist_id, isrc, current_elo)`, `add_soft_rejection_exclusion(playlist_id, isrc, current_elo)` in `backend/pifitness/music/queries.py`, plus `_remove_track_from_rec_playlist` and `get_spotify_client_for_music`.
- `component:frontend/pifitness/src/app/music/components/PlaylistShuffleView.tsx::PlaylistShuffleView` (`:154-762`) — lineage: rendered by `/music` (`MusicPage`). Recommendation preview is currently a `<table>` rendered when `effectivePreviewMode === 'recommendations'`.
- `frontend/pifitness/src/lib/api-client.ts` (`API.music.getRecommendationsPreview`, `promoteTrack`, `softRejectTrack`) & `frontend/pifitness/src/lib/types/music.ts` (`RecommendationPreviewRow`, `RecommendationPreviewResponse`) — pattern for music API client calls and types.
- `table:music.track_recommendations`, `table:music.playlist_recommendation_exclusions`, `table:music.track_recommendation_decisions`, `table:music.playlist_isrcs`, `table:music.ratings` — all existing; no new tables or columns.

### Principles Alignment
- Backend: `docs/ARCHITECTURE.md` (reuse existing `music.queries` / `music.service` helpers in router handlers).
- Frontend: `docs/UI_PRINCIPLES.md` (responsive card layout usable at 360x740 and 448x875, existing Tailwind light/dark palette).

### Approach
1. In `rec_candidates.py`, compute a similarity-weighted `seed_elo` from the playlist seed track/artist ELOs that suggested each candidate (via `music.ratings`), and use it in `recommender.py::_score_candidate` when `artist_elo` is `None` (falling back to `playlist_avg_elo` only if seeds also lack ratings).
2. Add per-artist (max 5) and per-album (max 2) diversity caps during top-50 selection in `refresh_all_recommendations`, populating `album_id` from `music.all_tracks` or the Spotify resolution payload (`resolve_candidate_spotify`).
3. Add `POST /api/music/recommendations/promote` (new) and `POST /api/music/recommendations/soft-reject` (new) taking `{ playlistId, isrc }`, looking up `track_id` via `get_best_track_id_map` and predicted ELO from `music.track_recommendations`, and reusing the existing Now Playing DB + Spotify helpers.
4. Add `promoteRecommendation` and `softRejectRecommendation` methods to `API.music` in `api-client.ts`.
5. Replace the recommendation preview `<table>` in `PlaylistShuffleView.tsx` with stacked card rows: non-wrapping truncated song title on line 1, metadata beneath it, and green check / red X buttons wired to the new mutations (removing/invalidating the row on success).

### Data and Migrations
- None

### API Changes
- `POST /api/music/recommendations/promote` (new): body `{ playlistId: string, isrc: string }` -> `{ ok: boolean, message: string }`.
- `POST /api/music/recommendations/soft-reject` (new): body `{ playlistId: string, isrc: string }` -> `{ ok: boolean, message: string }`.

## Acceptance Criteria
- [ ] AC-1: Run recommendation refresh for a playlist with >5 tracks by the same artist or >2 tracks on the same album -> top 50 recommendations contain at most 5 songs from any single artist and at most 2 songs from any single album (covers B1)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/recommender.py backend/pifitness/music/rec_candidates.py`
- [ ] AC-2: Open `/music`, select a playlist with `Generate Rec` enabled, view the Recommendations preview at 360x740 and 448x875 -> each entry renders as a card with the song title on one non-wrapping line (truncated if long), `Artist · Pred ELO · Artist ELO · Pop` beneath it, and a green check button plus a red X button on the right (covers B2)
  - auto: `frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json`
- [ ] AC-3: Click the green check button on a recommendation preview card -> the song is promoted into the parent playlist (locally and on Spotify when available), recorded as promoted, removed from the recommendation set, and disappears immediately from the preview list (covers B2)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/router.py`
- [ ] AC-4: Click the red X button on a recommendation preview card -> the song is soft-rejected (written to `music.playlist_recommendation_exclusions`), removed from the recommendation set (and `(r)` Spotify playlist when available), and disappears immediately from the preview list (covers B2)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/router.py`
- [ ] AC-5: Run recommendation refresh for a playlist containing rated seed tracks and unrated-artist candidates -> candidates with no rated artist ELO are scored using the similarity-weighted ELO of the seed track/artist(s) that suggested them rather than defaulting flatly to `playlist_avg_elo` or `1500.0` (covers B1)
  - auto: `C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/recommender.py backend/pifitness/music/rec_candidates.py`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: recommendation generation will cap the top 50 list at 5 songs per artist and 2 per album for more variety, and the playlist configuration's recommendation preview will switch from a table to card rows with a non-wrapping song title on top, details beneath, and green check (promote) / red X (soft reject) buttons. Now Playing, the Auto Shuffle preview, and all database tables stay the same. I am assuming: scope is exactly B1 and B2, and no schema migrations are needed. Is this right? Default: yes, this is right.
  - **Answer:** Yes, this is right.
  - **Decision:** Confirmed: B1 (max 5/artist, max 2/album in top 50) and B2 (card layout with promote/soft-reject buttons); Now Playing, Auto Shuffle preview, and DB schema unchanged.
  - **Rationale:** Overrides the request scope if any part is wrong or if additional areas should change.
  - **Status:** resolved

- **OQ-2** Missing estimated scores mentioned in Problem
  - **Question:** You said: "It needs to investigate why songs are falling back to 1500.0, and determine the fix necessary so that the fallback isn't necessary and songs are predicted more reliably. The 1500 fallback is likely a big reason why so many soon-to-be-rejected songs are making the recommendation list." Investigation finding: in `rec_candidates.py::_get_artist_elo_map`, `artist_elo` only looks up `AVG(r.elo_rating)` from `music.ratings` (playlist-local, then global) by `artist_id`. Any unrated artist or candidate with `artist_id=None` before Spotify resolution returns `None`, so `recommender.py::_score_candidate` falls back to `playlist_avg_elo` (which defaults to `1500.0` only when the playlist has zero rated tracks). It does not use the seed track's/artist's ELO. Still open: which fix should we add to this feature — (A) use similarity-weighted seed track/artist ELO when an artist has no rated ELO (falling back to `playlist_avg_elo` only if seeds also lack ratings), (B) exclude unrated-artist candidates unless they have a rated artist ELO, or (C) leave scoring unchanged and handle it as a separate feature? Default: (A) use similarity-weighted seed ELO when an artist has no rated ELO.
  - **Answer:** use similarity-weighted seed ELO when an artist has no rated ELO.
  - **Decision:** Option (A): compute similarity-weighted seed track/artist ELO in `rec_candidates.py` and use it in `_score_candidate` when `artist_elo` is `None` (falling back to `playlist_avg_elo` only if seeds also lack ratings).
  - **Rationale:** Option (A) adds a scoring AC and updates `rec_candidates.py`/`recommender.py`; (B) shrinks the candidate pool to rated artists only; (C) keeps scope strictly to B1/B2.
  - **Status:** resolved

- **OQ-3** Diversity cap edge cases (missing IDs & fewer than 50 tracks)
  - **Question:** When enforcing max 5 per artist and max 2 per album: (a) if a candidate lacks `artist_id` or `album_id`, should we group artists by lowercase name and resolve `album_id` from `music.all_tracks` / Spotify (skipping the album cap only when still null)? (b) if strict caps yield fewer than 50 tracks, should we keep the shorter list or relax the caps to reach 50? Default: group missing `artist_id` by lowercase artist name, look up `album_id` from `music.all_tracks` / Spotify (skip album cap only when null), and keep strict caps even if fewer than 50 tracks qualify.
  - **Answer:** Fewer than 50 tracks is unlikely from a large enough sample. If less than 50 songs meet criteria, that's a problem we can investigate on its own later. With, nearly infinite songs to choose from, finding 50 eligible songs shouldn't be hard.
  - **Decision:** Keep strict caps (max 5/artist, max 2/album); group missing `artist_id` by lowercase name and resolve `album_id` from `music.all_tracks` / Spotify (skip album cap only when still null); if fewer than 50 qualify, keep the shorter list.
  - **Rationale:** Changes selection logic in `recommender.py` and the exact pass condition for AC-1.
  - **Status:** resolved

- **OQ-4** Promote / soft-reject behavior from preview
  - **Question:** Should the new `POST /api/music/recommendations/promote` and `POST /api/music/recommendations/soft-reject` endpoints mirror Now Playing (DB updates plus Spotify add/remove when available) and immediately remove the acted-on row from the preview list? Default: yes, mirror Now Playing (DB + Spotify sync when available) and remove the row from the preview list immediately on success.
  - **Answer:** Yes, remove immediately.
  - **Decision:** Mirror Now Playing (DB + Spotify sync when available) and immediately remove the acted-on row from the preview list on success.
  - **Rationale:** Changes AC-3 and AC-4 (e.g., whether Spotify is touched immediately vs DB-only until next sync).
  - **Status:** resolved

- **OQ-5** Recommendation card metadata line
  - **Question:** On each recommendation preview card, beneath the single-line truncated song title, should we display `Artist · Pred ELO · Artist ELO · Pop` (keeping every existing table field visible) with the green check and red X icon buttons on the right? Default: yes, show `Artist · Pred ELO · Artist ELO · Pop` beneath the truncated title, with green check and red X icon buttons on the right.
  - **Answer:** Yes, keep the current fields and put the accept & reject buttons to the right.
  - **Decision:** Display `Artist · Pred ELO · Artist ELO · Pop` beneath the single-line truncated song title, with green check and red X icon buttons on the right.
  - **Rationale:** Changes card layout and fields checked in AC-2.
  - **Status:** resolved

- **OQ-6** Optional diversity-cap invariant test
  - **Question:** Add test `backend/tests/test_recommender_diversity.py::test_diversity_caps`? It guards the max-5-per-artist and max-2-per-album invariant when selecting top 50 recommendations. Default: no.
  - **Answer:** No.
  - **Decision:** No new diversity-cap unit test; AC-1 keeps `py_compile`.
  - **Rationale:** If yes, AC-1's `auto:` line becomes a `new test` entry; if no, it keeps `py_compile` only.
  - **Status:** resolved

## Task Plan

### T01 Propagate album_id and similarity-weighted seed_elo in rec_candidates.py
- **Surface:** backend
- **Skill:** python
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-1, AC-5
- **Anchors:**
  - `modify`: `backend/pifitness/music/rec_candidates.py` `_fetch_similar_track_candidates`
  - `modify`: `backend/pifitness/music/rec_candidates.py` `_fetch_similar_artist_candidates`
  - `modify`: `backend/pifitness/music/rec_candidates.py` `resolve_candidate_spotify`
  - `modify`: `backend/pifitness/music/rec_candidates.py` `_to_candidate_stub`
  - `modify`: `backend/pifitness/music/rec_candidates.py` `collect_candidates_for_playlist`
- **Detail:** Propagate `album_id` from `music.all_tracks` and Spotipy track payloads through candidate stubs and `resolve_candidate_spotify`. Track contributing seed track/artist IDs and similarity scores when fetching candidates, and attach a similarity-weighted `seed_elo` (from `music.ratings`) to each deduped candidate.
  Finding: `_fetch_similar_track_candidates` already queries `enrich.vw_similar_tracks_normalized st` joined to `music.all_tracks t`; add `st.track_id AS seed_track_id` and `t.album_id AS local_album_id`.
  Finding: `_fetch_similar_artist_candidates` queries `enrich.vw_similar_artists_normalized sa` grouped by similar artist; retain contributing `(seed_artist_id, similarity_score)` pairs and include `album_id` from both `music.all_tracks` and `sp.artist_top_tracks`.
  Finding: `resolve_candidate_spotify(candidate, sp)` does not currently copy `(tr.get("album") or {}).get("id")` into `updated["album_id"]`.
  Finding: `_get_artist_elo_map` only covers artists already in `music.ratings` (local then global); leave it unchanged and compute `seed_elo` separately from seed track ELOs (fallback: seed artist ELO) so unrated artists get a weighted seed ELO instead of `None`.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/rec_candidates.py
- **Status:** complete

### T02 Apply seed_elo fallback and diversity caps in recommender.py
- **Surface:** backend
- **Skill:** python
- **Points:** 2
- **Depends-on:** T01
- **Traces-to:** AC-1, AC-5
- **Anchors:**
  - `modify`: `backend/pifitness/music/recommender.py` `_score_candidate`
  - `modify`: `backend/pifitness/music/recommender.py` `refresh_all_recommendations`
- **Detail:** Update `_score_candidate` to prefer `candidate["artist_elo"]`, then `candidate["seed_elo"]`, and fall back to `playlist_avg_elo` only when both are `None`. In `refresh_all_recommendations`, enforce strict caps of max 5 songs per artist (keyed by `artist_id`, falling back to lowercase `artist_name`) and max 2 songs per album (keyed by `album_id`, skipping only when null) while building the top 50 list.
  Finding: `_RECOMMENDATION_TARGET_COUNT = 50` and `_MAX_POST_RANK_SPOTIFY_LOOKUPS = 100`; currently selection only deduplicates by `seen_isrcs`.
  Finding: `_score_candidate` sets `artist_elo_effective`, `elo_track_linear`, and `elo_track_predicted`; keep `artist_elo_effective` equal to the chosen `base_elo` so persisted rows reflect the effective score base.
  Finding: per OQ-3, keep strict caps even if fewer than 50 tracks qualify; do not relax caps to backfill.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/recommender.py backend/pifitness/music/rec_candidates.py
- **Status:** complete

### T03 Add recommendation promote and soft-reject endpoints
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-3, AC-4
- **Anchors:**
  - `modify`: `backend/pifitness/music/router.py` `recommendations_preview`
  - `pattern`: `backend/pifitness/music/router.py` `now_playing_promote`
  - `pattern`: `backend/pifitness/music/router.py` `now_playing_soft_reject`
  - `read`: `backend/pifitness/music/queries.py` `add_isrc_to_local_playlist`
  - `read`: `backend/pifitness/music/rec_candidates.py` `get_best_track_id_map`
- **Detail:** Add Pydantic body model and two endpoints in `backend/pifitness/music/router.py` right after `recommendations_preview`: `POST /api/music/recommendations/promote` and `POST /api/music/recommendations/soft-reject`, accepting `{ playlistId: str, isrc: str }` and returning `{ ok: bool, message: str }`. Look up the `(r)` child playlist id, best `track_id` via `get_best_track_id_map`, and predicted ELO from `music.track_recommendations` (default `1500.0`), then reuse the existing DB and Spotify helpers.
  Interface: `POST /api/music/recommendations/promote` body `{ playlistId: str, isrc: str }` -> `{ ok: bool, message: str }`.
  Interface: `POST /api/music/recommendations/soft-reject` body `{ playlistId: str, isrc: str }` -> `{ ok: bool, message: str }`.
  Finding: reuse `add_isrc_to_local_playlist`, `record_recommendation_decision`, `remove_recommendation`, `add_into_current_ratings`, `add_soft_rejection_exclusion`, `get_spotify_client_for_music`, and `_remove_track_from_rec_playlist` exactly as `now_playing_promote` and `now_playing_soft_reject` do.
  Finding: leave `now_playing_promote`, `now_playing_soft_reject`, and `GET /api/music/recommendations/preview` response shape unchanged.
- **Verify:** C:\Users\rickb\vsprojects\pifitness\.venv\Scripts\python.exe -m py_compile backend/pifitness/music/router.py
- **Status:** complete

### T04 Add promote and soft-reject methods to api-client.ts
- **Surface:** frontend
- **Skill:** typescript
- **Points:** 1
- **Depends-on:** T03
- **Traces-to:** AC-3, AC-4
- **Anchors:**
  - `modify`: `frontend/pifitness/src/lib/api-client.ts` `API.music.getRecommendationsPreview`
  - `read`: `frontend/pifitness/src/lib/types/music.ts` `MusicActionResponse`
- **Detail:** Add `promoteRecommendation(playlistId: string, isrc: string)` and `softRejectRecommendation(playlistId: string, isrc: string)` right next to `API.music.getRecommendationsPreview`, posting `{ playlistId, isrc }` to the new endpoints from T03 and returning `Promise<MusicActionResponse>`.
  Interface: `API.music.promoteRecommendation(playlistId: string, isrc: string): Promise<MusicActionResponse>`.
  Interface: `API.music.softRejectRecommendation(playlistId: string, isrc: string): Promise<MusicActionResponse>`.
  Finding: existing `promoteTrack` and `softRejectTrack` in `api-client.ts` already use `fetchAPI<MusicActionResponse>(..., { method: "POST" })`.
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete

### T05 Convert recommendation preview table to interactive cards
- **Surface:** frontend
- **Skill:** react
- **Points:** 2
- **Depends-on:** T04
- **Traces-to:** AC-2, AC-3, AC-4
- **Anchors:**
  - `modify`: `frontend/pifitness/src/app/music/components/PlaylistShuffleView.tsx` `PlaylistShuffleView`
  - `planned` <- T04 `frontend/pifitness/src/lib/api-client.ts` `API.music.promoteRecommendation(playlistId: string, isrc: string): Promise<MusicActionResponse>`
  - `planned` <- T04 `frontend/pifitness/src/lib/api-client.ts` `API.music.softRejectRecommendation(playlistId: string, isrc: string): Promise<MusicActionResponse>`
- **Detail:** Replace the recommendation preview `<table>` (where `effectivePreviewMode === 'recommendations'`) with stacked card rows styled for light/dark themes and responsive at 360x740 and 448x875. Put the song title on line 1 with `truncate` (no wrapping), `Artist · Pred ELO · Artist ELO · Pop` on line 2, and a green check (promote) plus red X (soft-reject) icon button on the right wired to mutations that immediately remove the acted-on ISRC from the preview query cache on success.
  Finding: leave the Auto Shuffle preview `<table>` and all other sections of `PlaylistShuffleView.tsx` unchanged.
  Finding: `recPreviewQuery` uses queryKey `['music', 'recommendations', 'preview', selectedPlaylistId]`; filter out the acted-on `isrc` via `queryClient.setQueryData` on success (and show a brief error state if a mutation fails, disabling buttons on that row while pending).
- **Verify:** frontend\pifitness\node_modules\.bin\tsc.cmd --noEmit -p frontend\pifitness\tsconfig.json
- **Status:** complete
