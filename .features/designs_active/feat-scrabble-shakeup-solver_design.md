---
feature-id: feat-scrabble-shakeup-solver
title: Scrabble Shakeup Solver
category: New Capability
status: in-progress
created: 2026-12-14
last-updated: 2026-12-14
surfaces: page:/cheatyourwaytothetop (new), endpoint:POST /api/scrabble/solve (new), frontend/pifitness/src/app/components/Layout.tsx, backend/main.py, backend/pyproject.toml
points: 24
request: .features/descriptions/feat-scrabble-shakeup-solver.md
---

# Design: Scrabble Shakeup Solver

## Resume Here
**progress:** 9/9 tasks complete
**next:** none
**blocked-by:** none

## Architecture

### Surfaces
- `page:/beachchanger` (nearest pattern): `frontend/pifitness/src/app/beachchanger/page.tsx:24-63` (`BeachViewerPage`) -> `frontend/pifitness/src/app/beachchanger/components/BeachViewer.tsx:26-183` (`BeachViewer`); unlisted route with no nav links.
- `frontend/pifitness/src/app/components/Layout.tsx:28` (`isKiosk = pathname === '/beachchanger'`): hides sidebar and bottom nav for unlisted kiosk routes.
- `backend/main.py:128-143`: mounts domain FastAPI routers via `app.include_router(...)` (pattern: `backend/pifitness/volleyball/router.py`).
- `page:/cheatyourwaytothetop` `(new)`: `frontend/pifitness/src/app/cheatyourwaytothetop/page.tsx` `(new)`, `ScrabbleSolver` component `(new)`, `frontend/pifitness/src/hooks/useScrabble.ts` `(new)`, `frontend/pifitness/src/lib/types/scrabble.ts` `(new)`.
- `endpoint:POST /api/scrabble/solve` `(new)`: `backend/pifitness/scrabble/router.py` `(new)`, `schemas.py` `(new)`, `solver.py` `(new)`, `backend/pifitness/scrabble/vision/` `(new)` (copied from `C:\Users\rickb\Downloads\scrabble_vision\scrabble_vision\scrabble_vision`: `parse_screenshot`, `analyze`, `parse_rules`).
- `backend/pyproject.toml`: add `opencv-python-headless` and `pytesseract` (`tesseract-ocr` binary on host, graceful warning if absent).
- Gotchas: `cv2` and `pytesseract` are not yet in `.venv`; `scrabble_vision` parses the visible board window (`ParseResult.window`), so the solver pads 8 empty plain spaces in all directions from played tiles (max 8 tiles/play, orthogonal only).

### Principles Alignment
- `docs/ARCHITECTURE.md`: thin FastAPI router in `backend/pifitness/scrabble/router.py`, business logic in `solver.py`, typed Pydantic schemas in `schemas.py`.
- `docs/UI_PRINCIPLES.md`: mobile-first (`360x740`, `448x875`) unlisted kiosk page following `beachchanger` pattern.

### Approach
- Copy `scrabble_vision` package into `backend/pifitness/scrabble/vision/` (leaving `C:\Users\rickb\Downloads\scrabble_vision\scrabble_vision` untouched) and add `opencv-python-headless` and `pytesseract` to `backend/pyproject.toml`.
- Bundle a pre-built DAWG/word-list index for Collins Scrabble Words (CSW24 extracted from `C:\Users\rickb\Downloads\UKNA.lxd` or free CSW word list) loaded once at startup for fast in-memory move generation.
- Implement a fast orthogonal move generator + scorer in `solver.py` padding 8 empty plain spaces in all directions from played tiles, using parsed premiums, rack (+ extra tile), key tile, and `parse_rules` modifiers (`KEY_LETTER`, `MIDDLE_BONUS`, `HOTSPOT`, etc.).
- Expose `POST /api/scrabble/solve` (multipart upload or JSON re-solve for corrected letters/key tile) mounted in `backend/main.py`.
- Build `/cheatyourwaytothetop` mobile UI (added to `isKiosk` in `Layout.tsx`) with single-tap upload, immediate solve (pausing to prompt only if `key_tile` is missing/unidentified), inline tap-to-edit re-solve, and ranked plays list.

### Data and Migrations
- None (stateless screenshot-to-plays solver; dictionary stored as a static asset).

### API Changes
- `POST /api/scrabble/solve` `(new)`: accepts screenshot image (or edited board/rack/rule payload) and returns parsed board, rack, rules, warnings, and ranked plays.

## Acceptance Criteria
- [ ] AC-1: Navigate to `/cheatyourwaytothetop` on mobile (`360x740` and `448x875`) -> dedicated solver page loads without PiFitness sidebar/nav, showing a single-tap screenshot upload control (covers B1, B7)
  - auto: `npx tsc --noEmit`
- [ ] AC-2: Upload a Scrabble Shakeup screenshot -> parsed board layout, letter/blank tiles, multiplier squares, rack (plus any bonus tile), and detected round rule banner render quickly; if `key_tile` is missing/unidentified, prompt to select it before solving (covers B1, B2, B3, B6)
  - auto: `python -m py_compile backend/pifitness/scrabble/router.py`
- [ ] AC-3: View ranked plays list after upload -> valid CSW dictionary plays using rack tiles (including plays extending up to 8 spaces beyond visible played tiles, respecting key-letter and round rules) appear in descending point order with multi-word totals and placement preview (covers B4, B5, B6)
  - auto: `python -m py_compile backend/pifitness/scrabble/solver.py`
- [ ] AC-4: Tap a flagged/misread rack tile, board cell, key tile, or rule and re-solve -> updated play list shows new words made possible by the corrected letters without re-uploading the screenshot (covers B2, B3, B6)
  - auto: `npx tsc --noEmit`
- [ ] AC-5: Inspect `backend/pifitness/scrabble/vision/` and `C:\Users\rickb\Downloads\scrabble_vision\scrabble_vision` -> `scrabble_vision` code is incorporated into the repo while the original Downloads folder remains intact and unmodified (covers B8)
  - auto: `python -m py_compile backend/pifitness/scrabble/vision/parse.py`

## Open Questions
- **OQ-1** Confirm understanding
  - **Question:** In my words: Add a standalone, mobile-only Scrabble Shakeup Solver at an unlisted route (similar to `/beachchanger`, separate from the main PiFitness app) where a user uploads a game screenshot, the backend parses the board, rack, multipliers, and round-specific rules using `scrabble_vision`, and returns ranked valid plays optimized for speed; existing PiFitness features stay unchanged. I am assuming: scope is B1-B8 with no user accounts or game history persistence needed. Is this right? Default: yes, this is right.
  - **Answer:** correct
  - **Decision:** Scope confirmed as B1-B8 with no user accounts or game history persistence.
  - **Rationale:** Changes overall scope, persistence, or integration boundaries if different.
  - **Status:** resolved

- **OQ-2** Dedicated URL and shell isolation
  - **Question:** What unlisted URL path should host the solver, and should it hide the PiFitness sidebar/nav like `/beachchanger`? Default: `/scrabble` with kiosk shell (no sidebar/nav).
  - **Answer:** path should be "/cheatyourwaytothetop"
  - **Decision:** Host at unlisted route `/cheatyourwaytothetop` with kiosk shell (no sidebar/nav).
  - **Rationale:** Changes the frontend route path and `Layout.tsx` kiosk-mode check.
  - **Status:** resolved

- **OQ-3** Scrabble dictionary word list
  - **Question:** Which official word list should we download/bundle for move validation: CSW21 (Collins Scrabble Words, international / Scrabble GO default) or NWL2023 (North American)? Default: CSW21 (Collins Scrabble Words).
  - **Answer:** I think it's Collins24 -- but we need something free that can be integrated (unless we can do fast, free remote lookups -- but that seems to slow.) I have downloaded a "LeXpert" file here: "C:\Users\rickb\Downloads\UKNA.lxd" -- but I'm not sure how to read that file format.
  - **Decision:** Bundle a fast local Collins Scrabble Words dictionary (extract CSW24 from `C:\Users\rickb\Downloads\UKNA.lxd` if decodable, otherwise bundle a free CSW word list).
  - **Rationale:** Changes which words are considered valid plays.
  - **Status:** resolved

- **OQ-4** Low-confidence OCR and manual correction flow
  - **Question:** `scrabble_vision` flags uncertain tiles (`needs_review`), occluded cells, or unknown/off-screen rules (`UNKNOWN`, missing `key_tile`). Should the UI solve immediately on upload with warnings and allow inline tap-to-edit corrections to re-solve, or block solving until flagged items are confirmed? Default: solve immediately on upload with warnings, and allow inline tap-to-edit on rack/board/rules to re-solve.
  - **Answer:** solve immediately -- unless the rainbow "must play" tile is not found or identified properly. Then resolve only for any new words made possible by the corrected letters.
  - **Decision:** Solve immediately on upload unless `key_tile` is missing/unidentified (prompt user to select it first); allow inline tap-to-edit corrections and re-solve for plays enabled by the corrected letters.
  - **Rationale:** Changes the upload-to-results UX and whether a JSON re-solve endpoint/mode is needed.
  - **Status:** resolved

- **OQ-5** Vision/OCR runtime dependencies (`cv2`, `pytesseract`, `tesseract-ocr`)
  - **Question:** `scrabble_vision` needs `opencv-python-headless`, `pytesseract`, and the `tesseract-ocr` binary (not currently in `backend/pyproject.toml` or `.venv`). Should we add `opencv-python-headless` and `pytesseract` to `backend/pyproject.toml` and require `tesseract-ocr` (with graceful warning if the binary is missing)? Default: yes, add both packages to `backend/pyproject.toml` and warn gracefully if `tesseract-ocr` binary is missing.
  - **Answer:** Yes, add whatever requirements are necessary for optimal performance and capability.
  - **Decision:** Add `opencv-python-headless` and `pytesseract` to `backend/pyproject.toml` and require `tesseract-ocr` (with graceful warning if the binary is missing).
  - **Rationale:** Changes backend dependency setup and whether banner rule OCR works out of the box.
  - **Status:** resolved

- **OQ-6** Zoomed-in / partial board screenshots
  - **Question:** `scrabble_vision` parses only the visible board window (`ParseResult.window`), which may be zoomed in (<15x15) or have UI-occluded cells. Should the solver treat the detected visible grid window as the playable area (ignoring occluded cells), or require a full 15x15 unoccluded board? Default: solve on the detected visible grid window (treating occluded/off-screen cells as unavailable).
  - **Answer:** Assume that the board continues in at least 8 spaces in all directions from any played tile -- the full zoomed out board can never be provided due to the limits of the game. A user cannot play more than 8 tiles on any given play and cannot play diagonally.
  - **Decision:** Pad the detected visible grid by 8 empty plain spaces in all directions from played tiles (max 8 tiles per play, orthogonal only).
  - **Rationale:** Changes move-generation grid bounds and whether zoomed-in screenshots are accepted.
  - **Status:** resolved

## Task Plan

### T01 Add scrabble_vision package and CV/OCR dependencies
- **Surface:** backend
- **Skill:** python
- **Points:** 3
- **Depends-on:** none
- **Traces-to:** AC-5
- **Anchors:**
  - `modify`: `backend/pyproject.toml` `dependencies`
  - `create`: `backend/pifitness/scrabble/__init__.py`
  - `create`: `backend/pifitness/scrabble/vision/parse.py`
- **Detail:** Copy `scrabble_vision` from `C:\Users\rickb\Downloads\scrabble_vision\scrabble_vision\scrabble_vision` into `backend/pifitness/scrabble/vision/` (leaving the original Downloads folder intact and unmodified), add `opencv-python-headless` and `pytesseract` to `backend/pyproject.toml`, and install them in `.venv`.
  Interface: `parse_screenshot(image: bytes | str | np.ndarray) -> ParseResult` (in `backend/pifitness/scrabble/vision/parse.py`).
  Finding: `cv2` and `pytesseract` are missing from `.venv` and `backend/pyproject.toml`; `tesseract-ocr` is a host binary, so `banner.py` / callers must warn gracefully if `TesseractNotFoundError` occurs.
  Finding: `C:\Users\rickb\Downloads\scrabble_vision\scrabble_vision` must remain untouched.
- **Verify:** python -m py_compile backend/pifitness/scrabble/vision/parse.py
- **Status:** complete

### T02 Build CSW dictionary asset and fast in-memory lookup
- **Surface:** backend
- **Skill:** python
- **Points:** 2
- **Depends-on:** none
- **Traces-to:** AC-3
- **Anchors:**
  - `create`: `backend/pifitness/scrabble/dictionary.py`
  - `create`: `backend/pifitness/scrabble/csw_words.txt.gz`
- **Detail:** Extract CSW24 from `C:\Users\rickb\Downloads\UKNA.lxd` (or bundle a free CSW word list if `.lxd` decoding is blocked) into `csw_words.txt.gz`, and implement a fast singleton DAWG/prefix dictionary loader in `dictionary.py`.
  Interface: `get_dictionary() -> ScrabbleDictionary` (in `backend/pifitness/scrabble/dictionary.py`, providing `has_word(word: str) -> bool` and prefix/child lookup).
  Finding: `C:\Users\rickb\Downloads\UKNA.lxd` is a 764KB LeXpert CSW24 binary file (`CSW24 licensed from Collins`); load the index once at startup/first-call for sub-millisecond move generation.
- **Verify:** python -m py_compile backend/pifitness/scrabble/dictionary.py
- **Status:** complete

### T03 Implement fast Scrabble Shakeup move generator and scorer
- **Surface:** backend
- **Skill:** python
- **Points:** 3
- **Depends-on:** T02
- **Traces-to:** AC-3
- **Anchors:**
  - `create`: `backend/pifitness/scrabble/schemas.py`
  - `create`: `backend/pifitness/scrabble/solver.py`
  - `planned` <- T02 `backend/pifitness/scrabble/dictionary.py` `get_dictionary`
- **Detail:** Define Pydantic request/response contracts in `schemas.py` and implement orthogonal move generation and Shakeup scoring in `solver.py`. Pad the detected board grid by 8 empty plain spaces in all directions from played tiles (max 8 tiles per play, no diagonals), enforce `key_tile` when active, and apply `MIDDLE_BONUS`, `HOTSPOT`, tile values, and multi-word cross-checks.
  Interface: `ScrabbleSolveRequest`, `ScrabbleSolveResponse`, `RankedPlay` (in `backend/pifitness/scrabble/schemas.py`).
  Interface: `solve_board(req: ScrabbleSolveRequest) -> ScrabbleSolveResponse` (in `backend/pifitness/scrabble/solver.py`).
  Finding: `scrabble_vision` provides per-tile round `value`, `is_blank`, and board premiums (`dl`, `tl`, `dw`, `tw`, `+N`) on the visible window; padded off-screen cells are plain empty squares.
- **Verify:** python -m py_compile backend/pifitness/scrabble/solver.py
- **Status:** complete

### T04 Add FastAPI scrabble router for upload and re-solve
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 3
- **Depends-on:** T01, T03
- **Traces-to:** AC-2
- **Anchors:**
  - `create`: `backend/pifitness/scrabble/router.py`
  - `pattern`: `backend/pifitness/volleyball/router.py`
  - `planned` <- T01 `backend/pifitness/scrabble/vision/parse.py` `parse_screenshot`
  - `planned` <- T03 `backend/pifitness/scrabble/solver.py` `solve_board`
- **Detail:** Implement `POST /api/scrabble/solve` (multipart screenshot upload) and `POST /api/scrabble/resolve` (JSON re-solve for edited rack/board/rules/key_tile) in `router.py`, exporting `router` for `backend/main.py`. Skip solving and prompt for `key_tile` when the rainbow key tile is missing/unidentified under a key-letter rule.
  Interface: `router` (`APIRouter` with prefix `/api/scrabble` in `backend/pifitness/scrabble/router.py`).
  Finding: `backend/pifitness/volleyball/router.py` shows the thin-router pattern; export `router` from `backend/pifitness/scrabble/__init__.py` or `router.py`.
- **Verify:** python -m py_compile backend/pifitness/scrabble/router.py
- **Status:** complete

### T05 Mount scrabble router in backend/main.py
- **Surface:** backend
- **Skill:** fastapi
- **Points:** 2
- **Depends-on:** T04
- **Traces-to:** AC-2
- **Anchors:**
  - `modify`: `backend/main.py` `app.include_router`
  - `planned` <- T04 `backend/pifitness/scrabble/router.py` `router`
- **Detail:** Import the scrabble router in `backend/main.py` and mount it via `app.include_router(...)` alongside the existing domain routers.
  Finding: `backend/main.py:27-40` imports module routers and `backend/main.py:128-143` calls `app.include_router(...)`.
- **Verify:** python -m py_compile backend/main.py
- **Status:** complete

### T06 Add Scrabble TypeScript types and API client methods
- **Surface:** frontend
- **Skill:** typescript
- **Points:** 2
- **Depends-on:** T05
- **Traces-to:** AC-2, AC-4
- **Anchors:**
  - `create`: `frontend/pifitness/src/lib/types/scrabble.ts`
  - `modify`: `frontend/pifitness/src/lib/api-client.ts` `API`
  - `pattern`: `frontend/pifitness/src/lib/types/volleyball.ts`
- **Detail:** Define TypeScript contracts matching `schemas.py` in `scrabble.ts`, and add `API.scrabble.solveImage(file)` and `API.scrabble.resolve(payload)` in `api-client.ts` (run `npx tsc --noEmit` from `frontend\pifitness`).
  Interface: `ScrabbleSolveResponse`, `ScrabbleResolveRequest`, `ScrabblePlay` (in `frontend/pifitness/src/lib/types/scrabble.ts`).
  Interface: `API.scrabble` (in `frontend/pifitness/src/lib/api-client.ts`).
  Finding: `fetchAPI` in `api-client.ts:137-146` hardcodes `Content-Type: application/json`, so `solveImage` must call `fetch` directly with `FormData` without setting `Content-Type`.
- **Verify:** npm --prefix frontend/pifitness exec tsc -- -p frontend/pifitness/tsconfig.json --noEmit
- **Status:** complete

### T07 Add useScrabble React Query mutation hooks
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T06
- **Traces-to:** AC-2, AC-4
- **Anchors:**
  - `create`: `frontend/pifitness/src/hooks/useScrabble.ts`
  - `pattern`: `frontend/pifitness/src/hooks/useVolleyball.ts`
  - `planned` <- T06 `frontend/pifitness/src/lib/types/scrabble.ts` `ScrabbleSolveResponse`
  - `planned` <- T06 `frontend/pifitness/src/lib/api-client.ts` `API.scrabble`
- **Detail:** Create `useSolveScreenshot` and `useResolveBoard` React Query mutation hooks in `useScrabble.ts`, tracking baseline plays so re-solve can surface newly enabled words after letter corrections (run `npx tsc --noEmit` from `frontend\pifitness`).
  Interface: `useSolveScreenshot()`, `useResolveBoard()` (in `frontend/pifitness/src/hooks/useScrabble.ts`).
  Finding: `useVolleyball.ts:10-18` imports `useMutation` from `@tanstack/react-query` and `API` from `../lib/api-client`.
- **Verify:** npm --prefix frontend/pifitness exec tsc -- -p frontend/pifitness/tsconfig.json --noEmit
- **Status:** complete

### T08 Build ScrabbleSolver mobile component with inline edit and ranked plays
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T07
- **Traces-to:** AC-1, AC-2, AC-3, AC-4
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/cheatyourwaytothetop/components/ScrabbleSolver.tsx`
  - `pattern`: `frontend/pifitness/src/app/beachchanger/components/BeachViewer.tsx` `BeachViewer`
  - `planned` <- T07 `frontend/pifitness/src/hooks/useScrabble.ts` `useSolveScreenshot`
  - `planned` <- T06 `frontend/pifitness/src/lib/types/scrabble.ts` `ScrabbleSolveResponse`
- **Detail:** Build the mobile-first (`360x740`, `448x875`) `ScrabbleSolver` component: single-tap screenshot upload, parsed board/rack/rules view, prompt to select `key_tile` when missing/unidentified, inline tap-to-edit re-solve highlighting new plays from corrected letters, and ranked plays list with multi-word totals and placement preview (run `npx tsc --noEmit` from `frontend\pifitness`).
  Interface: `ScrabbleSolver()` (default export in `frontend/pifitness/src/app/cheatyourwaytothetop/components/ScrabbleSolver.tsx`).
  Finding: `BeachViewer.tsx:26-183` is the nearest unlisted mobile/kiosk component pattern.
- **Verify:** npm --prefix frontend/pifitness exec tsc -- -p frontend/pifitness/tsconfig.json --noEmit
- **Status:** complete

### T09 Add unlisted /cheatyourwaytothetop route and kiosk shell in Layout
- **Surface:** frontend
- **Skill:** react
- **Points:** 3
- **Depends-on:** T08
- **Traces-to:** AC-1
- **Anchors:**
  - `create`: `frontend/pifitness/src/app/cheatyourwaytothetop/page.tsx`
  - `modify`: `frontend/pifitness/src/app/components/Layout.tsx` `isKiosk`
  - `pattern`: `frontend/pifitness/src/app/beachchanger/page.tsx` `BeachViewerPage`
  - `planned` <- T08 `frontend/pifitness/src/app/cheatyourwaytothetop/components/ScrabbleSolver.tsx` `ScrabbleSolver`
- **Detail:** Create the unlisted `/cheatyourwaytothetop` page rendering `ScrabbleSolver`, and extend `isKiosk` in `Layout.tsx` to include `pathname === '/cheatyourwaytothetop'` so the PiFitness sidebar and bottom nav stay hidden (run `npx tsc --noEmit` from `frontend\pifitness`). Do not add `/cheatyourwaytothetop` to any navigation menu.
  Finding: `Layout.tsx:28` defines `const isKiosk = pathname === '/beachchanger';` to hide app chrome.
  Finding: `frontend/pifitness/src/app/beachchanger/page.tsx:24-63` is the unlisted page pattern.
- **Verify:** npm --prefix frontend/pifitness exec tsc -- -p frontend/pifitness/tsconfig.json --noEmit
- **Status:** complete
