"""
Activities API Endpoints
========================

FastAPI endpoints for activity data (GPS tracks, segments, metrics).
Includes the Activity Processing & Playlist Shuffle pipeline.
"""

import json
import time
import threading
from fastapi import APIRouter, HTTPException, BackgroundTasks
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from starlette.responses import JSONResponse
from typing import Optional
from datetime import date

from pifitness.activities.queries import (
    get_activities_list,
    get_activity_by_id,
    get_activity_telemetry,
    get_segment_matches,
    get_recent_activities,
    get_activity_stats,
    get_activity_report_target,
    get_activity_report_efforts,
    get_activity_report_charts,
    get_activity_course_path,
    get_segment_effort_slice,
    get_activity_mile_splits,
    get_activity_report_cache,
    get_course_comparison_baselines,
    get_course_effort_distribution,
    get_closest_course_candidate,
    respond_course_match_candidate,
    search_matching_activities,
    # 009-002 Leaderboards
    get_leaderboard_segments,
    get_segment_leaderboard,
    get_segment_visuals_telemetry,
    stage_leaderboard_visuals,
    get_segment_name,
)
from pifitness.core.db import sql_to_dict, get_conn, qec, one_sql_result, sql_to_list
from pifitness.music.functions import (
    get_spotify_client,
    playlist_upload,
    playlist_to_db,
)
from pifitness.worker.ultimate_task_executioner_v2 import ultimate_task_executioner
from pifitness.activities.services import run_step
from pifitness.activities.smoothing import activity_post_processing

from pifitness.activities.schemas import (
    ProcessActivityRequest,
    ProcessActivityResponse,
    ProcessStepResult,
    ProcessStepResultData,
    ProcessStepStartEvent,
    ProcessSummaryData,
    ActivityReport,
    ActivityReportHeader,
    ActivityReportSegment,
    ActivityReportCharts,
    ActivityReportNav,
    ActivityEfficiencyMetric,
    ActivityReportEfficiency,
    ActivityElevationPoint,
    ActivityHeartratePoint,
    ActivityMetricSnapshot,
    ActivityNutritionSnapshot,
    ActivityBaseline,
    ActivityAlignedSeriesPoint,
    ActivityMileSplit,
    ActivityEffortPoint,
    ActivitySearchMatch,
    Leaderboard,
    LeaderboardEffort,
    LeaderboardVisualsRequest,
    SegmentVisuals,
    SegmentVisualEffort,
    SegmentVisualSeriesPoint,
)



router = APIRouter(prefix="/api/activities", tags=["activities"])


def _skip_step(step_id: str) -> ProcessStepResult:
    """Return a skipped step result."""
    return ProcessStepResult(
        step_id=step_id,
        status="skipped",
        elapsed_ms=0,
        error=None,
        result=None,
    )


# ---------------------------------------------------------------------------
# In-process concurrency guard: one processing run at a time.
# A second concurrent run is rejected immediately.
# ---------------------------------------------------------------------------
_process_lock = threading.Lock()


def _start_event(step_id: str) -> dict:
    """Return a JSON-safe dict for a step start (running) event."""
    return ProcessStepStartEvent(step_id=step_id).model_dump(mode="json")


# ---------------------------------------------------------------------------
# Helper: run a step with timing, return a ProcessStepResult
# ---------------------------------------------------------------------------

def _run_step_data(step_id: str, fn, *args, **kwargs) -> ProcessStepResult:
    """Execute a step function that returns ProcessStepResultData; measure elapsed time."""
    t0 = time.perf_counter()
    try:
        data = fn(*args, **kwargs)
        elapsed = int((time.perf_counter() - t0) * 1000)
        return ProcessStepResult(
            step_id=step_id,
            status="complete",
            elapsed_ms=elapsed,
            error=None,
            result=data,
        )
    except Exception as e:
        elapsed = int((time.perf_counter() - t0) * 1000)
        return ProcessStepResult(
            step_id=step_id,
            status="error",
            elapsed_ms=elapsed,
            error=str(e),
            result=None,
        )


def _resolve_activity_id(activity_type: str) -> Optional[int]:
    """Resolve the target activity via activities.vw_last_activity_id_by_type.

    activity_type is 'Walk' (last_walk mode) or 'Run' (last_run mode). The view
    bakes in most-recent selection (max activity_id) and distance constraints.
    """
    sql = (
        "SELECT activity_id FROM activities.vw_last_activity_id_by_type "
        f"WHERE activity_type = '{activity_type}'"
    )
    row = one_sql_result(sql)
    if not row:
        raise ValueError(
            f"No activity found by activities.vw_last_activity_id_by_type "
            f"for activity_type='{activity_type}'"
        )
    return int(row)


def _step_to_dict(step: ProcessStepResult) -> dict:
    """Convert a ProcessStepResult to a JSON-safe dict for NDJSON streaming."""
    d = {
        "step_id": step.step_id,
        "status": step.status,
        "elapsed_ms": step.elapsed_ms,
    }
    if step.error:
        d["error"] = step.error
    if step.result:
        try:
            # exclude_none: ProcessStepResultData carries several optional
            # fields; emitting them as null made the UI render stubs like
            # "songs heard." on steps that never produced them.
            d["result"] = step.result.model_dump(mode="json", exclude_none=True)
        except Exception:
            try:
                d["result"] = dict(step.result)
            except Exception:
                d["result"] = {}
    return d


# ---------------------------------------------------------------------------
# Activity Processing Endpoint (NDJSON stream)
# ---------------------------------------------------------------------------


def process_generator(req: ProcessActivityRequest):
    """
    Generator that yields one NDJSON line per step (start + terminal) and a
    final terminal event with `complete: true`.

    Fixed order (AC-5): sync_activities → sync_details → resolve_activity →
    [shuffle sequence, only last_run + not no_music] → activity
    post-processing (on the resolved activity_id) → summary.
    Halts on first error; every executed step emits a start (running)
    event and exactly one terminal complete/error event.
    """
    # Reject a concurrent second run.
    if not _process_lock.acquire(blocking=False):
        yield json.dumps({
            "complete": True,
            "success": False,
            "error": "A processing run is already in progress.",
        }) + "\n"
        return
    try:
        run_t0 = time.perf_counter()
        is_last_run = req.mode == "last_run"
        do_shuffle = is_last_run and req.music != "no_music"
        playlist_name = "Running" if req.music == "running" else "Jogging"
        has_error = False
        post_row: Optional[int] = None
        shuffle_completed = False

        # -------------------------------------------------------------------
        # Step 1: Sync Activities (always first — Bug #1 invariant, OQ-3)
        # -------------------------------------------------------------------
        yield json.dumps(_start_event("sync_activities")) + "\n"
        result = run_step("sync_activities", ultimate_task_executioner, force_task_id=4)
        yield json.dumps(_step_to_dict(result)) + "\n"
        if result.status == "error":
            has_error = True

        # -------------------------------------------------------------------
        # Step 2: Sync Activity Details
        # -------------------------------------------------------------------
        if not has_error:
            yield json.dumps(_start_event("sync_details")) + "\n"
            # vw_activity_ids_to_sync excludes the newest qualifying run so auto-sync
            # reserves it for manual processing; pass its activity_id explicitly when
            # it has not been downloaded yet.
            sync_aid: Optional[int] = None
            try:
                candidate_aid = _resolve_activity_id("Run" if is_last_run else "Walk")
                if candidate_aid is not None:
                    act = get_activity_by_id(candidate_aid)
                    if act and not act.get("is_downloaded"):
                        sync_aid = candidate_aid
            except Exception:
                sync_aid = None
            result = run_step("sync_details", ultimate_task_executioner, force_task_id=19, aid=sync_aid)
            yield json.dumps(_step_to_dict(result)) + "\n"
            if result.status == "error":
                has_error = True

        # -------------------------------------------------------------------
        # Step 3: Resolve Activity (view-based)
        # -------------------------------------------------------------------
        if not has_error:
            yield json.dumps(_start_event("resolve_activity")) + "\n"
            t0 = time.perf_counter()
            try:
                post_row = _resolve_activity_id("Run" if is_last_run else "Walk")
                # 004-007 OQ-1: emit the exact target's distance alongside the
                # resolve so the UI can size per-step estimates without a
                # pre-fetch (stale by design). One extra PK-scoped SELECT.
                distance_m = None
                try:
                    distance_m = one_sql_result(
                        "SELECT distance_m FROM activities.activities WHERE activity_id = %s",
                        (post_row,),
                    )
                    distance_m = float(distance_m) if distance_m is not None else None
                except Exception:
                    distance_m = None
                result = ProcessStepResult(
                    step_id="resolve_activity",
                    status="complete",
                    elapsed_ms=int((time.perf_counter() - t0) * 1000),
                    error=None,
                    result=ProcessStepResultData(distance_m=distance_m),
                )
            except Exception as e:
                post_row = None
                result = ProcessStepResult(
                    step_id="resolve_activity",
                    status="error",
                    elapsed_ms=int((time.perf_counter() - t0) * 1000),
                    error=str(e),
                    result=None,
                )
            yield json.dumps(_step_to_dict(result)) + "\n"
            if result.status == "error":
                has_error = True

        # -----------------------------------------------------------------------
        # Step 4: Playlist shuffle sequence (only last_run + not no_music)
        # Sub-steps in order; each emits start + terminal events (Bug #2).
        # Runs BEFORE post-processing per AC-5.
        # -----------------------------------------------------------------------
        playlist_id: Optional[str] = None
        track_ids: list = []
        if not has_error:
            if not do_shuffle:
                for sid in (
                    "lookup_playlist",
                    "insert_history",
                    "query_isrc_stats",
                    "send_to_spotify",
                    "verify_spotify",
                    "report_shuffle",
                ):
                    yield json.dumps(_step_to_dict(_skip_step(sid))) + "\n"
            else:
                # Query heard songs for the target playlist (playlist_name
                # scoped; the view derives its own time window — OQ-3).
                yield json.dumps(_start_event("lookup_playlist")) + "\n"
                t0 = time.perf_counter()
                try:
                    lookup_result = _lookup_playlist(playlist_name)
                except Exception as e:  # defensive: guarantee a terminal event (Bug #2)
                    lookup_result = ProcessStepResult(
                        step_id="lookup_playlist",
                        status="error",
                        elapsed_ms=int((time.perf_counter() - t0) * 1000),
                        error=str(e),
                        result=None,
                    )
                yield json.dumps(_step_to_dict(lookup_result)) + "\n"
                if lookup_result.status == "error":
                    has_error = True
                elif lookup_result.result:
                    playlist_id = lookup_result.result.playlist_id

                # Insert listening history from the heard songs.
                if not has_error:
                    yield json.dumps(_start_event("insert_history")) + "\n"
                    result = run_step("insert_history", _insert_listening_history, playlist_name)
                    yield json.dumps(_step_to_dict(result)) + "\n"
                    if result.status == "error":
                        has_error = True

                # Read the target playlist order (default_new_order asc).
                if not has_error:
                    yield json.dumps(_start_event("query_isrc_stats")) + "\n"
                    t0 = time.perf_counter()
                    try:
                        track_ids = _query_isrc_stats(playlist_id)
                        result = ProcessStepResult(
                            step_id="query_isrc_stats",
                            status="complete",
                            elapsed_ms=int((time.perf_counter() - t0) * 1000),
                            error=None,
                            result=None,
                        )
                    except Exception as e:
                        result = ProcessStepResult(
                            step_id="query_isrc_stats",
                            status="error",
                            elapsed_ms=int((time.perf_counter() - t0) * 1000),
                            error=str(e),
                            result=None,
                        )
                    yield json.dumps(_step_to_dict(result)) + "\n"
                    if result.status == "error":
                        has_error = True

                # Send the compiled order to Spotify (halt on failure —
                # never report success unverified).
                if not has_error:
                    yield json.dumps(_start_event("send_to_spotify")) + "\n"
                    result = run_step("send_to_spotify", _send_to_spotify, playlist_id, track_ids)
                    yield json.dumps(_step_to_dict(result)) + "\n"
                    if result.status == "error":
                        has_error = True

                # (Bug #1 fix): re-pull from Spotify and refresh the
                # stored order so future vw_watch_music_heard runs are correct.
                if not has_error:
                    yield json.dumps(_start_event("verify_spotify")) + "\n"
                    result = run_step("verify_spotify", verify_spotify, playlist_id)
                    yield json.dumps(_step_to_dict(result)) + "\n"
                    if result.status == "error":
                        has_error = True

                # Report the shuffled song count.
                if not has_error:
                    yield json.dumps(_start_event("report_shuffle")) + "\n"
                    result = _run_step_data("report_shuffle", _report_shuffle, playlist_id)
                    yield json.dumps(_step_to_dict(result)) + "\n"
                    if result.status == "error":
                        has_error = True
                    else:
                        shuffle_completed = True

        # -----------------------------------------------------------------------
        # Step 5: Activity Post-processing substeps (elevation/smoothing +
        # segment matching) on the resolved activity_id. Runs after the shuffle
        # sequence per AC-5; each executed substep emits start + terminal.
        # -----------------------------------------------------------------------
        if not has_error:
            from pifitness.activities.smoothing import activity_post_processing_steps

            if not post_row:
                # No resolvable activity: skip all known substeps
                skipped_substeps = [
                    "insert_heartrate",
                    "assign_elevation_reference_time",
                    "smooth_elevation_spikes_by_time",
                    "smooth_elevation_python_time",
                    "update_elevation_reference_by_time",
                    "resample_activity_to_distance",
                    "smooth_elevation_spikes_by_distance",
                    "smooth_elevation_python_distance",
                    "smooth_elevation_python_reference",
                    "update_elevation_reference_by_distance",
                    "build_activity_path",
                    "segment_match_segments",
                    "segment_pair_generation",
                    "segment_polygon_match",
                    "segment_mass_confirm_1",
                    "segment_hausdorff_match",
                    "segment_mass_confirm_2",
                    "segment_frechet_match",
                    "segment_mass_confirm_3",
                    "segment_update_details",
                ]
                for sid in skipped_substeps:
                    yield json.dumps(_step_to_dict(_skip_step(sid))) + "\n"
            else:
                try:
                    substeps = activity_post_processing_steps(post_row)
                except Exception as e:  # defensive: guarantee a terminal event (Bug #2)
                    substeps = [("post_processing", 0, str(e))]
                # Bug 004-007-7-5: the generator yields a start marker
                # (step_id, None, None) BEFORE each sub-step runs and the
                # terminal (step_id, ms, error) AFTER — emit 'running' at the
                # marker so the UI can animate while the step executes.
                for step_id, elapsed_ms, error in substeps:
                    if elapsed_ms is None and error is None:
                        yield json.dumps(_start_event(step_id)) + "\n"
                        continue
                    if error:
                        has_error = True
                        step = ProcessStepResult(
                            step_id=step_id,
                            status="error",
                            elapsed_ms=elapsed_ms,
                            error=error,
                            result=None,
                        )
                    else:
                        step = ProcessStepResult(
                            step_id=step_id,
                            status="complete",
                            elapsed_ms=elapsed_ms,
                            error=None,
                            result=None,
                        )
                    yield json.dumps(_step_to_dict(step)) + "\n"
                    if has_error:
                        break

        # -----------------------------------------------------------------------
        # End-of-run summary
        # -----------------------------------------------------------------------
        summary_payload = None
        if not has_error:
            total_elapsed_ms = int((time.perf_counter() - run_t0) * 1000)
            summary_payload = _build_process_summary(shuffle_completed, post_row, total_elapsed_ms)

        # Terminal event
        terminal = {"complete": True, "success": not has_error}
        if summary_payload is not None:
            terminal["summary"] = summary_payload.model_dump(mode="json")
        yield json.dumps(terminal) + "\n"

    except Exception as e:
        yield json.dumps({"complete": True, "success": False, "error": f"Internal server error: {str(e)}"}) + "\n"
    finally:
        # Always release the guard so future runs are not locked out.
        _process_lock.release()


@router.post("/process")
async def process_activity(req: ProcessActivityRequest):
    """
    Run the activity processing pipeline (NDJSON stream).

    Fixed order (AC-5), halting on first error:
      sync_activities → sync_details → resolve_activity →
      [shuffle sequence, only last_run + not no_music] →
      activity post-processing substeps (on the resolved activity_id) →
      summary + terminal event.

    Every executed step emits a start (running) event and exactly one terminal
    complete/error event. One run at a time.
    """
    return StreamingResponse(
        process_generator(req),
        media_type="application/x-ndjson",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------------------------------------------------------------------
# Internal step implementations
# ---------------------------------------------------------------------------


def _lookup_playlist(playlist_name: str) -> ProcessStepResult:
    """Query vw_watch_music_heard for the given playlist name."""
    t0 = time.perf_counter()
    try:
        rows = sql_to_dict(
            "SELECT * FROM activities.vw_watch_music_heard "
            "WHERE playlist_name = %s "
            "ORDER BY track_order",
            (playlist_name,),
        )
        song_count = len(rows)
        if song_count == 0:
            raise ValueError(f"No songs found for playlist '{playlist_name}'")
        first_song = str(rows[0]["track_name_clean"])
        last_song = str(rows[song_count - 1]["track_name_clean"])
        parent_playlist_id = str(rows[0]["playlist_id"])
        target_ids = sql_to_list(
            "SELECT DISTINCT target_playlist_id FROM music.vw_playlist_shuffle_targets "
            "WHERE parent_playlist_id = %s "
            "ORDER BY target_playlist_id",
            (parent_playlist_id,),
        )
        if not target_ids:
            raise ValueError(
                f"No target_playlist_id found in music.vw_playlist_shuffle_targets "
                f"for playlist '{parent_playlist_id}'"
            )
        playlist_id = str(target_ids[0])
        elapsed = int((time.perf_counter() - t0) * 1000)
        return ProcessStepResult(
            step_id="lookup_playlist",
            status="complete",
            elapsed_ms=elapsed,
            error=None,
            result=ProcessStepResultData(
                song_count=song_count,
                first_song=first_song,
                last_song=last_song,
                playlist_shuffled=None,
                playlist_id=playlist_id,
            ),
        )
    except Exception as e:
        elapsed = int((time.perf_counter() - t0) * 1000)
        return ProcessStepResult(
            step_id="lookup_playlist",
            status="error",
            elapsed_ms=elapsed,
            error=str(e),
            result=None,
        )


def _insert_listening_history(playlist_name: str) -> Optional[ProcessStepResultData]:
    """Truncate temp_listening_history, insert from vw_watch_music_heard, reconcile."""
    conn = get_conn(alchemy=True)
    insert_sql = f"SELECT played_at_utc, isrc, playlist_id FROM activities.vw_watch_music_heard WHERE playlist_name = '{playlist_name}'"
  
    # Reconcile into listening_history
    reconcile_sql = f"""INSERT INTO music.listening_history (
        played_at_utc, isrc, playlist_id)
        {insert_sql}
        ON CONFLICT(played_at_utc, isrc) DO NOTHING;"""
    err = qec(reconcile_sql)
    if err:
        raise ValueError(f"Error reconciling listening history: {err}")

    return None


def _query_isrc_stats(playlist_id: str) -> list:
    """Track send order from music.vw_playlist_isrc_stats (default_new_order asc).

    Filter by target_playlist_id. When minutes_to_sync is between 1 and 9998,
    cap tracks by cumulative_playlist_minutes; when NULL, 0, or >= 9999,
    return all tracks.
    """
    sql = (
        "SELECT track_id FROM music.vw_playlist_isrc_stats "
        "WHERE target_playlist_id = %s "
        "  AND ("
        "    minutes_to_sync IS NULL "
        "    OR minutes_to_sync = 0 "
        "    OR minutes_to_sync >= 9999 "
        "    OR cumulative_playlist_minutes <= minutes_to_sync"
        "  ) "
        "ORDER BY default_new_order ASC"
    )
    track_ids = sql_to_list(sql, (playlist_id,))
    if not track_ids:
        raise ValueError(f"No tracks returned by music.vw_playlist_isrc_stats for playlist '{playlist_id}'")
    return track_ids


def _send_to_spotify(playlist_id: str, track_ids: list) -> None:
    """Atomically replace the target playlist with the compiled track list."""
    client = get_spotify_client()
    playlist_upload(client, list_id=playlist_id, track_list=track_ids)


def verify_spotify(playlist_id: str) -> None:
    """After a successful send, re-pull the target playlist
    from Spotify and refresh the stored track order in music.playlist_isrcs.

    This step actively verifies its effect. playlist_to_db can silently
    no-op (early return) when no usable Spotify client is available, so we
    (1) require a working client up front and (2) confirm music.playlist_isrcs
    was actually refreshed before reporting success.
    """
    client = get_spotify_client()
    if client is None or client.get("client") is None:
        raise RuntimeError(
            "verify_spotify: could not obtain a usable Spotify client "
            "(rate-limited or token unavailable) — cannot re-pull playlist details."
        )

    playlist_to_db(client, list_id=playlist_id)

    # Confirm the re-pull actually refreshed the stored order in the DB.
    fresh = one_sql_result(
        "SELECT max(updated_at_utc) >= (CURRENT_TIMESTAMP - interval '5 minutes') "
        "FROM music.playlist_isrcs WHERE playlist_id = %s",
        (playlist_id,),
    )
    if not fresh:
        raise RuntimeError(
            f"verify_spotify: music.playlist_isrcs not refreshed for playlist "
            f"'{playlist_id}' (updated_at_utc not recent) — the stored order was "
            f"not updated to reflect the Spotify send."
        )


def _report_shuffle(playlist_id: str) -> ProcessStepResultData:
    """Report the number of tracks sent to Spotify (target playlist)."""
    count = one_sql_result(
        "SELECT count(*) FROM music.playlist_isrcs WHERE playlist_id = %s",
        (playlist_id,),
    )
    if count is None:
        raise ValueError(f"Could not count tracks for playlist '{playlist_id}'")
    return ProcessStepResultData(
        songs_sent=int(count),
        playlist_id=str(playlist_id),
    )


def _build_process_summary(
    shuffle_completed: bool,
    activity_id: Optional[int],
    total_elapsed_ms: Optional[int] = None,
) -> ProcessSummaryData:
    """Build the end-of-run summary.

    Read-only DB reads; any failure degrades the affected fields to null so the
    summary can never convert a successful run into an error.
    """
    segments_matched: Optional[int] = None
    courses_matched: Optional[int] = None
    course_found: Optional[bool] = None
    course_name: Optional[str] = None
    if activity_id is not None:
        try:
            seg_count = one_sql_result(
                "SELECT count(*) FROM activities.segments_details WHERE activity_id = %s",
                (activity_id,),
            )
            segments_matched = int(seg_count) if seg_count is not None else 0
            course_rows = sql_to_dict(
                """SELECT s.segment_name
                   FROM activities.segments_details sd
                   JOIN activities.segments s ON s.segment_id = sd.segment_id
                   WHERE sd.activity_id = %s AND s.is_course
                   ORDER BY sd.start_time_utc""",
                (activity_id,),
            )
            courses_matched = len(course_rows)
            course_found = bool(course_rows)
            course_name = course_rows[0]["segment_name"] if course_rows else None
        except Exception as e:
            print(f"[activities] End-of-run summary DB read failed: {e}")
            segments_matched = None
            courses_matched = None
            course_found = None
            course_name = None
    return ProcessSummaryData(
        total_elapsed_ms=total_elapsed_ms,
        playlist_shuffled=True if shuffle_completed else None,
        segments_matched=segments_matched,
        courses_matched=courses_matched,
        course_found=course_found,
        course_name=course_name,
        activity_id=activity_id,
    )


# ---------------------------------------------------------------------------
# Activity Report endpoint (009-001, reworked 004-006)
# ---------------------------------------------------------------------------


def _format_total_time(total_time_s: float) -> str:
    """Format seconds (e.g. 3723.456) as h:mm:ss.ms (e.g. 1:02:03.456)."""
    if total_time_s is None:
        return "--:--:--.---"
    total_ms = int(round(float(total_time_s) * 1000))
    hours, rem = divmod(total_ms, 3600_000)
    minutes, rem = divmod(rem, 60_000)
    seconds, ms = divmod(rem, 1000)
    return f"{hours}:{minutes:02d}:{seconds:02d}.{ms:03d}"


def _format_pace(distance_mi: float, total_time_s: float) -> str:
    """Format pace as m:ss.ms/mi from miles and seconds (e.g. 8:30.25/mi)."""
    if not distance_mi or not total_time_s or float(distance_mi) <= 0:
        return "--:--.--/mi"
    secs_per_mi = float(total_time_s) / float(distance_mi)
    minutes = int(secs_per_mi // 60)
    remainder = secs_per_mi - (minutes * 60)
    return f"{minutes}:{remainder:05.2f}/mi"


def _safe_float(value) -> Optional[float]:
    """Coerce to float; None/blank/NaN-safe (009-007 AC-1 Walk 500 fix)."""
    if value is None:
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    if result != result:  # NaN guard
        return None
    return result


def _safe_int(value) -> Optional[int]:
    """Coerce to int; None-safe (009-007 AC-1 Walk 500 fix)."""
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _safe_float_default(value, default: float = 0.0) -> float:
    """Coerce to float with a numeric default for required (non-null) fields."""
    result = _safe_float(value)
    return default if result is None else result


def _safe_int_default(value, default: int = 0) -> int:
    """Coerce to int with a numeric default for required (non-null) fields."""
    result = _safe_int(value)
    return default if result is None else result


_METERS_TO_FEET = 3.28084


def _negate_delta(value) -> Optional[float]:
    """Convert reference - current (positive = faster) to this run - baseline (negative = faster)."""
    num = _safe_float(value)
    return -num if num is not None else None


def _map_mile_splits(raw_splits: list) -> list[ActivityMileSplit]:
    """Convert query split dicts into ActivityMileSplit models."""
    mapped: list[ActivityMileSplit] = []
    for s in raw_splits or []:
        mile_num = _safe_int(s.get('mile_index') if 'mile_index' in s else s.get('mile_number'))
        if mile_num is None:
            continue
        mapped.append(
            ActivityMileSplit(
                mile_number=mile_num,
                distance_m=_safe_float_default(s.get('distance_m'), 0.0),
                elapsed_s=_safe_float(s.get('elapsed_s')),
                pace_s_per_mi=_safe_float(s.get('pace_s_per_mi')),
                avg_hr=_safe_float(s.get('avg_hr')),
                is_partial=bool(s.get('is_partial')),
            )
        )
    return mapped


def _row_to_metric_snapshot(
    row: dict,
    *,
    elevation_gain_m: Optional[float] = None,
    nutrition: Optional[dict] = None,
    distance_mi: Optional[float] = None,
) -> ActivityMetricSnapshot:
    """Map a leaderboard or activity row dict into an ActivityMetricSnapshot."""
    elapsed_s = _safe_float(row.get('elapsed_duration_s') if 'elapsed_duration_s' in row else row.get('duration_elapsed_s'))
    pace_s_per_mi = None
    if elapsed_s is not None and distance_mi is not None and distance_mi > 0:
        pace_s_per_mi = round(elapsed_s / distance_mi, 2)

    elev_ft = round(elevation_gain_m * _METERS_TO_FEET, 1) if elevation_gain_m is not None else None
    nut = nutrition or {}
    start_val = row.get('start_time_utc')
    return ActivityMetricSnapshot(
        activity_id=_safe_int(row.get('activity_id')),
        start_time_utc=str(start_val) if start_val is not None else None,
        elapsed_duration_s=elapsed_s,
        pace_s_per_mi=pace_s_per_mi,
        pace_str=str(row['pace_str']) if row.get('pace_str') is not None else _format_pace(distance_mi or 0.0, elapsed_s),
        avg_hr=_safe_float(row.get('avg_hr')),
        max_hr=_safe_float(row.get('max_hr')),
        elevation_gain_ft=elev_ft,
        vo2_max_value=_safe_float(row.get('vo2_max_value')),
        resting_hr_asleep=_safe_float(row.get('resting_hr_asleep')),
        resting_hr_awake=_safe_float(row.get('resting_hr_awake')),
        weight_lb=_safe_float(row.get('weight_lb')),
        fat_pct=_safe_float(row.get('fat_pct')),
        muscle_pct=_safe_float(row.get('muscle_pct')),
        training_load_acute=_safe_float(row.get('training_load_acute')),
        training_load_pct=_safe_float(row.get('training_load_pct')),
        sleep_hours=_safe_float(row.get('sleep_hours')),
        sleep_score=_safe_float(row.get('sleep_score')),
        awake_hours=_safe_float(row.get('awake_hours')),
        avg_perf=_safe_float(row.get('avg_perf')),
        avg_cadence=_safe_float(row.get('avg_cadence')),
        avg_stride_length=_safe_float(row.get('avg_stride_length')),
        avg_gct=_safe_float(row.get('avg_gct')),
        avg_vert_osc=_safe_float(row.get('avg_vert_osc')),
        avg_vert_ratio=_safe_float(row.get('avg_vert_ratio')),
        avg_balance=_safe_float(row.get('avg_balance')),
        avg_temp=_safe_float(row.get('avg_temp')),
        altitude_acclimation_m=_safe_float(row.get('altitude_acclimation_m')),
        heat_acclimation_pct=_safe_float(row.get('heat_acclimation_pct')),
        caffeine_2h_mg=_safe_float(nut.get('caffeine_2h_mg')),
        kcal_2h=_safe_float(nut.get('kcal_2h')),
        kcal_12h=_safe_float(nut.get('kcal_12h')),
    )


def _lookup_nearest_hr(series: list, dist_m: float) -> Optional[float]:
    """Find the heartrate_bpm of the series point closest to dist_m."""
    if not series:
        return None
    best = min(series, key=lambda pt: abs(_safe_float_default(pt.get('distance_m'), 0.0) - dist_m))
    return _safe_float(best.get('heartrate_bpm'))


def _merge_aligned_series(
    current_series: list,
    prior_series: list,
    all_time_series: list,
) -> list[ActivityAlignedSeriesPoint]:
    """Merge current and baseline downsampled series keyed by cumulative distance."""
    merged: list[ActivityAlignedSeriesPoint] = []
    for pt in current_series or []:
        dist_m = _safe_float_default(pt.get('distance_m'), 0.0)
        merged.append(
            ActivityAlignedSeriesPoint(
                distance_m=dist_m,
                elevation_m=_safe_float(pt.get('elevation_m')),
                heartrate_bpm=_safe_float(pt.get('heartrate_bpm')),
                prior_heartrate_bpm=_lookup_nearest_hr(prior_series, dist_m) if prior_series else None,
                all_time_heartrate_bpm=_lookup_nearest_hr(all_time_series, dist_m) if all_time_series else None,
            )
        )
    return merged


def _assemble_activity_report(
    resolved_id: int,
    target: dict,
    *,
    override_course_segment_id: Optional[int] = None,
    override_course_name: Optional[str] = None,
    override_is_course: Optional[bool] = None,
    segment_slice: Optional[dict] = None,
    segment_row: Optional[dict] = None,
) -> ActivityReport:
    """Assemble an ActivityReport payload for one qualifying activity."""
    activity_type_name = str(target.get('activity_type_name') or '')
    is_runish = 'run' in activity_type_name.lower()

    if segment_slice is not None:
        chart_rows = []
        course_path = segment_slice.get('path_coords') or []
    else:
        chart_rows = get_activity_report_charts(resolved_id) or []
        course_path = get_activity_course_path(resolved_id) or []

    effort_rows = get_activity_report_efforts(resolved_id) or []
    effort_rows = [r for r in effort_rows if r.get('segment_id') is not None]
    course_row = next((r for r in effort_rows if r.get('is_course')), None)

    if segment_slice is not None:
        distance_m = _safe_float_default(segment_slice.get('distance_m'), 0.0)
        distance_mi = _safe_float(segment_row.get('distance_mi') if segment_row else None)
        if distance_mi is None:
            distance_mi = round(distance_m / 1609.344, 2) if distance_m > 0 else 0.0
        distance_display = f"{distance_mi:.2f} mi"
        total_time_raw = _safe_float(segment_row.get('elapsed_duration_s') if segment_row else None)
        total_time_text = _format_total_time(total_time_raw)
        total_time_display = total_time_text
        pace_text = _format_pace(distance_mi, total_time_raw)
        raw_pace_str = segment_row.get('pace_str') if segment_row else None
        pace_display = str(raw_pace_str) if raw_pace_str is not None else pace_text
        elevation_m_gain = _safe_float(segment_slice.get('elevation_m_gain'))
        hr_median = _safe_float(segment_row.get('avg_hr') if segment_row else None)
        hr_max = _safe_float(segment_row.get('max_hr') if segment_row else None)
    else:
        distance_mi = _safe_float(target.get('distance_mi'))
        distance_mi = distance_mi if distance_mi is not None else 0.0
        distance_m = _safe_float_default(target.get('distance_m'), 0.0)
        distance_display = str(target.get('distance_display') or '')
        total_time_raw = _safe_float(target.get('duration_elapsed_s'))
        total_time_text = _format_total_time(total_time_raw)
        total_time_display = str(target.get('total_time_display') or '')
        pace_text = _format_pace(distance_mi, total_time_raw)
        pace_display = str(target.get('pace_display') or '')
        elevation_m_gain = _safe_float(target.get('elevation_m_gain'))
        hr_median = _safe_float(target.get('hr_median'))
        hr_max = _safe_float(target.get('hr_maximum'))

    header = ActivityReportHeader(
        start_utc=str(target['start_time_utc']) if target.get('start_time_utc') is not None else '',
        distance_mi=distance_mi,
        distance_display=distance_display,
        elevation_m_gain=elevation_m_gain,
        total_time_s=_safe_float_default(total_time_raw, 0.0),
        total_time_text=total_time_text,
        total_time_display=total_time_display,
        pace_text=pace_text,
        pace_display=pace_display,
        hr_median=hr_median,
        hr_max=hr_max,
        activity_name=override_course_name if override_course_name else target.get('activity_name'),
        activity_type_name=activity_type_name,
        distance_m=distance_m,
    )

    nav = ActivityReportNav(
        prev_activity_id=_safe_int(target.get('prev_activity_id')),
        next_activity_id=_safe_int(target.get('next_activity_id')),
    )

    course = None
    segments = []
    if override_course_segment_id is not None:
        matched_row = next(
            (r for r in effort_rows if _safe_int(r.get('segment_id')) == override_course_segment_id),
            None,
        )
        course = ActivityReportSegment(
            segment_id=override_course_segment_id,
            name=override_course_name or (str(matched_row.get('segment_name') or '') if matched_row else ''),
            is_course=bool(override_is_course) if override_is_course is not None else True,
            all_time_rank=_safe_int(matched_row.get('all_time_rank')) if matched_row else None,
            total_attempts=_safe_int_default(matched_row.get('total_attempts'), 0) if matched_row else 0,
            prior_delta_s=_negate_delta(matched_row.get('prior_delta_s')) if matched_row else None,
            best_delta_s=_negate_delta(matched_row.get('best_delta_s')) if matched_row else None,
        )
    elif course_row:
        course = ActivityReportSegment(
            segment_id=_safe_int_default(course_row.get('segment_id'), 0),
            name=str(course_row.get('segment_name') or ''),
            is_course=True,
            all_time_rank=_safe_int(course_row.get('all_time_rank')),
            total_attempts=_safe_int_default(course_row.get('total_attempts'), 0),
            prior_delta_s=_negate_delta(course_row.get('prior_delta_s')),
            best_delta_s=_negate_delta(course_row.get('best_delta_s')),
        )

    for r in effort_rows:
        if r.get('is_course'):
            continue
        if r.get('segment_id') is None:
            continue
        segments.append(ActivityReportSegment(
            segment_id=_safe_int_default(r.get('segment_id'), 0),
            name=str(r.get('segment_name') or ''),
            is_course=False,
            all_time_rank=_safe_int(r.get('all_time_rank')),
            total_attempts=_safe_int_default(r.get('total_attempts'), 0),
            prior_delta_s=_negate_delta(r.get('prior_delta_s')),
            best_delta_s=_negate_delta(r.get('best_delta_s')),
        ))

    efficiency = None
    if course_row and is_runish:
        def _metric(current_key: str, avg_key: str) -> ActivityEfficiencyMetric:
            return ActivityEfficiencyMetric(
                current=_safe_float(course_row.get(current_key)),
                prior10_avg=_safe_float(course_row.get(avg_key)),
            )
        efficiency = ActivityReportEfficiency(
            avg_cadence=_metric('avg_cadence', 'prior10_avg_cadence'),
            avg_stride_length=_metric('avg_stride_length', 'prior10_avg_stride_length'),
            avg_gct=_metric('avg_gct', 'prior10_avg_gct'),
            avg_vert_ratio=_metric('avg_vert_ratio', 'prior10_avg_vert_ratio'),
        )

    if segment_slice is not None:
        charts = ActivityReportCharts(
            elevation=[
                ActivityElevationPoint(
                    distance_m=_safe_float_default(r.get('distance_m'), 0.0),
                    elevation_m=_safe_float_default(r.get('elevation_m'), 0.0),
                )
                for r in (segment_slice.get('elevation') or [])
            ],
            heartrate=[
                ActivityHeartratePoint(
                    distance_m=_safe_float_default(r.get('distance_m'), 0.0),
                    heartrate_bpm=_safe_float(r.get('heartrate_bpm')),
                )
                for r in (segment_slice.get('heartrate') or [])
            ],
        )
    else:
        charts = ActivityReportCharts(
            elevation=[
                ActivityElevationPoint(
                    distance_m=_safe_float_default(r.get('distance_m'), 0.0),
                    elevation_m=_safe_float_default(r.get('elevation_m'), 0.0),
                )
                for r in chart_rows
            ],
            heartrate=[
                ActivityHeartratePoint(
                    distance_m=_safe_float_default(r.get('distance_m'), 0.0),
                    heartrate_bpm=_safe_float(r.get('heartrate_bpm')),
                )
                for r in chart_rows
            ],
        )

    safe_path: list = []
    for pt in course_path:
        try:
            safe_path.append([float(pt[0]), float(pt[1])])
        except (TypeError, ValueError, IndexError):
            continue

    if segment_slice is not None:
        mile_splits = []
    else:
        try:
            raw_splits = get_activity_mile_splits(resolved_id) or []
        except Exception:
            raw_splits = []
        mile_splits = _map_mile_splits(raw_splits)

    current_cache = get_activity_report_cache(resolved_id) or {}
    raw_nutrition = current_cache.get('nutrition') or {}
    nutrition = ActivityNutritionSnapshot(
        caffeine_2h_mg=_safe_float(raw_nutrition.get('caffeine_2h_mg')),
        kcal_2h=_safe_float(raw_nutrition.get('kcal_2h')),
        kcal_12h=_safe_float(raw_nutrition.get('kcal_12h')),
    )
    if segment_slice is not None:
        current_series = segment_slice.get('series') or []
    else:
        current_series = current_cache.get('series') or chart_rows

    current_metrics = _row_to_metric_snapshot(
        {
            'activity_id': resolved_id,
            'start_time_utc': target.get('start_time_utc'),
            'elapsed_duration_s': total_time_raw,
            'avg_hr': hr_median,
            'max_hr': hr_max,
        },
        elevation_gain_m=elevation_m_gain,
        nutrition=raw_nutrition,
        distance_mi=distance_mi,
    )

    baselines: dict[str, Optional[ActivityBaseline]] = {
        'prior': None,
        'best_cycle': None,
        'best_365': None,
        'all_time': None,
    }
    comparable_history: list[ActivityMetricSnapshot] = []
    effort_distribution: list[ActivityEffortPoint] = []
    prior_series: list = []
    all_time_series: list = []

    course_segment_id = override_course_segment_id if override_course_segment_id is not None else (course.segment_id if course is not None else None)
    if course_segment_id is not None:
        baseline_bundle = get_course_comparison_baselines(course_segment_id, resolved_id)
        if baseline_bundle.get('current'):
            current_metrics = _row_to_metric_snapshot(
                baseline_bundle['current'],
                elevation_gain_m=elevation_m_gain,
                nutrition=raw_nutrition,
                distance_mi=distance_mi,
            )

        baseline_labels = {
            'prior': 'Prior',
            'best_cycle': 'Best Cycle',
            'best_365': 'Best 365d',
            'all_time': 'All-time',
        }
        for key, label in baseline_labels.items():
            row = baseline_bundle.get(key)
            if not row:
                continue
            base_id = _safe_int(row.get('activity_id'))
            base_cache = get_activity_report_cache(base_id) if base_id is not None else None
            base_nutrition = (base_cache or {}).get('nutrition') if base_cache else None
            if segment_slice is None:
                if key == 'prior' and base_cache:
                    prior_series = base_cache.get('series') or []
                if key == 'all_time' and base_cache:
                    all_time_series = base_cache.get('series') or []
                try:
                    base_splits = _map_mile_splits(get_activity_mile_splits(base_id)) if base_id is not None else []
                except Exception:
                    base_splits = []
            else:
                base_splits = []
            baselines[key] = ActivityBaseline(
                key=key,
                label=label,
                activity_id=base_id,
                start_time_utc=str(row.get('start_time_utc')) if row.get('start_time_utc') is not None else None,
                metrics=_row_to_metric_snapshot(
                    row,
                    elevation_gain_m=elevation_m_gain,
                    nutrition=base_nutrition,
                    distance_mi=distance_mi,
                ),
                mile_splits=base_splits,
            )

        comparable_history = [
            _row_to_metric_snapshot(h, elevation_gain_m=elevation_m_gain, distance_mi=distance_mi)
            for h in (baseline_bundle.get('history') or [])
        ]

        prior_id = baselines['prior'].activity_id if baselines['prior'] else None
        all_time_id = baselines['all_time'].activity_id if baselines['all_time'] else None
        raw_efforts = get_course_effort_distribution(course_segment_id) or []
        for idx, eff in enumerate(raw_efforts, start=1):
            eff_id = _safe_int_default(eff.get('activity_id'), 0)
            dur_s = _safe_float_default(eff.get('elapsed_duration_s'), 0.0)
            effort_distribution.append(
                ActivityEffortPoint(
                    activity_id=eff_id,
                    start_time_utc=str(eff.get('start_time_utc')) if eff.get('start_time_utc') is not None else None,
                    elapsed_duration_s=dur_s,
                    rank=idx,
                    is_current=(eff_id == resolved_id),
                    is_prior=(prior_id is not None and eff_id == prior_id),
                    is_all_time=(all_time_id is not None and eff_id == all_time_id),
                    bucket_minute=int(dur_s // 60),
                )
            )

    aligned_series = _merge_aligned_series(current_series, prior_series, all_time_series)
    is_first_attempt = course_segment_id is None or baselines.get('prior') is None
    has_gps = bool(safe_path)

    return ActivityReport(
        activity_id=resolved_id,
        nav=nav,
        header=header,
        course=course,
        segments=segments,
        has_segments=bool(course_row or segments or override_course_segment_id is not None),
        efficiency=efficiency,
        charts=charts,
        course_path=safe_path,
        is_first_attempt=is_first_attempt,
        has_gps=has_gps,
        metrics=current_metrics,
        baselines=baselines,
        aligned_series=aligned_series,
        effort_distribution=effort_distribution,
        mile_splits=mile_splits,
        nutrition=nutrition,
        comparable_history=comparable_history,
    )


@router.get("/report")
async def get_activity_report(activity_id: Optional[int] = None):
    """
    Get the Recent Activity Report.

    Resolves the target via activities.f_report_header: no id = newest
    qualifying activity (run/walk/hike/trail, >1000 m, non-null path —
    resolved OQ-1 B); an explicit activity_id selects that qualifying
    activity and returns its prev/next nav ids. Header displays + HR come
    from the same single call; charts, course path, and efforts are separate
    activity-scoped queries (~1 ms each). Read-only; no writes.

    Args:
        activity_id: Optional qualifying activity id; default = newest.

    Returns:
        ActivityReport matching the cross-surface contract.
    """
    try:
        target = get_activity_report_target(activity_id)
        if target is None:
            raise HTTPException(
                status_code=404,
                detail=f"No qualifying activity for activity_id={activity_id}",
            )
        resolved_id = int(target['activity_id'])
        report = _assemble_activity_report(resolved_id, target)
        return report.model_dump(mode="json")

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch activity report: {str(e)}",
        )


@router.get("/search")
async def search_activities_route(
    activity_type: Optional[str] = None,
    min_distance_mi: Optional[float] = None,
    max_distance_mi: Optional[float] = None,
    limit: int = 50,
):
    """Search newest-first matching activities filtered by type and distance range (miles)."""
    try:
        rows = search_matching_activities(
            activity_type=activity_type,
            min_distance_mi=min_distance_mi,
            max_distance_mi=max_distance_mi,
            limit=limit,
        )
        matches = [
            ActivitySearchMatch(
                activity_id=_safe_int_default(r.get('activity_id'), 0),
                activity_name=r.get('activity_name'),
                activity_type_name=r.get('activity_type_name'),
                start_time_utc=str(r['start_time_utc']) if r.get('start_time_utc') is not None else None,
                distance_mi=_safe_float(r.get('distance_mi')),
                elapsed_duration_s=_safe_float(r.get('duration_elapsed_s')),
            ).model_dump(mode="json")
            for r in rows
        ]
        return matches
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to search matching activities: {str(e)}",
        )


# ---------------------------------------------------------------------------
# Leaderboards (009-002)
# ---------------------------------------------------------------------------

VALID_LEADERBOARD_KINDS = ('course', 'segment')
VALID_LEADERBOARD_ACTIVITY_TYPES = ('Run', 'Trail Run', 'Hike', 'Walk', 'Bike', 'Ski')


@router.get("/leaderboard/segments")
async def get_leaderboard_segments_route(
    name: Optional[str] = None,
    kind: Optional[str] = None,
    min_distance: float = 0.0,
    activity_type: Optional[str] = None,
):
    """
    Get the filterable segment/course list for the Leaderboards page.

    Thin handler: validate -> call the SQL helper (all filtering is
    server-side in `activities.vw_segments_effort_stats`) -> return rows.
    Returns a bare JSON array matching the SegmentListRow[] contract consumed
    by `API.activities.getLeaderboardSegments`.

    Args:
        name: Case-insensitive substring on segment_name; empty/omitted = any.
        kind: 'course' | 'segment' | omitted (both).
        min_distance: Minimum distance in miles; 0 = any.
        activity_type: One of VALID_LEADERBOARD_ACTIVITY_TYPES; omitted = any.

    Returns:
        List[SegmentListRow]
    """
    if kind is not None and kind not in VALID_LEADERBOARD_KINDS:
        raise HTTPException(
            status_code=422,
            detail=f"kind must be one of {list(VALID_LEADERBOARD_KINDS)} or omitted",
        )
    if activity_type is not None and activity_type not in VALID_LEADERBOARD_ACTIVITY_TYPES:
        raise HTTPException(
            status_code=422,
            detail=f"activity_type must be one of {list(VALID_LEADERBOARD_ACTIVITY_TYPES)} or omitted",
        )
    if min_distance < 0:
        raise HTTPException(status_code=422, detail="min_distance must be >= 0")

    try:
        rows = get_leaderboard_segments(
            name=name or None,
            kind=kind,
            min_distance=min_distance,
            activity_type=activity_type,
        )
        return rows or []
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch leaderboard segments: {str(e)}",
        )


@router.get("/leaderboard/{segment_id}")
async def get_leaderboard_route(segment_id: int):
    """
    Get the ranked effort leaderboard for one segment/course.

    Serves the live `activities.vw_segment_leaderboard` view directly (OQ-2:
    the legacy leaderboard_update is a no-write on-demand SELECT, so no refresh
    call is made; "refresh" for the client is simply re-fetching this endpoint).
    gap_s is computed server-side by the helper; all four rank columns are
    returned so range/type switching stays client-side. `cycle_name`
    carries the view's recency bucket, which is the client's
    authoritative membership signal for the lollipop buckets and the Range window.

    Args:
        segment_id: The target segment/course id.

    Returns:
        Leaderboard matching the cross-surface contract.
    """
    try:
        rows = get_segment_leaderboard(segment_id)
        if not rows:
            raise HTTPException(
                status_code=404,
                detail=f"No leaderboard data found for segment_id={segment_id}",
            )

        first = rows[0]
        efforts = [
            LeaderboardEffort(
                activity_id=_safe_int_default(r.get('activity_id'), 0),
                activity_start_point=_safe_int_default(r.get('activity_start_point'), 0),
                activity_end_point=_safe_int_default(r.get('activity_end_point'), 0),
                rank=_safe_int_default(r.get('rank'), 0),
                all_time_rank=_safe_int(r.get('all_time_rank')),
                last_365_rank=_safe_int(r.get('last_365_rank')),
                current_cycle_rank=_safe_int(r.get('current_cycle_rank')),
                recency_rank=_safe_int(r.get('recency_rank')),
                cycle_name=r.get('cycle_name'),
                start_time_utc=str(r.get('start_time_utc') or ''),
                elapsed_duration_s=_safe_float_default(r.get('elapsed_duration_s'), 0.0),
                gap_s=_safe_float_default(r.get('gap_s'), 0.0),
                pace_str=r.get('pace_str'),
                avg_hr=_safe_float(r.get('avg_hr')),
                max_hr=_safe_float(r.get('max_hr')),
                vo2_max_value=_safe_float(r.get('vo2_max_value')),
                resting_hr_asleep=_safe_float(r.get('resting_hr_asleep')),
                resting_hr_awake=_safe_float(r.get('resting_hr_awake')),
                training_load_acute=_safe_float(r.get('training_load_acute')),
                training_load_pct=_safe_float(r.get('training_load_pct')),
                weight_lb=_safe_float(r.get('weight_lb')),
                fat_pct=_safe_float(r.get('fat_pct')),
                muscle_pct=_safe_float(r.get('muscle_pct')),
                avg_cadence=_safe_float(r.get('avg_cadence')),
                avg_vert_osc=_safe_float(r.get('avg_vert_osc')),
                avg_vert_ratio=_safe_float(r.get('avg_vert_ratio')),
                avg_gct=_safe_float(r.get('avg_gct')),
                avg_stride_length=_safe_float(r.get('avg_stride_length')),
                avg_temp=_safe_float(r.get('avg_temp')),
                altitude_acclimation_m=_safe_float(r.get('altitude_acclimation_m')),
                heat_acclimation_pct=_safe_float(r.get('heat_acclimation_pct')),
                sleep_hours=_safe_float(r.get('sleep_hours')),
                sleep_score=_safe_float(r.get('sleep_score')),
                awake_hours=_safe_float(r.get('awake_hours')),
                avg_perf=_safe_float(r.get('avg_perf')),
                avg_balance=_safe_float(r.get('avg_balance')),
            )
            for r in rows
        ]
        leaderboard = Leaderboard(
            segment_id=_safe_int_default(first.get('segment_id'), segment_id),
            segment_name=str(first.get('segment_name') or ''),
            is_course=bool(first.get('is_course')),
            efforts=efforts,
        )
        return leaderboard.model_dump(mode="json")

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch segment leaderboard: {str(e)}",
        )


@router.get("/leaderboard/{segment_id}/report")
async def get_segment_report(segment_id: int):
    """
    Build an ActivityReport-compatible payload for a segment or course's latest effort.

    Reuses the report assembly helper from `/report` and attaches the replay window
    metadata (activity_id, activity_start_point, activity_end_point) for the latest
    effort and each available baseline so the client can launch the race view directly.
    """
    try:
        rows = get_segment_leaderboard(segment_id)
        if not rows:
            raise HTTPException(
                status_code=404,
                detail=f"No leaderboard data found for segment_id={segment_id}",
            )

        sorted_by_recent = sorted(
            rows,
            key=lambda r: (
                str(r.get('start_time_utc') or ''),
                _safe_int_default(r.get('activity_id'), 0),
            ),
            reverse=True,
        )
        latest_row = sorted_by_recent[0]
        latest_activity_id = _safe_int_default(latest_row.get('activity_id'), 0)
        segment_name = str(latest_row.get('segment_name') or '')
        is_course = bool(latest_row.get('is_course'))

        target = get_activity_report_target(latest_activity_id)
        if target is None:
            raise HTTPException(
                status_code=404,
                detail=f"No qualifying activity for latest effort activity_id={latest_activity_id}",
            )

        segment_slice = None
        if not is_course:
            start_pt = _safe_float_default(latest_row.get('activity_start_point'), 0.0)
            end_pt = _safe_float_default(latest_row.get('activity_end_point'), 0.0)
            segment_slice = get_segment_effort_slice(latest_activity_id, start_pt, end_pt)

        report = _assemble_activity_report(
            latest_activity_id,
            target,
            override_course_segment_id=segment_id,
            override_course_name=segment_name,
            override_is_course=is_course,
            segment_slice=segment_slice,
            segment_row=latest_row if segment_slice is not None else None,
        )

        replay_by_activity: dict[int, dict[str, int]] = {}
        for r in rows:
            aid = _safe_int(r.get('activity_id'))
            if aid is None:
                continue
            replay_by_activity[aid] = {
                'activity_id': aid,
                'activity_start_point': _safe_int_default(r.get('activity_start_point'), 0),
                'activity_end_point': _safe_int_default(r.get('activity_end_point'), 0),
            }

        latest_replay = replay_by_activity.get(latest_activity_id)
        baseline_efforts: dict[str, dict[str, int]] = {}
        for key, baseline in (report.baselines or {}).items():
            if baseline is None or baseline.activity_id is None:
                continue
            window = replay_by_activity.get(baseline.activity_id)
            if window is not None:
                baseline_efforts[key] = window

        payload = report.model_dump(mode="json")
        payload['segment_id'] = segment_id
        payload['segment_name'] = segment_name
        payload['is_course'] = is_course
        payload['latest_effort'] = latest_replay
        payload['baseline_efforts'] = baseline_efforts
        return payload

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch segment report: {str(e)}",
        )


def _map_visual_row(row: dict) -> SegmentVisualEffort:
    """
    Map one aggregated view row to the SegmentVisualEffort contract.

    The telemetry helper returns parallel array columns (one sample per
    canonical elapsed second). Zip them into the series point list — pure Python,
    no pandas. psycopg2 returns PG arrays as Python lists and the json path_coords column as a native list,
    so no per-element coercion is required beyond None-safety.
    """
    x_time = row.get("x_time") or []
    x_distance = row.get("x_distance") or []
    n = len(x_time)

    y_elevation = row.get("y_elevation") or []
    y_hr = row.get("y_hr") or []
    y_cadence = row.get("y_cadence") or []
    y_speed = row.get("y_speed") or []
    y_vert_ratio = row.get("y_vert_ratio") or []
    y_osc = row.get("y_osc") or []
    y_temp = row.get("y_temp") or []
    y_stride = row.get("y_stride") or []
    y_gct = row.get("y_gct") or []

    series = [
        SegmentVisualSeriesPoint(
            elapsed_s=_safe_float_default(x_time[i], 0.0) if i < n else 0.0,
            distance_m=_safe_float_default(x_distance[i], 0.0)
            if i < len(x_distance)
            else 0.0,
            elevation_m=_safe_float(y_elevation[i]) if i < len(y_elevation) else None,
            heartrate_bpm=_safe_float(y_hr[i]) if i < len(y_hr) else None,
            cadence_spm=_safe_float(y_cadence[i]) if i < len(y_cadence) else None,
            speed_mmps=_safe_float(y_speed[i]) if i < len(y_speed) else None,
            vert_ratio=_safe_float(y_vert_ratio[i])
            if i < len(y_vert_ratio)
            else None,
            vert_oscillation_cm=_safe_float(y_osc[i]) if i < len(y_osc) else None,
            air_temp_c=_safe_float(y_temp[i]) if i < len(y_temp) else None,
            stride_length_cm=_safe_float(y_stride[i]) if i < len(y_stride) else None,
            ground_contact_time_ms=_safe_float(y_gct[i]) if i < len(y_gct) else None,
        )
        for i in range(n)
    ]

    path_coords = row.get("path_coords") or []

    return SegmentVisualEffort(
        id_val=str(row.get("id_val") or ""),
        meta_rank=_safe_int_default(row.get("meta_rank"), 0),
        path_coords=path_coords,
        series=series,
    )


@router.post("/leaderboard/visuals")
async def post_leaderboard_visuals(request: LeaderboardVisualsRequest):
    """
    Stage selected efforts and return generated replay + telemetry visuals.

    Transactionally TRUNCATEs + bulk-inserts the selected (activity_id, start/end
    point) rows into activities.temp_activity_segment_metas, then reads the
    aggregated telemetry via helper and returns the SegmentVisuals
    contract (per-effort path_coords + zipped telemetry series). No pandas, no
    per-row loop inserts; range/type switching stays client-side so no re-fetch.
    """
    try:
        stage_leaderboard_visuals(
            request.segment_id,
            [e.model_dump() for e in request.efforts],
        )

        raw_rows = get_segment_visuals_telemetry()
        if not raw_rows:
            raise HTTPException(
                status_code=404,
                detail="No visual data found for the staged efforts",
            )

        segment_name = get_segment_name(request.segment_id)

        visuals = SegmentVisuals(
            segment_id=request.segment_id,
            segment_name=segment_name,
            efforts=[_map_visual_row(r) for r in raw_rows],
        )
        return visuals.model_dump(mode="json")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to generate leaderboard visuals: {str(e)}",
        )


# ---------------------------------------------------------------------------
# Existing endpoints
# ---------------------------------------------------------------------------


@router.get("")
async def list_activities(
    limit: Optional[int] = 50,
    offset: Optional[int] = 0,
    activity_type: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
):
    """
    List activities with optional filtering.

    Args:
        limit: Maximum number of activities to return
        offset: Pagination offset
        activity_type: Filter by activity type (e.g., 'run', 'ride')
        start_date: Filter by start date (inclusive)
        end_date: Filter by end date (inclusive)

    Returns:
        List of activity summaries
    """
    try:
        activities = get_activities_list(
            limit=limit or 50,
            offset=offset or 0,
            activity_type=activity_type,
            start_date=start_date,
            end_date=end_date,
        )
        return {"data": activities, "count": len(activities)}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch activities: {str(e)}",
        )


@router.get("/{activity_id}")
async def get_activity(activity_id: int):
    """
    Get a single activity by ID with full details.

    Args:
        activity_id: The activity ID

    Returns:
        Activity record with metadata
    """
    try:
        activity = get_activity_by_id(activity_id)
        if not activity:
            raise HTTPException(status_code=404, detail="Activity not found")
        return {"data": activity}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch activity: {str(e)}",
        )


@router.get("/{activity_id}/telemetry")
async def get_activity_telemetry_data(activity_id: int):
    """
    Get telemetry data (GPS, heart rate, cadence) for an activity.

    Args:
        activity_id: The activity ID

    Returns:
        Telemetry data points
    """
    try:
        activity = get_activity_by_id(activity_id)
        if not activity:
            raise HTTPException(status_code=404, detail="Activity not found")
        telemetry = get_activity_telemetry(activity_id)
        return {"data": telemetry if telemetry else []}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch telemetry: {str(e)}",
        )


@router.get("/{activity_id}/segments")
async def get_activity_segment_matches(activity_id: int):
    """
    Get segment matches for an activity.

    Args:
        activity_id: The activity ID

    Returns:
        List of segment match records
    """
    try:
        activity = get_activity_by_id(activity_id)
        if not activity:
            raise HTTPException(status_code=404, detail="Activity not found")
        segments = get_segment_matches(activity_id)
        return {"data": segments if segments else [], "count": len(segments if segments else [])}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch segment matches: {str(e)}",
        )


def _run_postprocess_task(activity_id: int):
    act = get_activity_by_id(activity_id)
    if act and not act.get("is_downloaded"):
        try:
            ultimate_task_executioner(force_task_id=19, aid=activity_id)
        except Exception as e:
            print(f"Detail sync for activity {activity_id} encountered: {e}")
    activity_post_processing(manual_list=[activity_id])


@router.post("/{activity_id}/postprocess", status_code=202)
async def postprocess_activity_endpoint(
    activity_id: int,
    background_tasks: BackgroundTasks,
):
    """
    Queue background post-processing (smoothing, path generation, segment matching)
    for a specific activity.
    """
    activity = get_activity_by_id(activity_id)
    if not activity:
        raise HTTPException(status_code=404, detail="Activity not found")
    background_tasks.add_task(_run_postprocess_task, activity_id)
    return {"status": "queued", "activity_id": activity_id}


class CourseMatchRespondRequest(BaseModel):
    segment_id: int
    approved: bool


@router.get("/{activity_id}/course-match/candidate")
async def get_course_match_candidate_endpoint(activity_id: int):
    """Find the closest unmatched, unrejected course for an activity."""
    activity = get_activity_by_id(activity_id)
    if not activity:
        raise HTTPException(status_code=404, detail="Activity not found")
    candidate = get_closest_course_candidate(activity_id)
    return {"found": candidate is not None, "candidate": candidate}


@router.post("/{activity_id}/course-match/respond")
async def respond_course_match_endpoint(
    activity_id: int,
    payload: CourseMatchRespondRequest,
):
    """Confirm or reject the closest course match candidate for an activity."""
    activity = get_activity_by_id(activity_id)
    if not activity:
        raise HTTPException(status_code=404, detail="Activity not found")
    try:
        return respond_course_match_candidate(
            activity_id,
            payload.segment_id,
            payload.approved,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
