"""
Activities Query Functions
===========================

Database query functions for activity data (GPS tracks, segments, metrics).
These functions return plain Python data structures with no Streamlit dependencies.
"""

import json
from typing import List, Dict, Any, Optional, Union, Sequence
from datetime import date
from psycopg2.extras import execute_values
from pifitness.core.db import qec, sql_to_dict, get_conn, one_sql_result
from pifitness.core.db_schema import get_columns


def get_activities_list(
    limit: int = 50,
    offset: int = 0,
    activity_type: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
) -> Sequence[Dict[str, Any]]:
    """
    Retrieve a list of activities with optional filtering.

    Args:
        limit: Maximum number of activities to return
        offset: Pagination offset
        activity_type: Filter by activity type (e.g., 'run', 'ride')
        start_date: Filter by start date (inclusive)
        end_date: Filter by end date (inclusive)

    Returns:
        Sequence[Dict[str, Any]]: List of activity records
    """
    # Get available columns to ensure query works across environments
    available_cols = get_columns('activities', 'activities')
    safe_cols = []
    for col in ['activity_id', 'activity_name', 'start_timestamp_utc',
                'duration_moving_s', 'distance_m', 'elevation_gain_m',
                'avg_heart_rate_bpm', 'max_heart_rate_bpm']:
        if col in available_cols:
            safe_cols.append(col)

    sql = f"""
        SELECT {', '.join(safe_cols)}
        FROM activities.activities
    """
    params = []
    conditions = []

    if activity_type:
        conditions.append("activity_type = %s")
        params.append(activity_type)

    if start_date:
        conditions.append("start_timestamp_utc >= %s")
        params.append(start_date)

    if end_date:
        conditions.append("start_timestamp_utc <= %s")
        params.append(end_date)

    if conditions:
        sql += " WHERE " + " AND ".join(conditions)

    sql += " ORDER BY start_timestamp_utc DESC LIMIT %s OFFSET %s"
    params.extend([limit, offset])

    result = sql_to_dict(sql, params)
    return result if result else []


def get_activity_by_id(activity_id: int) -> Optional[Dict[str, Any]]:
    """
    Retrieve a single activity by ID.

    Args:
        activity_id: The activity ID

    Returns:
        Optional[Dict[str, Any]]: Activity record or None if not found
    """
    sql = """
        SELECT * FROM activities.activities
        WHERE activity_id = %s
    """
    result = sql_to_dict(sql, (activity_id,))
    return result[0] if result else None


def get_activity_telemetry(activity_id: int) -> Sequence[Dict[str, Any]]:
    """
    Retrieve telemetry data (GPS, heart rate, cadence) for an activity.

    Args:
        activity_id: The activity ID

    Returns:
        Sequence[Dict[str, Any]]: List of telemetry data points
    """
    sql = """
        SELECT
            ts_utc AS timestamp_utc,
            latitude,
            longitude,
            elevation_m,
            heartrate_bpm,
            cadence_spm,
            speed_mmps / 1000.0 AS speed_mps,
            distance_mm / 1000.0 AS distance_m
        FROM activities.activity_details
        WHERE activity_id = %s
        ORDER BY ts_utc
    """
    result = sql_to_dict(sql, (activity_id,))
    return result if result else []


def get_segment_matches(activity_id: int) -> Sequence[Dict[str, Any]]:
    """
    Retrieve segment matches for an activity.

    Args:
        activity_id: The activity ID

    Returns:
        Sequence[Dict[str, Any]]: List of segment match records
    """
    sql = """
        SELECT
            sd.segment_id,
            s.segment_name,
            sd.distance_m,
            sd.elapsed_duration_s AS duration_s,
            sd.max_hr AS max_heart_rate_bpm,
            sd.avg_hr AS avg_heart_rate_bpm,
            sd.start_time_utc,
            sd.avg_cadence,
            sd.avg_temp
        FROM activities.segments_details sd
        JOIN activities.segments s ON sd.segment_id = s.segment_id
        WHERE sd.activity_id = %s
        ORDER BY sd.start_time_utc
    """
    result = sql_to_dict(sql, (activity_id,))
    return result if result else []


def get_recent_activities(limit: int = 10) -> Sequence[Dict[str, Any]]:
    """
    Retrieve the most recent activities.

    Args:
        limit: Maximum number of activities to return

    Returns:
        Sequence[Dict[str, Any]]: List of recent activity records
    """
    sql = """
        SELECT
            activity_id,
            activity_name,
            activity_type,
            start_timestamp_utc,
            duration_moving_s,
            distance_m,
            elevation_gain_m
        FROM activities.activities
        ORDER BY start_timestamp_utc DESC
        LIMIT %s
    """
    result = sql_to_dict(sql, (limit,))
    return result if result else []


def get_activity_stats(activity_id: int) -> Optional[Dict[str, Any]]:
    """
    Retrieve aggregated statistics for an activity.

    Args:
        activity_id: The activity ID

    Returns:
        Optional[Dict[str, Any]]: Activity statistics or None if not found
    """
    sql = """
        SELECT
            activity_id,
            COUNT(*) AS telemetry_points,
            MIN(elevation_m) AS min_elevation_m,
            MAX(elevation_m) AS max_elevation_m,
            AVG(heartrate_bpm) AS avg_heart_rate_bpm,
            MAX(heartrate_bpm) AS max_heart_rate_bpm,
            AVG(speed_mmps / 1000.0) * 3.6 AS avg_speed_kph,
            MAX(speed_mmps / 1000.0) * 3.6 AS max_speed_kph
        FROM activities.activity_details
        WHERE activity_id = %s
        GROUP BY activity_id
    """
    result = sql_to_dict(sql, (activity_id,))
    return result[0] if result else None


def get_activity_report_target(activity_id: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """
    Resolve the report target + header + prev/next nav in ONE call.

    Calls activities.f_report_header(p_activity_id): NULL resolves the newest
    qualifying activity (run/walk/hike/trail, >1000 m, non-null path — OQ-1 B);
    an explicit id resolves that activity (None when it does not qualify).
    Returns the full function row: header displays/numerics, HR median/max,
    and prev/next_activity_id over the qualifying set.

    Args:
        activity_id: Optional target activity; None = newest qualifying.

    Returns:
        Optional[Dict[str, Any]]: Function row or None when unresolvable.
    """
    sql = "SELECT * FROM activities.f_report_header(%s)"
    result = sql_to_dict(sql, (activity_id,))
    return result[0] if result else None


def get_activity_report_charts(activity_id: int) -> List[Dict[str, Any]]:
    """
    Per-minute elevation + heartrate series for an activity (009-006),
    extended 004-006 with the bucket's cumulative `distance_m`
    (max(distance_mm)/1000) so charts share a distance x-axis. narrowed
    the select: pace/speed columns and the minute key were dropped with the
    removed pace chart (final contract: distance_m/elevation_m/heartrate_bpm).
    The aggregate filters on the (activity_id, ts_utc) PK prefix (EXPLAIN:
    ~7 ms; no seq scans, no spills).

    Args:
        activity_id: The activity ID

    Returns:
        List[Dict[str, Any]]: One row per elapsed minute with keys
        distance_m, elevation_m, heartrate_bpm.
    """
    sql = """
        WITH pre_aggs AS (
            SELECT activity_id,
                   floor(elapsed_duration_s / 60) AS minute_of_activity,
                   round(avg(heartrate_bpm), 1)   AS heartrate_bpm,
                   round(avg(elevation_m), 0)     AS elevation_m,
                   max(distance_mm)               AS distance_mm
            FROM activities.activity_details
            WHERE activity_id = %s AND elapsed_duration_s IS NOT NULL
            GROUP BY activity_id, minute_of_activity
        )
        SELECT
            heartrate_bpm,
            elevation_m,
            round(distance_mm / 1000.0, 1) AS distance_m
        FROM pre_aggs
        ORDER BY minute_of_activity ASC
    """
    rows = sql_to_dict(sql, (activity_id,))
    return [
        {
            "distance_m": r["distance_m"],
            "elevation_m": r["elevation_m"],
            "heartrate_bpm": r["heartrate_bpm"],
        }
        for r in rows
    ]


def get_segment_effort_slice(
    activity_id: int,
    start_m: float,
    end_m: float,
) -> Dict[str, Any]:
    """
    Slice route coordinates, elevation, and heart rate for one segment effort.

    Reads activities.activity_details restricted to [start_m, end_m] (distance_mm
    in meters) ordered by ts_utc so non-course segment reports render only the
    segment slice rather than the full parent activity.
    """
    sql = """
        SELECT
            longitude,
            latitude,
            elevation_m,
            heartrate_bpm,
            distance_mm
        FROM activities.activity_details
        WHERE activity_id = %s
          AND distance_mm IS NOT NULL
          AND distance_mm / 1000.0 >= %s
          AND distance_mm / 1000.0 <= %s
        ORDER BY ts_utc ASC
    """
    rows = sql_to_dict(sql, (activity_id, float(start_m), float(end_m))) or []

    path_coords: List[List[float]] = []
    elevation: List[Dict[str, Any]] = []
    heartrate: List[Dict[str, Any]] = []
    series: List[Dict[str, Any]] = []

    min_dist_m: Optional[float] = None
    max_dist_m: Optional[float] = None
    elev_gain_m = 0.0
    prev_elev: Optional[float] = None
    saw_elev = False

    for r in rows:
        lon = r.get("longitude")
        lat = r.get("latitude")
        if lon is not None and lat is not None:
            path_coords.append([float(lon), float(lat)])

        dist_m = float(r["distance_mm"]) / 1000.0
        if min_dist_m is None or dist_m < min_dist_m:
            min_dist_m = dist_m
        if max_dist_m is None or dist_m > max_dist_m:
            max_dist_m = dist_m

        rel_dist_m = round(max(0.0, dist_m - float(start_m)), 1)
        elev_raw = r.get("elevation_m")
        hr_raw = r.get("heartrate_bpm")
        elev_val = float(elev_raw) if elev_raw is not None else None
        hr_val = float(hr_raw) if hr_raw is not None else None

        if elev_val is not None:
            saw_elev = True
            elevation.append({"distance_m": rel_dist_m, "elevation_m": elev_val})
            if prev_elev is not None and elev_val > prev_elev:
                elev_gain_m += elev_val - prev_elev
            prev_elev = elev_val

        heartrate.append({"distance_m": rel_dist_m, "heartrate_bpm": hr_val})
        series.append({
            "distance_m": rel_dist_m,
            "elevation_m": elev_val,
            "heartrate_bpm": hr_val,
        })

    if min_dist_m is not None and max_dist_m is not None and max_dist_m >= min_dist_m:
        distance_m = round(max_dist_m - min_dist_m, 1)
    else:
        distance_m = round(max(0.0, float(end_m) - float(start_m)), 1)

    return {
        "path_coords": path_coords,
        "elevation": elevation,
        "heartrate": heartrate,
        "series": series,
        "elevation_m_gain": round(elev_gain_m, 1) if saw_elev else None,
        "distance_m": distance_m,
    }


def get_activity_course_path(activity_id: int) -> List[List[float]]:
    """
    Return the activity's course path as a list of [lon, lat] pairs (009-006, OQ-2/A).

    Reads the single activity_path linestring as its own lightweight single-row
    query (per OQ-3, never fanned out with the per-minute aggregate), simplifies
    it for rendering, and returns coordinate pairs. Returns [] when no path exists.

    Args:
        activity_id: The activity ID

    Returns:
        List[List[float]]: [[lon, lat], ...] or [] when no stored path.
    """
    sql = """
        SELECT ST_AsGeoJSON(ST_SimplifyVW(activity_path::geometry, %s)) AS path_geojson
        FROM activities.activities
        WHERE activity_id = %s AND activity_path IS NOT NULL
    """
    row = one_sql_result(sql, (0.00002, activity_id))
    if not row:
        return []
    try:
        geojson = json.loads(row)
    except (TypeError, ValueError):
        return []
    coords = (geojson or {}).get("coordinates") or []
    return [[float(c[0]), float(c[1])] for c in coords]


def get_activity_report_efforts(activity_id: int) -> List[Dict[str, Any]]:
    """
    Retrieve course + crossed-segment comparison rows for the report.

    Reads activities.vw_report_segment_efforts: per-segment efforts for
    this activity with best-excluding-current deltas, prior attempt, RANK-style
    all-time rank, scoped total_attempts, the current attempt's efficiency
    metrics, and prior-10 averages. Replaces the old vw_activity_summary +
    whole-leaderboard count path (10.9 s measured; new path ~1 ms).

    Args:
        activity_id: The activity ID

    Returns:
        List[Dict[str, Any]]: Effort rows ordered courses first, then start time.
    """
    sql = """
        SELECT *
        FROM activities.vw_report_segment_efforts
        WHERE activity_id = %s
        ORDER BY is_course DESC, start_time_utc
    """
    result = sql_to_dict(sql, (activity_id,))
    return result if result else []


# Legacy activity-type filter semantics: Run matches '%run%' but excludes
# trail-run types; every other type matches by its type-name pattern.
_ACTIVITY_TYPE_PATTERNS = {
    'Run': "activity_type_name ILIKE %s AND activity_type_name NOT ILIKE %s",
    'Trail Run': "activity_type_name ILIKE %s",
    'Hike': "activity_type_name ILIKE %s",
    'Walk': "activity_type_name ILIKE %s",
    'Bike': "activity_type_name ILIKE %s",
    'Ski': "activity_type_name ILIKE %s",
}

_ACTIVITY_TYPE_PARAMS = {
    'Run': ('%run%', '%trail%'),
    'Trail Run': ('%trail%run%',),
    'Hike': ('%hik%',),
    'Walk': ('%walk%',),
    'Bike': ('%bik%',),
    'Ski': ('%ski%',),
}


def get_leaderboard_segments(
    name: Optional[str] = None,
    kind: Optional[str] = None,
    min_distance: float = 0.0,
    activity_type: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Retrieve the filterable segment/course list for the Leaderboards page.

    Reads `activities.vw_segments_effort_stats` (per-segment; OQ-1) and applies:
    - name: case-insensitive substring on segment_name
    - kind: 'course' -> is_course, 'segment' -> NOT is_course, None -> both
    - min_distance: distance_mi >= min_distance
    - activity_type: legacy type-name patterns; Run excludes trail types

    All filters are server-side (AC-1); SQL is parameterized (no string interpolation).

    Args:
        name: Substring filter; None/empty = any.
        kind: 'course' | 'segment' | None.
        min_distance: Minimum distance in miles; 0 = any.
        activity_type: One of _ACTIVITY_TYPE_PATTERNS keys; None = any.

    Returns:
        List[Dict[str, Any]]: Segment rows ordered courses first, then last effort.
    """
    sql = """
        SELECT
            segment_id,
            segment_name,
            is_course,
            activity_type_name,
            distance_mi,
            elevation_gain,
            last_effort,
            matched_activity_count
        FROM activities.vw_segments_effort_stats
        WHERE (%s::text IS NULL OR segment_name ILIKE %s)
          AND (%s::text IS NULL OR (
                CASE WHEN %s::text = 'course' THEN is_course
                     WHEN %s::text = 'segment' THEN NOT is_course
                     ELSE TRUE END))
          AND distance_mi >= %s
    """
    params: List[Any] = [name, f"%{name}%" if name else None, kind, kind, kind, min_distance]

    if (activity_type or '') in _ACTIVITY_TYPE_PATTERNS:
        sql += f" AND ({_ACTIVITY_TYPE_PATTERNS[activity_type]})"
        params.extend(_ACTIVITY_TYPE_PARAMS[activity_type])

    sql += " ORDER BY is_course DESC, last_effort DESC NULLS LAST"

    result = sql_to_dict(sql, tuple(params))
    return result if result else []


def get_segment_reference_windows(
    segment_ids: Sequence[int],
) -> Dict[int, Dict[str, Any]]:
    """
    Resolve the reference-geometry pointers for a set of segments (009-003, T02b/OQ-3).

    Match Activities and Course Review render a segment's own GPS path from its
    reference activity plus reference window — the legacy Streamlit source
    (`get_activity_df(activity_reference_id, reference_start_point,
    reference_end_point)`) — because `GET /api/segments/{id}/route` is keyed by
    activity_id and cannot serve a segment_id.

    ONE parameterized read over the `activities.segments` primary key for the
    ids the caller just returned, projecting three scalars only (never the
    geometry columns), so the picker list gains them without pushing
    `segment_path` blobs to the client or re-running the filtered list query.

    Args:
        segment_ids: Segment ids to resolve.

    Returns:
        Dict[int, Dict[str, Any]]: segment_id -> {
            activity_reference_id, reference_start_point, reference_end_point }.
        Unknown ids are simply absent (caller emits nulls).
    """
    ids = [int(s) for s in segment_ids]
    if not ids:
        return {}
    rows = sql_to_dict(
        """
        SELECT segment_id,
               activity_reference_id,
               reference_start_point,
               reference_end_point
        FROM activities.segments
        WHERE segment_id = ANY(%s)
        """,
        (ids,),
    ) or []
    return {int(r["segment_id"]): r for r in rows}


def get_segment_leaderboard(segment_id: int) -> List[Dict[str, Any]]:
    """
    Get the ranked effort leaderboard for one segment/course.

    Serves the live `activities.vw_segment_leaderboard` view directly (OQ-2: the legacy
    leaderboard_update is a no-write on-demand SELECT, so no refresh call is made).
    Computes server-side:
    - gap_s: seconds behind the segment's fastest effort
    - rank: row_number by all_time_rank (client re-filters by range via the four rank columns)

    Also projects `cycle_name` — the view's pre-computed recency bucket
    ('Current Cycle' | 'Last 365' | 'All Time'). It is the ONLY
    membership signal for the lollipop buckets and the Range window: the rank
    columns stay window-scoped ORDERING values (live check: both
    remaining rank columns are non-NULL for every row, so null-checks cannot
    express membership).

    One query, projected columns only (no SELECT *), parameterized.

    Args:
        segment_id: The target segment/course id.

    Returns:
        List[Dict[str, Any]]: Effort rows ordered by all-time rank (NULLs last).
    """
    sql = """
        WITH lb AS (
            SELECT
                segment_id,
                is_course,
                segment_name,
                cycle_name,
                activity_id,
                activity_start_point,
                activity_end_point,
                distance_mi,
                start_time_utc,
                all_time_rank,
                last_365_rank,
                current_cycle_rank,
                recency_rank,
                elapsed_duration_s,
                pace_str,
                weight_lb,
                muscle_pct,
                fat_pct,
                vo2_max_value,
                altitude_acclimation_m,
                heat_acclimation_pct,
                training_load_acute,
                training_load_pct,
                resting_hr_asleep,
                resting_hr_awake,
                sleep_hours,
                sleep_score,
                awake_hours,
                max_hr,
                avg_hr,
                avg_cadence,
                avg_temp,
                avg_vert_osc,
                avg_vert_ratio,
                avg_gct,
                avg_perf,
                avg_balance,
                avg_stride_length
            FROM activities.vw_segment_leaderboard
            WHERE segment_id = %s
        ), fastest AS (
            SELECT min(elapsed_duration_s) AS best_s
            FROM lb
        )
        SELECT
            lb.*,
            round((lb.elapsed_duration_s - f.best_s), 1) AS gap_s,
            row_number() OVER (ORDER BY lb.all_time_rank NULLS LAST) AS rank
        FROM lb
        CROSS JOIN fastest f
        ORDER BY lb.all_time_rank NULLS LAST
    """
    result = sql_to_dict(sql, (segment_id,))
    return result if result else []


def get_segment_visuals_telemetry() -> List[Dict[str, Any]]:
    """
    Retrieve the generated comparison telemetry for the staged efforts.

    Reads `activities.vw_activity_segments_aggregated`, built off `vw_segment_comps`
    joining the `temp_activity_segment_metas` staging table (staged by the visuals
    endpoint before this helper runs). Projects only the columns the SegmentVisuals
    contract consumes; the view downsamples to one sample per canonical elapsed second.

    Returns:
        List[Dict[str, Any]]: One row per compared effort (meta_rank, id_val,
        path_coords, and per-series arrays ordered by elapsed time).
    """
    sql = """
        SELECT
            id_val,
            meta_rank,
            path_coords,
            x_time,
            x_distance,
            y_time,
            y_hr,
            y_elevation,
            y_cadence,
            y_speed,
            y_vert_ratio,
            y_osc,
            y_temp,
            y_stride,
            y_gct
        FROM activities.vw_activity_segments_aggregated
        ORDER BY meta_rank, id_val
    """
    result = sql_to_dict(sql)
    return result if result else []


def stage_leaderboard_visuals(segment_id: int, efforts: List[Dict[str, Any]]) -> None:
    """
    Transactionally TRUNCATE + set-based multi-row INSERT of the selected efforts
    into activities.temp_activity_segment_metas.

    A single parameterized execute_values statement replaces the legacy per-row
    f-string loop, so the
    staging table always contains exactly the N selected efforts and repeated calls
    replace (never append). Wrapped in one transaction so a failure mid-insert
    rolls back both the TRUNCATE and the INSERT.

    Args:
        segment_id: The segment the compared efforts belong to (passed through for
            contract symmetry; the staging table is keyed by activity_id + points).
        efforts: Selected efforts, each {activity_id, start_point, end_point}.
    """
    rows = [
        (int(e["activity_id"]), int(e["start_point"]), int(e["end_point"]))
        for e in efforts
    ]

    conn = get_conn()
    conn.autocommit = False
    try:
        cur = conn.cursor()
        cur.execute("TRUNCATE TABLE activities.temp_activity_segment_metas;")
        execute_values(
            cur,
            "INSERT INTO activities.temp_activity_segment_metas "
            "(activity_id, start_point, end_point) VALUES %s",
            rows,
            template="(%s, %s, %s)",
        )
        conn.commit()
        cur.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def get_activity_route(
    activity_id: int,
    start_m: Optional[float] = None,
    end_m: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """
    Retrieve route geometry + elevation for Segment Management.

    Single activity-meta lookup plus ONE ordered GPS scan of
    activities.activity_details (lat/lon non-null, ordered by ts_utc):
    path_coords as [lon, lat] pairs, elevations aligned 1:1 with path points,
    and elapsed_s (per-point elapsed seconds from elapsed_duration_s, 1:1
    aligned — elapsed seconds only, never a timestamp).
    Optional start_m/end_m trims by distance_mm (trim-gate support);
    None = full range. Parameterized, no pandas, no in-memory rollups.

    Args:
        activity_id: The source activity.
        start_m: Trim start in meters; None = 0.
        end_m: Trim end in meters; None = full distance.

    Returns:
        Dict {path_coords, elevations, elapsed_s, distance_m} or None when no
        activity row.
    """
    meta = sql_to_dict(
        "SELECT activity_id, distance_m FROM activities.activities WHERE activity_id = %s",
        (activity_id,),
    )
    if not meta:
        return None
    sql = """
        SELECT longitude, latitude, elevation_m, elapsed_duration_s
        FROM activities.activity_details
        WHERE activity_id = %s
          AND latitude IS NOT NULL AND longitude IS NOT NULL
          AND (%s::numeric IS NULL OR distance_mm / 1000.0 >= %s)
          AND (%s::numeric IS NULL OR distance_mm / 1000.0 <= %s)
        ORDER BY ts_utc
    """
    rows = sql_to_dict(sql, (activity_id, start_m, start_m, end_m, end_m)) or []
    path_coords = [[float(r["longitude"]), float(r["latitude"])] for r in rows]
    elevations = [float(r["elevation_m"]) if r["elevation_m"] is not None else 0.0 for r in rows]
    elapsed_s = [int(r["elapsed_duration_s"]) if r["elapsed_duration_s"] is not None else 0 for r in rows]
    dist = meta[0].get("distance_m")
    return {
        "path_coords": path_coords,
        "elevations": elevations,
        "elapsed_s": elapsed_s,
        "distance_m": float(dist) if dist is not None else 0.0,
    }


def get_match_candidates(segment_id: int) -> Dict[str, Any]:
    """
    Retrieve candidate efforts + existing match count for Match Activities mode.

    Reads the live activities.vw_temp_segment_matches_downselect rows for the
    segment and joins per-activity distance/elevation. ONE query for
    candidates + ONE COUNT for confirmed existing matches (excluding the
    reference activity — mirroring the legacy existing-matches count).
    Scaled *_scaled fields use legacy safe_minmax semantics (value / col max).
    """
    cand_sql = """
        SELECT
            v.activity_id,
            v.confidence,
            v.best_start_dist,
            v.best_end_dist,
            v.dist_deviation,
            v.polygon_deviation_m,
            v.hausdorff_deviation_m,
            v.freschet_deviation_m,
            a.start_time_utc,
            a.distance_m,
            a.elevation_m_gain
        FROM activities.vw_temp_segment_matches_downselect v
        JOIN activities.activities a ON a.activity_id = v.activity_id
        WHERE v.segment_id = %s
        ORDER BY v.confidence ASC
    """
    rows = sql_to_dict(cand_sql, (segment_id,)) or []
    exist_sql = """
        SELECT COUNT(DISTINCT sm.activity_id) AS cnt
        FROM activities.segment_matches sm
        JOIN activities.segments s ON s.segment_id = sm.segment_id
        WHERE sm.segment_id = %s
          AND sm.match_confirmed
          AND sm.activity_id != s.activity_reference_id
    """
    exist = sql_to_dict(exist_sql, (segment_id,))
    existing_match_count = int(exist[0]["cnt"]) if exist else 0

    def _col_max(key: str) -> float:
        vals = [float(r[key]) for r in rows if r.get(key) is not None]
        return max(vals) if vals else 0.0

    max_conf = _col_max("confidence")
    max_dist = _col_max("dist_deviation")
    max_poly = _col_max("polygon_deviation_m")
    max_haus = _col_max("hausdorff_deviation_m")
    max_fresh = _col_max("freschet_deviation_m")

    def _scale(val, mx):
        if val is None or not mx:
            return None if val is None else 0.0
        return float(val) / float(mx)

    data = []
    for r in rows:
        start = r.get("start_time_utc")
        data.append({
            "activity_id": int(r["activity_id"]),
            # Matched effort window inside the candidate activity.
            # The columns are already fetched above; the UI needs them to draw
            # the candidate's own route instead of the whole activity.
            "best_start_dist": int(r["best_start_dist"]) if r["best_start_dist"] is not None else 0,
            "best_end_dist": int(r["best_end_dist"]) if r["best_end_dist"] is not None else 0,
            "confidence": float(r["confidence"]) if r["confidence"] is not None else 0.0,
            "deviation": {
                "distance_deviation_m": float(r["dist_deviation"]) if r["dist_deviation"] is not None else 0.0,
                "polygon_deviation": float(r["polygon_deviation_m"]) if r["polygon_deviation_m"] is not None else 0.0,
                "hausdorff_deviation": float(r["hausdorff_deviation_m"]) if r["hausdorff_deviation_m"] is not None else None,
                "frechet_deviation": float(r["freschet_deviation_m"]) if r["freschet_deviation_m"] is not None else None,
            },
            "start_time_utc": start.isoformat() if hasattr(start, "isoformat") else str(start or ""),
            "distance_m": float(r["distance_m"]) if r["distance_m"] is not None else 0.0,
            "elevation_gain": float(r["elevation_m_gain"]) if r["elevation_m_gain"] is not None else None,
            "confidence_scaled": _scale(r.get("confidence"), max_conf) or 0.0,
            "distance_deviation_scaled": _scale(r.get("dist_deviation"), max_dist) or 0.0,
            "polygon_deviation_scaled": _scale(r.get("polygon_deviation_m"), max_poly) or 0.0,
            "hausdorff_deviation_scaled": _scale(r.get("hausdorff_deviation_m"), max_haus),
            "frechet_deviation_scaled": _scale(r.get("freschet_deviation_m"), max_fresh),
        })
    return {"data": data, "count": len(data), "existing_match_count": existing_match_count}


# The four legacy find-matches pipeline steps, in order.
# `uses_segment_id` marks the SPs that take the segment id parameter; the split
# (run_find_step) and all-in-one (run_find_matches) flows share this table so
# they cannot drift.
_FIND_STEPS: Dict[int, tuple] = {
    1: ("CALL activities.segment_matching_match_activities(%s)", True),
    2: ("CALL activities.segment_matching_pair_generation(%s)", True),
    3: ("CALL activities.segment_matches_all_polygon()", False),
    4: ("CALL activities.segment_matching_mass_confirmation(1)", False),
}


def run_find_matches(segment_id: int) -> Dict[str, Any]:
    """
    Run the legacy find-matches pipeline for a segment.

    Exact legacy sequence from segment_creation.py::render_segment_matches:
    match_activities -> pair_generation -> matches_all_polygon ->
    mass_confirmation(1). Synchronous blocking CALLs; frontend shows a spinner
    per OQ-1. Parameterized; no pandas; shares the step table with
    run_find_step so the split and all-in-one flows cannot drift.
    """
    seg = sql_to_dict(
        "SELECT segment_id FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    for step, (proc, uses_segment_id) in _FIND_STEPS.items():
        err = qec(proc, [int(segment_id)] if uses_segment_id else None)
        if err:
            raise ValueError(f"find-matches step failed [{step}] [{proc}]: {err}")
    result = get_match_candidates(int(segment_id))
    return {"message": f"Find matches complete for segment {segment_id}", "candidates": result["data"]}


def run_find_step(segment_id: int, step: int) -> Dict[str, Any]:
    """
    Run ONE step of the find-matches pipeline.

    The match view runs steps 1..4 in sequence (same SPs, same order as
    run_find_matches — no algorithm change) so the UI can show a per-step
    progress checklist with real step boundaries. One existence check + one SP
    CALL per request; parameterized; no pandas. Step map: 1 =
    segment_matching_match_activities, 2 = segment_matching_pair_generation,
    3 = segment_matches_all_polygon, 4 = segment_matching_mass_confirmation(1).

    Args:
        segment_id: The segment being matched.
        step: 1..4, the pipeline step to run.

    Returns:
        Dict {message} per the step endpoint contract.

    Raises:
        ValueError: Unknown segment (404), step out of range (422), or SP
            failure (500).
    """
    seg = sql_to_dict(
        "SELECT segment_id FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    entry = _FIND_STEPS.get(int(step))
    if entry is None:
        raise ValueError(f"step must be 1..4 (got {step})")
    proc, uses_segment_id = entry
    err = qec(proc, [int(segment_id)] if uses_segment_id else None)
    if err:
        raise ValueError(f"find-matches step failed [{step}] [{proc}]: {err}")
    return {"message": f"Find-matches step {step} complete for segment {segment_id}"}


def finalize_candidate_match(
    segment_id: int, activity_id: int, approved: bool
) -> Dict[str, Any]:
    """
    Confirm or reject one candidate effort.

    Looks up best_start/end_dist + confidence from
    vw_temp_segment_matches_downselect, CALLs
    segment_matching_finalize_match(approved, ...), then CALLs
    staging.update_segment_details(NULL) on approval (legacy confirm flow).
    Returns the MatchOperationResponse shape.
    """
    seg = sql_to_dict(
        "SELECT segment_id, segment_name FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    cand = sql_to_dict(
        """SELECT best_start_dist, best_end_dist, confidence
           FROM activities.vw_temp_segment_matches_downselect
           WHERE segment_id = %s AND activity_id = %s""",
        (segment_id, activity_id),
    )
    if not cand:
        raise ValueError(
            f"activity_id={activity_id} is not a pending candidate for segment_id={segment_id}"
        )
    start = int(cand[0]["best_start_dist"])
    end = int(cand[0]["best_end_dist"])
    conf = float(cand[0]["confidence"]) if cand[0]["confidence"] is not None else 0.0
    flag = "TRUE" if approved else "FALSE"
    err = qec(
        f"CALL activities.segment_matching_finalize_match({flag}, %s, %s, %s, %s, %s::NUMERIC)",
        [int(activity_id), int(segment_id), start, end, conf],
    )
    if err:
        raise ValueError(f"finalize match failed: {err}")
    if approved:
        # Scoped to the confirmed activity: the unscoped NULL variant scans
        # the full segment_matches join and hit a corrupt heap page
        # (live probe: invalid page in block 173078). Same procedure,
        # bounded work, Pi-5 friendly.
        err = qec("CALL staging.update_segment_details(%s);", [int(activity_id)])
        if err:
            raise ValueError(f"update_segment_details failed: {err}")
    matched = sql_to_dict(
        "SELECT COUNT(*) AS cnt FROM activities.segment_matches WHERE segment_id = %s AND match_confirmed",
        (segment_id,),
    )
    verb = "confirmed" if approved else "rejected"
    return {
        "message": f"Match {verb} for activity {activity_id}",
        "segment": {
            "segment_id": int(segment_id),
            "segment_name": str(seg[0].get("segment_name") or ""),
            "matched_count": int(matched[0]["cnt"]) if matched else 0,
        },
    }


def bulk_confirm_matches(segment_id: int, confirm_all: bool) -> Dict[str, Any]:
    """
    Mass-approve remaining candidates.

    Legacy flow: segment_matching_mass_confirmation(4) +
    staging.update_segment_details(NULL). Requires confirm_all=True.
    """
    if not confirm_all:
        raise ValueError("confirm_all must be true to run bulk confirm")
    seg = sql_to_dict(
        "SELECT segment_id, segment_name FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    err = qec("CALL activities.segment_matching_mass_confirmation(4)")
    if err:
        raise ValueError(f"mass confirmation failed: {err}")
    err = qec("CALL staging.update_segment_details(NULL);")
    if err:
        raise ValueError(f"update_segment_details failed: {err}")
    matched = sql_to_dict(
        "SELECT COUNT(*) AS cnt FROM activities.segment_matches WHERE segment_id = %s AND match_confirmed",
        (segment_id,),
    )
    return {
        "message": f"Bulk confirm complete for segment {segment_id}",
        "segment": {
            "segment_id": int(segment_id),
            "segment_name": str(seg[0].get("segment_name") or ""),
            "matched_count": int(matched[0]["cnt"]) if matched else 0,
        },
    }


def bulk_reject_matches(
    segment_id: int, confidence_over: Optional[float] = None
) -> Dict[str, Any]:
    """
    Reject every current candidate of a segment (009-003, AC-20, AC-22;
    atomic single-connection mass write).

    Reads the pending rows from activities.vw_temp_segment_matches_downselect
    for the segment (optionally only rows with confidence > confidence_over —
    strict, so a row at exactly the threshold survives), then CALLs
    segment_matching_finalize_match(FALSE, ...) once per row on ONE
    non-autocommit connection with a single commit() — the delete_segment /
    reset_match_tables transaction pattern in this module — so a mid-loop
    failure rolls the whole reject back instead of leaving rows 1..k-1
    finalized behind (Bug 009-003-36-1). The finalize procedure commits
    nothing internally (verified against its definition: INSERT ... ON
    CONFLICT + downselect DELETE only), so the whole pass is atomic; the
    legacy qec-per-row loop cost N connection setups per request on the Pi.
    No staging.update_segment_details call (approval-only per the legacy
    flow). No DDL, no SP change.

    Args:
        segment_id: The segment whose pending candidates are rejected.
        confidence_over: Optional strict lower bound; only rows with
            confidence strictly greater than this value are rejected.

    Returns:
        Dict {rejected: n} with the number of finalized rejects.

    Raises:
        ValueError: When the segment does not exist, confidence_over is not
            a number, or any finalize CALL fails (all prior rows roll back).
    """
    seg = sql_to_dict(
        "SELECT segment_id FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    if confidence_over is not None:
        try:
            threshold = float(confidence_over)
        except (TypeError, ValueError):
            raise ValueError("confidence_over must be a number")
    else:
        threshold = None
    cand_sql = """
        SELECT activity_id, best_start_dist, best_end_dist, confidence
        FROM activities.vw_temp_segment_matches_downselect
        WHERE segment_id = %s
    """
    params: List[Any] = [int(segment_id)]
    if threshold is not None:
        cand_sql += " AND confidence > %s"
        params.append(threshold)
    cands = sql_to_dict(cand_sql, tuple(params)) or []
    rejected = 0
    if cands:
        # One connection, one transaction, one commit for the whole pass
        # (Bug 009-003-36-1). N cur.execute CALLs on the shared cursor —
        # plain executemany is avoided so each row's failure rolls back
        # everything committed by this pass.
        conn = get_conn()
        conn.autocommit = False
        try:
            cur = conn.cursor()
            for cand in cands:
                activity_id = int(cand["activity_id"])
                start = int(cand["best_start_dist"])
                end = int(cand["best_end_dist"])
                conf = float(cand["confidence"]) if cand["confidence"] is not None else 0.0
                cur.execute(
                    "CALL activities.segment_matching_finalize_match(FALSE, %s, %s, %s, %s, %s::NUMERIC)",
                    [activity_id, int(segment_id), start, end, conf],
                )
                rejected += 1
            conn.commit()
            cur.close()
        except Exception as e:
            conn.rollback()
            # Same surfacing as the legacy qec-per-row loop: any CALL failure
            # becomes a ValueError "bulk reject failed: ..." (endpoint maps
            # it to 422; only the segment lookup produces "not found" / 404).
            raise ValueError(f"bulk reject failed: {e}")
        finally:
            conn.close()
    return {"rejected": rejected}


def run_extra_scoring(segment_id: int, kind: str) -> Dict[str, Any]:
    """
    Run Hausdorff or Freschet scoring over the candidate set.

    Legacy: segment_matches_all_hausdorff() / segment_matches_all_freschet().
    Returns the refreshed candidate set (ScoringResponse shape).
    """
    seg = sql_to_dict(
        "SELECT segment_id FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    proc = {
        "hausdorff": "CALL activities.segment_matches_all_hausdorff()",
        "frechet": "CALL activities.segment_matches_all_freschet()",
    }.get(kind)
    if proc is None:
        raise ValueError(f"unknown scoring kind: {kind}")
    err = qec(proc)
    if err:
        raise ValueError(f"{kind} scoring failed: {err}")
    result = get_match_candidates(int(segment_id))
    return {"message": f"{kind} scoring complete for segment {segment_id}", "candidates": result["data"]}


def create_segment(
    segment_name: str,
    activity_id: int,
    start_m: int,
    end_m: int,
    is_course: bool,
) -> int:
    """
    Create a course/segment from an activity range.

    Mirrors the legacy frontend_functions/segment_creation.py::new_segment_creation
    flow exactly: CALL activities.segment_matching_segment_creation, resolve the
    new id via MAX(segment_id), then CALL
    activities.segment_matching_finalize_match(TRUE, ...) to record the source
    activity's own confirmed match (confidence 0), then a scoped
    CALL staging.update_segment_details(activity_id) so the reference
    activity's segments_details row exists at creation time (004-005 Bug 8 —
    creation previously skipped the sole segments_details writer, leaving the
    reference match invisible to report/leaderboard views). Parameterized; no pandas.

    Args:
        segment_name: New segment/course name (non-empty, <= 200 chars).
        activity_id: Source activity.
        start_m: Trim-gate start in meters.
        end_m: Trim-gate end in meters.
        is_course: True = course, False = segment.

    Returns:
        int: The new segment_id.

    Raises:
        ValueError: On validation failure or missing source/new row.
    """
    name = (segment_name or "").strip()
    if not name:
        raise ValueError("name must be non-empty")
    if len(name) > 200:
        raise ValueError("name must be <= 200 characters")
    if start_m < 0 or end_m < 0:
        raise ValueError("start_m and end_m must be >= 0")
    if end_m < start_m:
        raise ValueError("end_m must be >= start_m")
    meta = sql_to_dict(
        "SELECT activity_id, distance_m FROM activities.activities WHERE activity_id = %s",
        (activity_id,),
    )
    if not meta:
        raise ValueError(f"activity_id={activity_id} not found")
    dist = meta[0].get("distance_m")
    if dist is not None and end_m > float(dist):
        raise ValueError(
            f"end_m ({end_m}) exceeds activity distance ({float(dist):.1f} m)"
        )
    err = qec(
        "CALL activities.segment_matching_segment_creation(%s, %s, %s, %s, %s)",
        [name, int(activity_id), int(start_m), int(end_m), bool(is_course)],
    )
    if err:
        raise ValueError(f"segment creation failed: {err}")
    new_id = one_sql_result("SELECT MAX(segment_id) FROM activities.segments")
    if new_id is None:
        raise ValueError("segment creation produced no row")
    err = qec(
        "CALL activities.segment_matching_finalize_match(TRUE, %s, %s, %s, %s, 0::NUMERIC)",
        [int(activity_id), int(new_id), int(start_m), int(end_m)],
    )
    if err:
        raise ValueError(f"finalize match failed: {err}")
    # 004-005 Bug 8: write the reference activity's segments_details row at
    # creation time. Scoped to the source activity (per-activity, never the
    # unscoped NULL variant — the full-scan variant hit a corrupt heap page,
    # see confirm_match above). Same failure mapping as confirm_match.
    err = qec("CALL staging.update_segment_details(%s);", [int(activity_id)])
    if err:
        raise ValueError(f"update_segment_details failed: {err}")
    return int(new_id)


def delete_segment(segment_id: int) -> Dict[str, Any]:
    """
    Delete a segment with its match rows and detail records.

    Mirrors the legacy Streamlit delete flow (segment_matches -> segments ->
    segments_details) but adds the child tables that reference the segment, in
    ONE transaction:

    - activities.segment_match_exclusions: FK segment_match_exclusions_segment_id_fkey
      is ON DELETE NO ACTION (verified live), so a plain parent DELETE fails
      whenever exclusion rows exist -> delete first.
    - activities.distinct_segments: derived pair rows keyed by segment_id /
      match_seg_id; removed so no orphan pairing rows survive.
    - activities.segment_matches, activities.segments_details: match + effort
      records for the segment.
    - activities.segments: the segment row itself.

    Five parameterized single-row DELETEs on a single connection (Pi-5: no
    scans, no per-row round-trips, no pandas). Rolls back as a unit.

    Args:
        segment_id: The segment/course to remove.

    Returns:
        Dict {message, segment_id, deleted_matches, deleted_details}.

    Raises:
        ValueError: When the segment does not exist or a statement fails.
    """
    seg = sql_to_dict(
        "SELECT segment_id, segment_name FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    name = seg[0].get("segment_name") or ""
    deleted_matches = 0
    deleted_details = 0
    conn = get_conn()
    conn.autocommit = False
    try:
        cur = conn.cursor()
        cur.execute(
            "DELETE FROM activities.segment_match_exclusions WHERE segment_id = %s",
            (segment_id,),
        )
        cur.execute(
            "DELETE FROM activities.distinct_segments WHERE segment_id = %s OR match_seg_id = %s",
            (segment_id, segment_id),
        )
        cur.execute(
            "DELETE FROM activities.segment_matches WHERE segment_id = %s",
            (segment_id,),
        )
        deleted_matches = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        cur.execute(
            "DELETE FROM activities.segments_details WHERE segment_id = %s",
            (segment_id,),
        )
        deleted_details = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        cur.execute(
            "DELETE FROM activities.segments WHERE segment_id = %s",
            (segment_id,),
        )
        removed = cur.rowcount
        if not removed:
            raise ValueError(f"segment_id={segment_id} not found")
        conn.commit()
        cur.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {
        "message": (
            f"Segment {segment_id} '{name}' deleted "
            f"({deleted_matches} match rows, {deleted_details} detail rows removed)"
        ),
        "segment_id": int(segment_id),
        "deleted_matches": deleted_matches,
        "deleted_details": deleted_details,
    }


def reset_match_tables(confirm_reset: bool) -> Dict[str, Any]:
    """
    Destructive reset of matching data.

    Legacy sequence (segment_creation.py reset button): TRUNCATE
    segment_matches -> segment_match_exclusions -> distinct_segments ->
    segments RESTART IDENTITY CASCADE, extended with segments_details.

    Rationale for segments_details: the segments truncate restarts the
    segment_id identity, so surviving effort rows would re-attach to newly
    created segments that recycle those ids (phantom efforts / leaderboard
    rows). Legacy left them behind; resetting them keeps the wipe consistent
    with the per-segment delete in delete_segment.

    All five TRUNCATEs run in ONE transaction on a single connection, so a
    failure leaves the matching data untouched. TRUNCATE does not scan rows
    (Pi-5 friendly; also avoids the pre-existing corrupt heap page that an
    unscoped segment_matches scan hits). No pandas.

    Args:
        confirm_reset: Deliberate-activation flag (OQ-2: confirmation dialog).

    Returns:
        Dict {message, truncated_count} where truncated_count is the number of
        tables truncated.

    Raises:
        ValueError: When confirm_reset is not true or a statement fails.
    """
    if not confirm_reset:
        raise ValueError("confirm_reset must be true")
    statements = [
        "TRUNCATE TABLE activities.segment_matches",
        "TRUNCATE TABLE activities.segment_match_exclusions",
        "TRUNCATE TABLE activities.distinct_segments",
        "TRUNCATE TABLE activities.segments_details",
        "TRUNCATE TABLE activities.segments RESTART IDENTITY CASCADE",
    ]
    conn = get_conn()
    conn.autocommit = False
    try:
        cur = conn.cursor()
        for stmt in statements:
            cur.execute(stmt)
        conn.commit()
        cur.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {
        "message": (
            "Match tables reset: segment_matches, segment_match_exclusions, "
            "distinct_segments, segments_details truncated and segments reset"
        ),
        "truncated_count": len(statements),
    }


def rename_segment(segment_id: int, new_name: str) -> Dict[str, Any]:
    """
    Rename a course/segment.

    Args:
        segment_id: The course/segment to rename.
        new_name: New name (stripped, non-empty, <= 200 chars).

    Returns:
        Dict {segment_id, segment_name} per the RenameResponse contract.

    Raises:
        ValueError: On validation failure or unknown segment_id.
    """
    name = (new_name or "").strip()
    if not name:
        raise ValueError("new_name must be non-empty")
    if len(name) > 200:
        raise ValueError("new_name must be <= 200 characters")
    seg = sql_to_dict(
        "SELECT segment_id FROM activities.segments WHERE segment_id = %s",
        (segment_id,),
    )
    if not seg:
        raise ValueError(f"segment_id={segment_id} not found")
    err = qec(
        "UPDATE activities.segments SET segment_name = %s WHERE segment_id = %s",
        [name, int(segment_id)],
    )
    if err:
        raise ValueError(f"segment rename failed: {err}")
    return {"segment_id": int(segment_id), "segment_name": name}


def get_segment_name(segment_id: int) -> str:
    """
    Resolve the segment_name for a segment_id.

    Used by the visuals endpoint to populate the SegmentVisuals.segment_name
    contract field from the request's segment_id. Falls back to "" when unknown.
    """
    result = sql_to_dict(
        "SELECT segment_name FROM activities.segments WHERE segment_id = %s LIMIT 1",
        (segment_id,),
    )
    if not result:
        return ""
    return str(result[0].get("segment_name") or "")


def get_segment_activities(
    activity_type: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
) -> List[Dict[str, Any]]:
    """
    Retrieve the source-activity selection list for Segment Management.

    One row per activity in activities.activities (newest first) with:
    - child_segment_count: segments created FROM this activity
      (activities.segments.activity_reference_id = activity_id)
    - matched_count: segment efforts belonging to this activity
      (activities.segments_details.activity_id = activity_id)

    Counts are correlated subqueries (no JOIN fan-out), parameterized, with
    LIMIT/OFFSET pagination for Pi-5 memory bounds. Activity-type filtering
    reuses the legacy _ACTIVITY_TYPE_PATTERNS semantics (Run excludes trail).

    Args:
        activity_type: One of _ACTIVITY_TYPE_PATTERNS keys; None = any.
        limit: Max rows (1..200).
        offset: Pagination offset.

    Returns:
        List[Dict[str, Any]]: Activity summary rows.
    """
    sql = """
        SELECT
            a.activity_id,
            a.activity_type_name,
            a.start_timestamp_utc AS start_time_utc,
            a.distance_m,
            (SELECT COUNT(*) FROM activities.segments s
              WHERE s.activity_reference_id = a.activity_id) AS child_segment_count,
            (SELECT COUNT(*) FROM activities.segments_details sd
              WHERE sd.activity_id = a.activity_id) AS matched_count
        FROM activities.activities a
        WHERE (%s::text IS NULL OR TRUE)
    """
    params: List[Any] = [activity_type]
    # Replace the no-op predicate with the legacy type pattern when known;
    # unknown strings fall back to a case-insensitive substring match.
    if activity_type in _ACTIVITY_TYPE_PATTERNS:
        sql = sql.replace(
            "WHERE (%s::text IS NULL OR TRUE)",
            f"WHERE ({_ACTIVITY_TYPE_PATTERNS[activity_type]})",
        )
        params = list(_ACTIVITY_TYPE_PARAMS[activity_type])
    elif activity_type:
        sql = sql.replace(
            "WHERE (%s::text IS NULL OR TRUE)",
            "WHERE (a.activity_type_name ILIKE %s)",
        )
        params = [f"%{activity_type}%"]
    else:
        sql = sql.replace(
            "WHERE (%s::text IS NULL OR TRUE)",
            "WHERE (TRUE)",
        )
        params = []

    sql += " ORDER BY a.start_timestamp_utc DESC NULLS LAST LIMIT %s OFFSET %s"
    params.extend([limit, offset])

    result = sql_to_dict(sql, tuple(params))
    return result if result else []


def get_courses_page(
    name: Optional[str] = None,
    min_distance: Optional[float] = None,
    max_distance: Optional[float] = None,
    page: int = 1,
    page_size: int = 20,
) -> Dict[str, Any]:
    """
    Retrieve the paginated course-review list for Segment Management.

    Reads activities.vw_segments_effort_stats filtered to is_course rows and
    projects the CourseInfo contract shape (segment_id -> course_id,
    segment_name -> course_name, matched_activity_count -> attempt_count,
    last_effort -> last_run, is_new = last_effort IS NULL).

    Single round-trip: COUNT(*) OVER() carries the filtered total alongside
    the page rows (Pi-5: avoids a second count query).

    Args:
        name: Case-insensitive substring on segment_name; None/empty = any.
        min_distance: Minimum distance_mi; None = any.
        max_distance: Maximum distance_mi; None = any.
        page: 1-based page number.
        page_size: Rows per page.

    Returns:
        Dict with data/total_count/page/page_size/total_pages.
    """
    offset = (page - 1) * page_size
    sql = """
        SELECT
            segment_id AS course_id,
            segment_name AS course_name,
            distance_mi,
            elevation_gain,
            last_effort AS last_run,
            matched_activity_count AS attempt_count,
            (last_effort IS NULL) AS is_new,
            COUNT(*) OVER() AS total_count
        FROM activities.vw_segments_effort_stats
        WHERE is_course = TRUE
          AND (%s::text IS NULL OR segment_name ILIKE %s)
          AND (%s::numeric IS NULL OR distance_mi >= %s)
          AND (%s::numeric IS NULL OR distance_mi <= %s)
        ORDER BY last_effort DESC NULLS LAST, course_name
        LIMIT %s OFFSET %s
    """
    params: List[Any] = [
        name, f"%{name}%" if name else None,
        min_distance, min_distance,
        max_distance, max_distance,
        page_size, offset,
    ]
    rows = sql_to_dict(sql, tuple(params)) or []
    total_count = int(rows[0]["total_count"]) if rows else 0
    data = [
        {k: r[k] for k in (
            "course_id", "course_name", "distance_mi", "elevation_gain",
            "last_run", "attempt_count", "is_new",
        )}
        for r in rows
    ]
    total_pages = (total_count + page_size - 1) // page_size if total_count else 0
    return {
        "data": data,
        "total_count": total_count,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
    }


_METERS_PER_MILE = 1609.344
_CACHE_SERIES_POINTS = 150


def _compute_mile_splits_from_distance(activity_id: int) -> List[Dict[str, Any]]:
    """Compute per-mile splits from activities.activity_details_distance."""
    sql = """
        WITH pts AS (
            SELECT
                distance_m,
                elapsed_duration_ms,
                heartrate_bpm,
                FLOOR(distance_m / %s)::int + 1 AS mile_index
            FROM activities.activity_details_distance
            WHERE activity_id = %s
              AND distance_m IS NOT NULL
              AND elapsed_duration_ms IS NOT NULL
        ),
        grouped AS (
            SELECT
                mile_index,
                MIN(distance_m) AS start_m,
                MAX(distance_m) AS end_m,
                MIN(elapsed_duration_ms) AS start_ms,
                MAX(elapsed_duration_ms) AS end_ms,
                AVG(heartrate_bpm)::numeric(5, 1) AS avg_hr
            FROM pts
            GROUP BY mile_index
            ORDER BY mile_index ASC
        )
        SELECT
            mile_index,
            ROUND((end_m - start_m)::numeric, 2) AS distance_m,
            ROUND(((end_ms - start_ms) / 1000.0)::numeric, 2) AS elapsed_s,
            avg_hr
        FROM grouped
        WHERE (end_m - start_m) > 0
          AND (end_ms - start_ms) >= 0
        ORDER BY mile_index ASC
    """
    rows = sql_to_dict(sql, (_METERS_PER_MILE, activity_id)) or []
    splits: List[Dict[str, Any]] = []
    for row in rows:
        dist_m = float(row["distance_m"])
        elapsed_s = float(row["elapsed_s"])
        miles = dist_m / _METERS_PER_MILE
        pace_s = round(elapsed_s / miles, 2) if miles > 0 else None
        is_partial = dist_m < (_METERS_PER_MILE * 0.98)
        splits.append({
            "mile_index": int(row["mile_index"]),
            "distance_m": round(dist_m, 2),
            "elapsed_s": round(elapsed_s, 2),
            "pace_s_per_mi": pace_s,
            "avg_hr": float(row["avg_hr"]) if row.get("avg_hr") is not None else None,
            "is_partial": is_partial,
        })
    return splits


def _compute_aligned_series_from_distance(
    activity_id: int,
    target_points: int = _CACHE_SERIES_POINTS,
) -> List[Dict[str, Any]]:
    """Compute a downsampled distance-aligned HR/elevation series (~150 points)."""
    sql = """
        WITH bounds AS (
            SELECT MAX(distance_m) AS max_m
            FROM activities.activity_details_distance
            WHERE activity_id = %s
              AND distance_m IS NOT NULL
        ),
        bucketed AS (
            SELECT
                FLOOR((d.distance_m / GREATEST(b.max_m, 1)) * %s)::int AS bucket,
                MAX(d.distance_m) AS distance_m,
                AVG(d.heartrate_bpm) AS heartrate_bpm,
                AVG(COALESCE(d.elevation_m_smooth, d.elevation_m)) AS elevation_m
            FROM activities.activity_details_distance d
            CROSS JOIN bounds b
            WHERE d.activity_id = %s
              AND d.distance_m IS NOT NULL
              AND b.max_m > 0
            GROUP BY bucket
            ORDER BY bucket ASC
        )
        SELECT
            distance_m,
            heartrate_bpm,
            elevation_m
        FROM bucketed
        ORDER BY distance_m ASC
    """
    rows = sql_to_dict(sql, (activity_id, max(target_points - 1, 1), activity_id)) or []
    series: List[Dict[str, Any]] = []
    for row in rows:
        dist_m = float(row["distance_m"])
        series.append({
            "distance_m": round(dist_m, 1),
            "distance_mi": round(dist_m / _METERS_PER_MILE, 3),
            "heartrate_bpm": round(float(row["heartrate_bpm"]), 1) if row.get("heartrate_bpm") is not None else None,
            "elevation_m": round(float(row["elevation_m"]), 1) if row.get("elevation_m") is not None else None,
        })
    return series


def _compute_nutrition_lookback(activity_id: int) -> Dict[str, Optional[float]]:
    """Compute pre-activity nutrition sums from food.diary_entries (2h caffeine, 2h/12h kcal)."""
    sql = """
        SELECT
            a.start_time_utc,
            COALESCE(SUM(CASE
                WHEN f.logged_at >= a.start_time_utc - INTERVAL '2 hours'
                 AND f.logged_at <= a.start_time_utc
                THEN f.caffeine_mg END), 0) AS caffeine_2h_mg,
            COALESCE(SUM(CASE
                WHEN f.logged_at >= a.start_time_utc - INTERVAL '2 hours'
                 AND f.logged_at <= a.start_time_utc
                THEN f.kcal END), 0) AS kcal_2h,
            COALESCE(SUM(CASE
                WHEN f.logged_at >= a.start_time_utc - INTERVAL '12 hours'
                 AND f.logged_at <= a.start_time_utc
                THEN f.kcal END), 0) AS kcal_12h,
            COUNT(f.entry_id) AS entry_count
        FROM activities.activities a
        LEFT JOIN food.diary_entries f
          ON f.logged_at >= a.start_time_utc - INTERVAL '12 hours'
         AND f.logged_at <= a.start_time_utc
        WHERE a.activity_id = %s
        GROUP BY a.start_time_utc
    """
    rows = sql_to_dict(sql, (activity_id,)) or []
    if not rows or int(rows[0].get("entry_count") or 0) == 0:
        return {"caffeine_2h_mg": None, "kcal_2h": None, "kcal_12h": None}
    row = rows[0]
    return {
        "caffeine_2h_mg": round(float(row["caffeine_2h_mg"]), 1) if row.get("caffeine_2h_mg") is not None else None,
        "kcal_2h": round(float(row["kcal_2h"]), 1) if row.get("kcal_2h") is not None else None,
        "kcal_12h": round(float(row["kcal_12h"]), 1) if row.get("kcal_12h") is not None else None,
    }


def compute_and_store_activity_cache(activity_id: int) -> None:
    """
    Compute and upsert precomputed mile splits and report cache rows for an activity.

    Populates `activities.activity_mile_splits` and `activities.activity_report_cache`
    from `activities.activity_details_distance` and `food.diary_entries`.
    """
    int_a = int(activity_id)
    splits = _compute_mile_splits_from_distance(int_a)
    series = _compute_aligned_series_from_distance(int_a)
    nutrition = _compute_nutrition_lookback(int_a)

    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM activities.activity_mile_splits WHERE activity_id = %s",
                (int_a,),
            )
            if splits:
                values = [
                    (
                        int_a,
                        s["mile_index"],
                        s["distance_m"],
                        s["elapsed_s"],
                        s["pace_s_per_mi"],
                        s["avg_hr"],
                        s["is_partial"],
                    )
                    for s in splits
                ]
                execute_values(
                    cur,
                    """
                    INSERT INTO activities.activity_mile_splits (
                        activity_id, mile_index, distance_m, elapsed_s,
                        pace_s_per_mi, avg_hr, is_partial, updated_at
                    )
                    VALUES %s
                    """,
                    [v + (None,) for v in values],
                    template="(%s, %s, %s, %s, %s, %s, %s, COALESCE(%s, CURRENT_TIMESTAMP))",
                )

            cur.execute(
                """
                INSERT INTO activities.activity_report_cache (
                    activity_id, series_json, nutrition_json, updated_at
                )
                VALUES (%s, %s::jsonb, %s::jsonb, CURRENT_TIMESTAMP)
                ON CONFLICT (activity_id) DO UPDATE SET
                    series_json = EXCLUDED.series_json,
                    nutrition_json = EXCLUDED.nutrition_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (int_a, json.dumps(series), json.dumps(nutrition)),
            )
        conn.commit()
    finally:
        conn.close()


def get_activity_mile_splits(activity_id: int) -> List[Dict[str, Any]]:
    """
    Return cached mile splits for an activity, computing on demand if absent.
    """
    sql = """
        SELECT
            mile_index,
            distance_m,
            elapsed_s,
            pace_s_per_mi,
            avg_hr,
            is_partial
        FROM activities.activity_mile_splits
        WHERE activity_id = %s
        ORDER BY mile_index ASC
    """
    try:
        rows = sql_to_dict(sql, (activity_id,)) or []
    except Exception:
        rows = []
    if rows:
        return [
            {
                "mile_index": int(r["mile_index"]),
                "distance_m": float(r["distance_m"]),
                "elapsed_s": float(r["elapsed_s"]),
                "pace_s_per_mi": float(r["pace_s_per_mi"]) if r.get("pace_s_per_mi") is not None else None,
                "avg_hr": float(r["avg_hr"]) if r.get("avg_hr") is not None else None,
                "is_partial": bool(r.get("is_partial")),
            }
            for r in rows
        ]
    return _compute_mile_splits_from_distance(activity_id)


def get_activity_report_cache(activity_id: int) -> Optional[Dict[str, Any]]:
    """
    Return cached downsampled series and nutrition JSONB for an activity, or None.
    """
    sql = """
        SELECT series_json, nutrition_json, updated_at
        FROM activities.activity_report_cache
        WHERE activity_id = %s
    """
    try:
        rows = sql_to_dict(sql, (activity_id,)) or []
    except Exception:
        return None
    if not rows:
        return None
    row = rows[0]
    return {
        "series": row.get("series_json") or [],
        "nutrition": row.get("nutrition_json") or {},
        "updated_at": row.get("updated_at"),
    }


def get_course_comparison_baselines(segment_id: int, activity_id: int) -> Dict[str, Any]:
    """
    Return current effort, comparison baselines (prior, best_cycle, best_365, all_time),
    and up to 30 prior comparable efforts from activities.vw_segment_leaderboard.
    """
    rows = get_segment_leaderboard(segment_id)
    current = next((r for r in rows if int(r.get("activity_id") or 0) == int(activity_id)), None)
    others = [r for r in rows if int(r.get("activity_id") or 0) != int(activity_id)]

    def _start_key(r: Dict[str, Any]) -> str:
        return str(r.get("start_time_utc") or "")

    def _elapsed_key(r: Dict[str, Any]) -> float:
        val = r.get("elapsed_duration_s")
        return float(val) if val is not None else float("inf")

    current_start = _start_key(current) if current else ""
    earlier = [r for r in others if not current_start or _start_key(r) < current_start]
    earlier_sorted = sorted(earlier, key=_start_key, reverse=True)

    prior = earlier_sorted[0] if earlier_sorted else None
    cycle_candidates = [r for r in others if r.get("cycle_name") == "Current Cycle"]
    y365_candidates = [r for r in others if r.get("cycle_name") in ("Current Cycle", "Last 365")]

    best_cycle = min(cycle_candidates, key=_elapsed_key) if cycle_candidates else None
    best_365 = min(y365_candidates, key=_elapsed_key) if y365_candidates else None
    all_time = min(others, key=_elapsed_key) if others else None

    return {
        "current": current,
        "prior": prior,
        "best_cycle": best_cycle,
        "best_365": best_365,
        "all_time": all_time,
        "history": earlier_sorted[:30],
    }


def get_course_effort_distribution(segment_id: int) -> List[Dict[str, Any]]:
    """
    Return distinct efforts on a course/segment ordered fastest-first for distribution charts.
    """
    sql = """
        SELECT
            activity_id,
            start_time_utc,
            elapsed_duration_s,
            avg_hr
        FROM activities.vw_segment_leaderboard
        WHERE segment_id = %s
          AND elapsed_duration_s IS NOT NULL
        ORDER BY elapsed_duration_s ASC, start_time_utc ASC
    """
    return sql_to_dict(sql, (segment_id,)) or []


def search_matching_activities(
    activity_type: Optional[str] = None,
    min_distance_mi: Optional[float] = None,
    max_distance_mi: Optional[float] = None,
    limit: int = 50,
) -> List[Dict[str, Any]]:
    """
    Return newest-first activities filtered by activity type and distance range (miles).
    """
    bounded_limit = max(1, min(int(limit or 50), 100))
    conditions: List[str] = ["distance_m IS NOT NULL", "distance_m > 0"]
    params: List[Any] = []

    if activity_type in _ACTIVITY_TYPE_PATTERNS:
        conditions.append(f"({_ACTIVITY_TYPE_PATTERNS[activity_type]})")
        params.extend(_ACTIVITY_TYPE_PARAMS[activity_type])
    elif activity_type == "Other":
        conditions.append(
            "activity_type_name NOT ILIKE %s "
            "AND activity_type_name NOT ILIKE %s "
            "AND activity_type_name NOT ILIKE %s"
        )
        params.extend(["%run%", "%hik%", "%walk%"])

    if min_distance_mi is not None:
        conditions.append("distance_m >= %s")
        params.append(float(min_distance_mi) * _METERS_PER_MILE)

    if max_distance_mi is not None:
        conditions.append("distance_m <= %s")
        params.append(float(max_distance_mi) * _METERS_PER_MILE)

    where_sql = " AND ".join(conditions)
    sql = f"""
        SELECT
            activity_id,
            activity_name,
            activity_type_name,
            start_time_utc,
            ROUND((distance_m / %s)::numeric, 2) AS distance_mi,
            duration_elapsed_s
        FROM activities.activities
        WHERE {where_sql}
        ORDER BY start_time_utc DESC, activity_id DESC
        LIMIT %s
    """
    query_params: List[Any] = [_METERS_PER_MILE] + params + [bounded_limit]
    return sql_to_dict(sql, tuple(query_params)) or []


def get_closest_course_candidate(activity_id: int) -> Optional[Dict[str, Any]]:
    """
    Return the closest unmatched/unrejected course (`is_course = TRUE`) for an
    activity using PostGIS Hausdorff distance in the course's UTM projection.
    """
    rows = sql_to_dict(
        """
        SELECT
            s.segment_id,
            s.segment_name,
            s.distance_m::float AS course_distance_m,
            a.distance_m::float AS activity_distance_m,
            ST_HausdorffDistance(
                ST_Transform(ST_Force2D(a.activity_path), s.utm_srid),
                ST_Force2D(s.segment_path_transformed)
            ) AS hausdorff_m,
            ST_Distance(
                ST_Transform(ST_StartPoint(a.activity_path), s.utm_srid),
                ST_StartPoint(s.segment_path_transformed)
            ) AS start_dist_m,
            ST_Distance(
                ST_Transform(ST_EndPoint(a.activity_path), s.utm_srid),
                ST_EndPoint(s.segment_path_transformed)
            ) AS end_dist_m
        FROM activities.activities a
        JOIN activities.segments s
          ON s.is_course = TRUE
         AND s.segment_path_transformed IS NOT NULL
         AND s.utm_srid IS NOT NULL
         AND a.activity_path IS NOT NULL
        WHERE a.activity_id = %s
          AND s.distance_m BETWEEN a.distance_m * 0.65 AND a.distance_m * 1.35
          AND NOT EXISTS (
              SELECT 1
              FROM activities.segment_matches sm
              WHERE sm.segment_id = s.segment_id
                AND sm.activity_id = a.activity_id
          )
        ORDER BY hausdorff_m ASC NULLS LAST
        LIMIT 1
        """,
        (int(activity_id),),
    )
    if not rows:
        return None
    r = rows[0]
    hausdorff = float(r["hausdorff_m"]) if r.get("hausdorff_m") is not None else 0.0
    course_dist = float(r["course_distance_m"]) if r.get("course_distance_m") is not None else 0.0
    act_dist = float(r["activity_distance_m"]) if r.get("activity_distance_m") is not None else 0.0
    return {
        "segment_id": int(r["segment_id"]),
        "segment_name": str(r.get("segment_name") or ""),
        "course_distance_m": course_dist,
        "activity_distance_m": act_dist,
        "hausdorff_m": hausdorff,
        "start_dist_m": float(r["start_dist_m"]) if r.get("start_dist_m") is not None else 0.0,
        "end_dist_m": float(r["end_dist_m"]) if r.get("end_dist_m") is not None else 0.0,
    }


def respond_course_match_candidate(
    activity_id: int, segment_id: int, approved: bool
) -> Dict[str, Any]:
    """
    Confirm or reject a manual course rematch for an activity using the full
    activity distance span via segment_matching_finalize_match.
    On approval, refreshes segment details and clears the cached report row.
    """
    seg = sql_to_dict(
        "SELECT segment_id, segment_name FROM activities.segments WHERE segment_id = %s AND is_course = TRUE",
        (int(segment_id),),
    )
    if not seg:
        raise ValueError(f"Course segment_id={segment_id} not found")

    bounds = sql_to_dict(
        """
        SELECT
            MIN(distance_m)::integer AS start_m,
            MAX(distance_m)::integer AS end_m
        FROM activities.activity_details_distance
        WHERE activity_id = %s
        """,
        (int(activity_id),),
    )
    if not bounds or bounds[0].get("end_m") is None:
        raise ValueError(f"No distance telemetry found for activity_id={activity_id}")

    start_m = int(bounds[0]["start_m"] or 0)
    end_m = int(bounds[0]["end_m"])
    flag = "TRUE" if approved else "FALSE"
    err = qec(
        f"CALL activities.segment_matching_finalize_match({flag}, %s, %s, %s, %s, %s::NUMERIC)",
        [int(activity_id), int(segment_id), start_m, end_m, 1.0 if approved else 0.0],
    )
    if err:
        raise ValueError(f"finalize course match failed: {err}")

    if approved:
        err = qec("CALL staging.update_segment_details(%s);", [int(activity_id)])
        if err:
            raise ValueError(f"update_segment_details failed: {err}")
        qec(
            "DELETE FROM activities.activity_report_cache WHERE activity_id = %s",
            [int(activity_id)],
        )

    return {
        "approved": approved,
        "activity_id": int(activity_id),
        "segment_id": int(segment_id),
        "segment_name": str(seg[0].get("segment_name") or ""),
    }


__all__ = [
    'get_activities_list',
    'get_activity_by_id',
    'get_activity_telemetry',
    'get_segment_matches',
    'get_recent_activities',
    'get_activity_stats',
    'get_activity_report_target',
    'get_activity_report_efforts',
    'get_activity_report_charts',
    'get_activity_course_path',
    'get_segment_effort_slice',
    'compute_and_store_activity_cache',
    'get_activity_mile_splits',
    'get_activity_report_cache',
    'get_course_comparison_baselines',
    'get_course_effort_distribution',
    'get_closest_course_candidate',
    'respond_course_match_candidate',
    'search_matching_activities',
    # 009-002 Leaderboards
    'get_leaderboard_segments',
    'get_segment_leaderboard',
    'get_segment_visuals_telemetry',
    'stage_leaderboard_visuals',
    'get_segment_name',
    # 009-003 Segment Management
    'get_segment_activities',
    'get_courses_page',
    # 009-003 Segment Management
    'get_segment_reference_windows',
    # 009-003 Segment Management
    'get_activity_route',
    # 009-003 Segment Management
    'get_match_candidates',
    'run_find_matches',
    'run_find_step',
    'finalize_candidate_match',
    'bulk_confirm_matches',
    'bulk_reject_matches',
    'run_extra_scoring',
    # 009-003 Segment Management
    'create_segment',
    # 009-003 Segment Management
    'delete_segment',
    'reset_match_tables',
    'rename_segment',
]