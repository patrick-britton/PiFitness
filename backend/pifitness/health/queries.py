"""
Health Query Functions
======================

Database query functions extracted from frontend_functions/health_module.py.
These functions return plain Python data structures with no Streamlit dependencies.
"""

import json
from typing import List, Dict, Any, Optional, Union, Sequence
from datetime import datetime, date, timedelta, timezone
from pifitness.core.db import qec, sql_to_dict
from pifitness.health.schemas import HeartRate, SleepData

def get_weight_targets() -> Sequence[Dict[str, Any]]:
    """
    Retrieve weight targets from the database.

    Returns:
        List[Dict[str, Any]]: List of weight target records with ts_utc, weight_lb, and target_date fields.
    """
    tgt_sql = '''
    SELECT ts_utc, round(weight_total_g*0.00220462,1) as weight_lb, target_date
    FROM health.weight_target
    ORDER BY ts_utc DESC
    '''
    result = sql_to_dict(tgt_sql)
    return result if result else []

def add_weight_target(
    date: str,
    weight_lb: float,
    target_date: Optional[str] = None,
) -> Union[str, List[str]]:
    """
    Add a new weight target to the database.

    Args:
        date (str): Effective start date string in format 'YYYY-MM-DD'
        weight_lb (float): Weight in pounds
        target_date (Optional[str]): Optional goal attainment date string in format 'YYYY-MM-DD'

    Returns:
        Union[str, List[str]]: Result message from the database operation
    """
    weight_g = int(round(weight_lb / 0.00220462, 0))
    normalized_target_date = target_date.strip() if target_date and target_date.strip() else None

    sql = '''
    INSERT INTO health.weight_target (ts_utc, weight_total_g, target_date)
    VALUES (%s::TIMESTAMPTZ, %s, %s::DATE)
    ON CONFLICT (ts_utc) DO UPDATE SET
        weight_total_g = EXCLUDED.weight_total_g,
        target_date = EXCLUDED.target_date
    '''
    result = qec(sql, [date, weight_g, normalized_target_date])
    return result if result else "Success"

def add_training_cycle(
    cycle_start_date: str,
    cycle_name: Optional[str] = None,
) -> Union[str, List[str]]:
    """
    Add or update a training cycle start date and name.

    Args:
        cycle_start_date (str): Date string in format 'YYYY-MM-DD'
        cycle_name (Optional[str]): Optional cycle name; defaults to 'Cycle YYYY-MM-DD'

    Returns:
        Union[str, List[str]]: Result message from the database operation
    """
    effective_name = cycle_name.strip() if cycle_name and cycle_name.strip() else f"Cycle {cycle_start_date}"
    sql = '''
    INSERT INTO activities.training_cycle_dates (cycle_start_utc, cycle_name)
    VALUES (%s::TIMESTAMPTZ, %s)
    ON CONFLICT (cycle_start_utc) DO UPDATE SET
        cycle_name = EXCLUDED.cycle_name
    '''
    result = qec(sql, [cycle_start_date, effective_name])
    return result if result else "Success"

def get_weight_viz_data(
    xaxis: str,
    xlimit: str,
    yaxis: List[str],
    history_limit: int
) -> Sequence[Dict[str, Any]]:
    """
    Retrieve weight visualization data based on user-selected parameters.

    Args:
        xaxis (str): X-axis column name (e.g., 'day_of_year', 'dm30')
        xlimit (str): X-axis limit column name (e.g., 'relative_year', 'relative_30')
        yaxis (List[str]): List of Y-axis column names to retrieve
        history_limit (int): Number of periods to include

    Returns:
        List[Dict[str, Any]]: Weight visualization data with selected columns
    """
    # Build dynamic SQL query
    columns = [xaxis, xlimit] + yaxis
    column_list = ', '.join(columns)

    sql = f'''
    SELECT {column_list}
    FROM health.vw_weight_viz
    WHERE {xlimit} > -{history_limit}
    ORDER BY {xlimit} ASC
    '''
    result = sql_to_dict(sql)
    return result if result else []

def add_photo_metadata(
    photo_type: str,
    file_name: str,
    captured_at_utc: Optional[datetime] = None,
    metadata_json: Optional[Dict[str, Any]] = None,
) -> Union[str, List[str]]:
    """
    Add photo metadata to the database.

    Args:
        photo_type (str): Type of photo ('front' or 'side')
        file_name (str): Name of the photo file
        captured_at_utc (Optional[datetime]): Capture timestamp in UTC
        metadata_json (Optional[Dict[str, Any]]): Scraped image/EXIF metadata

    Returns:
        Union[str, List[str]]: Result message from the database operation
    """
    ts = captured_at_utc if captured_at_utc is not None else datetime.now(timezone.utc)
    meta_str = json.dumps(metadata_json) if metadata_json is not None else None
    ins_sql = '''
    INSERT INTO health.photo_metadata (captured_at_utc, photo_type, file_name, metadata_json)
    VALUES (%s, %s, %s, %s::jsonb)
    '''
    result = qec(ins_sql, [ts, photo_type, file_name, meta_str])
    return result if result else "Success"

def add_body_dimensions(
    butt_cm: float,
    waist_cm: float,
    stomach_cm: float,
    chest_cm: float,
    neck_cm: Optional[float] = None,
) -> Union[str, List[str]]:
    """
    Add body dimension measurements to the database.

    Args:
        butt_cm (float): Butt circumference in centimeters
        waist_cm (float): Waist circumference in centimeters
        stomach_cm (float): Stomach circumference in centimeters
        chest_cm (float): Chest circumference in centimeters
        neck_cm (Optional[float]): Optional neck circumference in centimeters

    Returns:
        Union[str, List[str]]: Result message from the database operation
    """
    ins_sql = '''
    INSERT INTO health.body_dimensions(butt_cm, waist_cm, stomach_cm, chest_cm, neck_cm)
    VALUES (%s, %s, %s, %s, %s)
    '''
    result = qec(ins_sql, [butt_cm, waist_cm, stomach_cm, chest_cm, neck_cm])
    return result if result else "Success"

# ---------------------------------------------------------------------------
# Heart Rate
# ---------------------------------------------------------------------------

def get_heart_rate_timeseries(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    limit: int = 1000,
) -> Sequence[Dict[str, Any]]:
    """
    Retrieve heart rate time series data from the database.

    Args:
        start_date (Optional[date]): Filter by start date (inclusive).
        end_date (Optional[date]): Filter by end date (inclusive).
        limit (int): Maximum number of data points to return.

    Returns:
        Sequence[Dict[str, Any]]: List of heart rate records with
        ts_utc, heartrate_bpm, activity_label, and hr_date fields.
    """
    sql = "SELECT ts_utc, heartrate_bpm, activity_label, hr_date FROM health.heartrate_raw"
    params = []
    conditions = []

    if start_date:
        conditions.append("ts_utc >= %s::DATE")
        params.append(start_date)
    if end_date:
        conditions.append("ts_utc <= %s::DATE")
        params.append(end_date)

    if conditions:
        sql += " WHERE " + " AND ".join(conditions)

    sql += " ORDER BY ts_utc DESC LIMIT %s"
    params.append(limit)

    result = sql_to_dict(sql, params)
    return result if result else []


# ---------------------------------------------------------------------------
# Sleep Data
# ---------------------------------------------------------------------------

def get_sleep_data(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
) -> Sequence[Dict[str, Any]]:
    """
    Retrieve sleep data from the database.

    Args:
        start_date (Optional[date]): Filter by sleep end date (inclusive).
        end_date (Optional[date]): Filter by sleep end date (inclusive).

    Returns:
        Sequence[Dict[str, Any]]: List of sleep records with
        sleep_end_date, sleep_start_utc, sleep_end_utc, sleep_score,
        heartrate_bpm, spo2, breaths_per_min, hrv_value, sleep_duration_s,
        rem_sleep_s, light_sleep_s, awake_sleep_s, deep_sleep_s, score_label.
    """
    sql = """
        SELECT
            sleep_end_date,
            sleep_start_utc,
            sleep_end_utc,
            sleep_score,
            heartrate_bpm,
            spo2,
            breaths_per_min,
            hrv_value,
            sleep_duration_s,
            rem_sleep_s,
            light_sleep_s,
            awake_sleep_s,
            deep_sleep_s,
            score_label
        FROM health.sleep_totals
    """
    params = []
    conditions = []

    if start_date:
        conditions.append("sleep_end_date >= %s::DATE")
        params.append(start_date)
    if end_date:
        conditions.append("sleep_end_date <= %s::DATE")
        params.append(end_date)

    if conditions:
        sql += " WHERE " + " AND ".join(conditions)

    sql += " ORDER BY sleep_end_date DESC"

    result = sql_to_dict(sql, params)
    return result if result else []


# ---------------------------------------------------------------------------
# Adaptive Calorie Deficit (24-hour rolling window)
# ---------------------------------------------------------------------------

def _as_utc(value: Any) -> Optional[datetime]:
    """Normalize a datetime value from the database to timezone-aware UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    return None


def _compute_base_rate(now: datetime) -> tuple[Optional[float], str]:
    """
    Compute daily base metabolic burn rate (kcal/day).

    Uses a 28-day rolling adaptive estimate from food intake, active exercise
    burn, and weight delta (7,700 kcal/kg) when at least 2 weigh-ins span >= 7
    days. Otherwise falls back to Katch-McArdle BMR from the latest body
    composition row (using fat_pct fraction 0..1, or weight_muscle_g when
    fat_pct is null).
    """
    window_start_28d = now - timedelta(days=28)

    weigh_rows = sql_to_dict(
        """
        SELECT ts_utc, weight_total_g
        FROM health.body_composition_raw
        WHERE ts_utc >= %s AND weight_total_g IS NOT NULL
        ORDER BY ts_utc ASC
        """,
        [window_start_28d],
    )

    if weigh_rows and len(weigh_rows) >= 2:
        earliest_ts = _as_utc(weigh_rows[0].get("ts_utc"))
        latest_ts = _as_utc(weigh_rows[-1].get("ts_utc"))
        earliest_w = weigh_rows[0].get("weight_total_g")
        latest_w = weigh_rows[-1].get("weight_total_g")

        if earliest_ts and latest_ts and earliest_w is not None and latest_w is not None:
            span_days = (latest_ts - earliest_ts).total_seconds() / 86400.0
            if span_days >= 7.0:
                food_rows = sql_to_dict(
                    """
                    SELECT COALESCE(SUM(kcal), 0) AS total_kcal
                    FROM food.diary_entries
                    WHERE logged_at >= %s AND logged_at <= %s
                    """,
                    [earliest_ts, latest_ts],
                )
                act_rows = sql_to_dict(
                    """
                    SELECT COALESCE(SUM(GREATEST(0, COALESCE(calories, 0) - COALESCE(calories_bmr, 0))), 0) AS total_active_kcal
                    FROM activities.activities
                    WHERE start_time_utc >= %s AND start_time_utc <= %s
                    """,
                    [earliest_ts, latest_ts],
                )
                intake_kcal = float((food_rows[0].get("total_kcal") if food_rows else 0) or 0)
                active_kcal = float((act_rows[0].get("total_active_kcal") if act_rows else 0) or 0)
                weight_delta_kg = (float(latest_w) - float(earliest_w)) / 1000.0
                adaptive_rate = (intake_kcal - active_kcal - weight_delta_kg * 7700.0) / span_days
                if adaptive_rate > 0:
                    return round(adaptive_rate, 1), "adaptive"

    latest_comp = sql_to_dict(
        """
        SELECT weight_total_g, fat_pct, weight_muscle_g
        FROM health.body_composition_raw
        WHERE weight_total_g IS NOT NULL
        ORDER BY ts_utc DESC
        LIMIT 1
        """
    )

    if latest_comp:
        row = latest_comp[0]
        weight_total_g = row.get("weight_total_g")
        fat_pct = row.get("fat_pct")
        weight_muscle_g = row.get("weight_muscle_g")

        lbm_kg: Optional[float] = None
        if fat_pct is not None and weight_total_g is not None:
            lbm_kg = (float(weight_total_g) / 1000.0) * (1.0 - float(fat_pct))
        elif weight_muscle_g is not None:
            lbm_kg = float(weight_muscle_g) / 1000.0

        if lbm_kg is not None and lbm_kg > 0:
            bmr = 370.0 + 21.6 * lbm_kg
            return round(bmr, 1), "body_comp_fallback"

    return None, "unavailable"


def get_calorie_deficit_24h() -> Dict[str, Any]:
    """
    Compute the on-demand base burn rate and rolling 24-hour active calorie
    balance series in 96 fifteen-minute buckets.

    Returns:
        Dict[str, Any]: current_deficit_kcal, base_rate_kcal_per_day,
        base_rate_source ("adaptive" | "body_comp_fallback" | "unavailable"),
        series (list of {ts_utc, balance_kcal}), and events
        (list of {ts_utc, type, label, kcal}).
    """
    now = datetime.now(timezone.utc)
    window_start = now - timedelta(hours=24)

    base_rate, base_rate_source = _compute_base_rate(now)
    if base_rate is None:
        return {
            "current_deficit_kcal": None,
            "base_rate_kcal_per_day": None,
            "base_rate_source": "unavailable",
            "series": [],
            "events": [],
        }

    bucket_count = 96
    bucket_seconds = 15 * 60
    base_per_bucket = base_rate / float(bucket_count)
    deltas = [-base_per_bucket] * bucket_count
    events: List[Dict[str, Any]] = []

    food_rows = sql_to_dict(
        """
        SELECT name_snapshot, kcal, logged_at
        FROM food.diary_entries
        WHERE logged_at >= %s AND logged_at <= %s
        ORDER BY logged_at ASC
        """,
        [window_start, now],
    )
    for row in (food_rows or []):
        logged_at = _as_utc(row.get("logged_at"))
        kcal = float(row.get("kcal") or 0)
        if not logged_at or kcal == 0:
            continue
        offset_s = (logged_at - window_start).total_seconds()
        idx = int(offset_s // bucket_seconds)
        if 0 <= idx < bucket_count:
            deltas[idx] += kcal
            events.append({
                "ts_utc": logged_at.isoformat(),
                "type": "food",
                "label": str(row.get("name_snapshot") or "Food"),
                "kcal": round(kcal, 1),
            })

    activity_rows = sql_to_dict(
        """
        SELECT activity_name, calories, calories_bmr, start_time_utc, end_time_utc, duration_s
        FROM activities.activities
        WHERE start_time_utc <= %s
          AND COALESCE(end_time_utc, start_time_utc + make_interval(secs => COALESCE(duration_s, 0))) >= %s
        ORDER BY start_time_utc ASC
        """,
        [now, window_start],
    )
    for row in (activity_rows or []):
        start_ts = _as_utc(row.get("start_time_utc"))
        if not start_ts:
            continue
        duration_s = float(row.get("duration_s") or 0)
        end_ts = _as_utc(row.get("end_time_utc"))
        if end_ts is None:
            end_ts = start_ts + timedelta(seconds=max(0.0, duration_s))
        total_span_s = max(0.0, (end_ts - start_ts).total_seconds())
        active_kcal = max(0.0, float(row.get("calories") or 0) - float(row.get("calories_bmr") or 0))
        if active_kcal <= 0:
            continue

        allocated_total = 0.0
        if total_span_s <= 0:
            offset_s = (start_ts - window_start).total_seconds()
            idx = int(offset_s // bucket_seconds)
            if 0 <= idx < bucket_count:
                deltas[idx] -= active_kcal
                allocated_total = active_kcal
        else:
            for idx in range(bucket_count):
                b_start = window_start + timedelta(seconds=idx * bucket_seconds)
                b_end = b_start + timedelta(seconds=bucket_seconds)
                overlap_start = max(start_ts, b_start)
                overlap_end = min(end_ts, b_end)
                overlap_s = (overlap_end - overlap_start).total_seconds()
                if overlap_s > 0:
                    share = active_kcal * (overlap_s / total_span_s)
                    deltas[idx] -= share
                    allocated_total += share

        if allocated_total > 0:
            marker_ts = max(start_ts, window_start)
            events.append({
                "ts_utc": marker_ts.isoformat(),
                "type": "activity",
                "label": str(row.get("activity_name") or "Activity"),
                "kcal": round(-allocated_total, 1),
            })

    events.sort(key=lambda e: e["ts_utc"])

    balance = 0.0
    series: List[Dict[str, Any]] = [
        {"ts_utc": window_start.isoformat(), "balance_kcal": 0.0}
    ]
    for idx in range(bucket_count):
        balance += deltas[idx]
        bucket_end = window_start + timedelta(seconds=(idx + 1) * bucket_seconds)
        series.append({
            "ts_utc": bucket_end.isoformat(),
            "balance_kcal": round(balance, 1),
        })

    return {
        "current_deficit_kcal": round(balance, 1),
        "base_rate_kcal_per_day": base_rate,
        "base_rate_source": base_rate_source,
        "series": series,
        "events": events,
    }


# ---------------------------------------------------------------------------
# Weight Summary (homepage tile + modal)
# ---------------------------------------------------------------------------

_LB_PER_GRAM = 0.00220462
_KCAL_PER_LB = 7700.0 / (_LB_PER_GRAM * 1000.0)  # ~3492.67 kcal/lb (matches 7,700 kcal/kg)
_PROJECTION_MAX_LB_PER_DAY = 1.0
_PROJECTION_FLOOR_LB = 170.0
_PROJECTION_HORIZON_DAYS = 30


def _compute_gap_daily_rate(
    all_points: List[tuple[datetime, float]],
    now: datetime,
    local_tz: Any,
) -> float:
    """
    Compute the average daily weight change (lb/day) across unlogged calendar
    days over the past year, weighted by the number of missing days in each gap
    between bordering known weigh-ins.
    """
    year_cutoff = now - timedelta(days=365)
    by_day: Dict[date, float] = {}
    for ts, weight_lb in all_points:
        if ts >= year_cutoff:
            by_day[ts.astimezone(local_tz).date()] = weight_lb

    sorted_days = sorted(by_day.items())
    if len(sorted_days) < 2:
        return 0.0

    total_missing_days = 0
    weighted_change = 0.0
    for (d1, w1), (d2, w2) in zip(sorted_days, sorted_days[1:]):
        gap_days = (d2 - d1).days
        if gap_days > 1:
            missing_days = gap_days - 1
            daily_change = (w2 - w1) / float(gap_days)
            weighted_change += daily_change * missing_days
            total_missing_days += missing_days

    if total_missing_days <= 0:
        return 0.0

    avg_rate = weighted_change / float(total_missing_days)
    return max(-_PROJECTION_MAX_LB_PER_DAY, min(_PROJECTION_MAX_LB_PER_DAY, avg_rate))


def get_weight_summary() -> Dict[str, Any]:
    """
    Compute the homepage Weight tile and modal summary payload.

    Returns latest weight (lb), 7-day delta, consecutive local-calendar-day
    weigh-in streak (ending today or yesterday), 7-day sparkline, 30-day
    history, step-function target periods, a target-independent 30-day forward
    projection capped at 1 lb/day and floored at 170 lb, and suggested y-axis
    bounds.
    """
    now = datetime.now(timezone.utc)
    local_tz = datetime.now().astimezone().tzinfo
    today_local = datetime.now(local_tz).date()

    weight_rows = sql_to_dict(
        """
        SELECT ts_utc, weight_total_g
        FROM health.body_composition_raw
        WHERE weight_total_g IS NOT NULL
        ORDER BY ts_utc ASC
        """
    )

    all_points: List[tuple[datetime, float]] = []
    for row in (weight_rows or []):
        ts = _as_utc(row.get("ts_utc"))
        wg = row.get("weight_total_g")
        if ts is None or wg is None:
            continue
        all_points.append((ts, float(wg) * _LB_PER_GRAM))

    target_rows = sql_to_dict(
        """
        SELECT ts_utc, weight_total_g, target_date
        FROM health.weight_target
        ORDER BY ts_utc ASC
        """
    )

    target_periods: List[Dict[str, Any]] = []
    raw_targets: List[Dict[str, Any]] = []
    for row in (target_rows or []):
        ts = _as_utc(row.get("ts_utc"))
        wg = row.get("weight_total_g")
        if ts is None or wg is None:
            continue
        td = row.get("target_date")
        raw_targets.append({
            "ts": ts,
            "weight_lb": round(float(wg) * _LB_PER_GRAM, 1),
            "target_date": td.isoformat() if isinstance(td, (date, datetime)) else (str(td) if td else None),
        })

    for idx, tgt in enumerate(raw_targets):
        end_ts = raw_targets[idx + 1]["ts"].isoformat() if idx + 1 < len(raw_targets) else None
        target_periods.append({
            "start_ts_utc": tgt["ts"].isoformat(),
            "end_ts_utc": end_ts,
            "weight_lb": tgt["weight_lb"],
            "target_date": tgt["target_date"],
        })

    if not all_points:
        target_vals = [t["weight_lb"] for t in target_periods]
        y_bounds = (
            {
                "min_lb": round(min(target_vals) - 2.0, 1),
                "max_lb": round(max(target_vals) + 2.0, 1),
            }
            if target_vals
            else None
        )
        return {
            "latest_weight_lb": None,
            "latest_ts_utc": None,
            "delta_7d_lb": None,
            "streak_days": 0,
            "sparkline_7d": [],
            "history_30d": [],
            "target_periods": target_periods,
            "projection": [],
            "y_axis_bounds": y_bounds,
        }

    latest_ts, latest_weight = all_points[-1]
    latest_weight_lb = round(latest_weight, 1)

    cutoff_7d = now - timedelta(days=7)
    cutoff_30d = now - timedelta(days=31)

    sparkline_7d = [
        {"ts_utc": ts.isoformat(), "weight_lb": round(w, 1)}
        for ts, w in all_points
        if ts >= cutoff_7d
    ]
    history_30d = [
        {"ts_utc": ts.isoformat(), "weight_lb": round(w, 1)}
        for ts, w in all_points
        if ts >= cutoff_30d
    ]

    prior_7d = [w for ts, w in all_points if ts <= latest_ts - timedelta(days=7)]
    if prior_7d:
        ref_weight_7d = prior_7d[-1]
        delta_7d_lb: Optional[float] = round(latest_weight - ref_weight_7d, 1)
    elif len(sparkline_7d) >= 2:
        delta_7d_lb = round(latest_weight - sparkline_7d[0]["weight_lb"], 1)
    else:
        delta_7d_lb = None

    weigh_dates = {ts.astimezone(local_tz).date() for ts, _ in all_points}
    if today_local in weigh_dates:
        cursor: Optional[date] = today_local
    elif (today_local - timedelta(days=1)) in weigh_dates:
        cursor = today_local - timedelta(days=1)
    else:
        cursor = None

    streak_days = 0
    while cursor is not None and cursor in weigh_dates:
        streak_days += 1
        cursor -= timedelta(days=1)

    rate_lb_per_day = 0.0
    base_rate, _ = _compute_base_rate(now)
    proj_window_start = now - timedelta(days=28)
    recent_points = [(ts, w) for ts, w in all_points if ts >= proj_window_start]

    computed_from_calories = False
    if base_rate is not None and base_rate > 0:
        span_days = 28.0
        food_rows = sql_to_dict(
            """
            SELECT COALESCE(SUM(kcal), 0) AS total_kcal, COUNT(*) AS entry_count
            FROM food.diary_entries
            WHERE logged_at >= %s AND logged_at <= %s
            """,
            [proj_window_start, now],
        )
        entry_count = int((food_rows[0].get("entry_count") if food_rows else 0) or 0)
        if entry_count > 0:
            act_rows = sql_to_dict(
                """
                SELECT COALESCE(SUM(GREATEST(0, COALESCE(calories, 0) - COALESCE(calories_bmr, 0))), 0) AS total_active_kcal
                FROM activities.activities
                WHERE start_time_utc >= %s AND start_time_utc <= %s
                """,
                [proj_window_start, now],
            )
            intake_kcal = float((food_rows[0].get("total_kcal") if food_rows else 0) or 0)
            active_kcal = float((act_rows[0].get("total_active_kcal") if act_rows else 0) or 0)
            daily_net_kcal = (intake_kcal - (base_rate * span_days + active_kcal)) / span_days
            rate_lb_per_day = daily_net_kcal / _KCAL_PER_LB
            computed_from_calories = True

    if not computed_from_calories and len(recent_points) >= 2:
        earliest_ts, earliest_w = recent_points[0]
        span_days = (latest_ts - earliest_ts).total_seconds() / 86400.0
        if span_days >= 1.0:
            rate_lb_per_day = (latest_weight - earliest_w) / span_days

    rate_lb_per_day = max(
        -_PROJECTION_MAX_LB_PER_DAY,
        min(_PROJECTION_MAX_LB_PER_DAY, rate_lb_per_day),
    )

    latest_local_date = latest_ts.astimezone(local_tz).date()
    gap_to_today_days = (today_local - latest_local_date).days

    projection: List[Dict[str, Any]] = []
    if gap_to_today_days > 0:
        gap_rate_lb_per_day = _compute_gap_daily_rate(all_points, now, local_tz)
        for day in range(gap_to_today_days):
            bridge_ts = latest_ts + timedelta(days=day)
            bridge_lb = max(_PROJECTION_FLOOR_LB, latest_weight + gap_rate_lb_per_day * day)
            projection.append({
                "ts_utc": bridge_ts.isoformat(),
                "weight_lb": round(bridge_lb, 1),
            })
        anchor_weight = max(
            _PROJECTION_FLOOR_LB,
            latest_weight + gap_rate_lb_per_day * gap_to_today_days,
        )
    else:
        anchor_weight = latest_weight

    for day in range(_PROJECTION_HORIZON_DAYS + 1):
        proj_ts = now + timedelta(days=day)
        proj_lb = max(_PROJECTION_FLOOR_LB, anchor_weight + rate_lb_per_day * day)
        projection.append({
            "ts_utc": proj_ts.isoformat(),
            "weight_lb": round(proj_lb, 1),
        })

    all_values: List[float] = (
        [p["weight_lb"] for p in history_30d]
        + [p["weight_lb"] for p in projection]
    )
    for tgt in target_periods:
        if tgt["end_ts_utc"] is None or tgt["end_ts_utc"] >= cutoff_30d.isoformat():
            all_values.append(tgt["weight_lb"])

    if all_values:
        min_v = min(all_values)
        max_v = max(all_values)
        pad = max(2.0, (max_v - min_v) * 0.1)
        y_axis_bounds: Optional[Dict[str, float]] = {
            "min_lb": round(min_v - pad, 1),
            "max_lb": round(max_v + pad, 1),
        }
    else:
        y_axis_bounds = None

    return {
        "latest_weight_lb": latest_weight_lb,
        "latest_ts_utc": latest_ts.isoformat(),
        "delta_7d_lb": delta_7d_lb,
        "streak_days": streak_days,
        "sparkline_7d": sparkline_7d,
        "history_30d": history_30d,
        "target_periods": target_periods,
        "projection": projection,
        "y_axis_bounds": y_axis_bounds,
    }
