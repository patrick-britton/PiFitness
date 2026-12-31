"""
Health Query Functions
======================

Database query functions extracted from frontend_functions/health_module.py.
These functions return plain Python data structures with no Streamlit dependencies.
"""

from typing import List, Dict, Any, Optional, Union, Sequence
from datetime import datetime, date, timedelta, timezone
from pifitness.core.db import qec, sql_to_dict
from pifitness.health.schemas import HeartRate, SleepData

def get_weight_targets() -> Sequence[Dict[str, Any]]:
    """
    Retrieve weight targets from the database.

    Returns:
        List[Dict[str, Any]]: List of weight target records with ts_utc and weight_lb fields.
        Each record contains the timestamp and weight in pounds.
    """
    tgt_sql = '''
    SELECT ts_utc, round(weight_total_g*0.00220462,1) as weight_lb
    FROM health.weight_target
    ORDER BY ts_utc DESC
    '''
    result = sql_to_dict(tgt_sql)
    return result if result else []

def add_weight_target(date: str, weight_lb: float) -> Union[str, List[str]]:
    """
    Add a new weight target to the database.

    Args:
        date (str): Date string in format 'YYYY-MM-DD'
        weight_lb (float): Weight in pounds

    Returns:
        Union[str, List[str]]: Result message from the database operation
    """
    # Convert pounds to grams for database storage
    weight_g = int(round(weight_lb / 0.00220462, 0))

    sql = '''
    INSERT INTO health.weight_target (ts_utc, weight_total_g)
    VALUES (%s::TIMESTAMPTZ, %s)
    ON CONFLICT (ts_utc) DO UPDATE SET
    weight_total_g = EXCLUDED.weight_total_g
    '''
    result = qec(sql, [date, weight_g])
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

def add_photo_metadata(photo_type: str, file_name: str) -> Union[str, List[str]]:
    """
    Add photo metadata to the database.

    Args:
        photo_type (str): Type of photo ('front' or 'side')
        file_name (str): Name of the photo file

    Returns:
        Union[str, List[str]]: Result message from the database operation
    """
    ins_sql = '''
    INSERT INTO health.photo_metadata (photo_type, file_name)
    VALUES (%s, %s)
    '''
    result = qec(ins_sql, [photo_type, file_name])
    return result if result else "Success"

def add_body_dimensions(
    butt_cm: float,
    waist_cm: float,
    stomach_cm: float,
    chest_cm: float,
    neck_cm: float
) -> Union[str, List[str]]:
    """
    Add body dimension measurements to the database.

    Args:
        butt_cm (float): Butt circumference in centimeters
        waist_cm (float): Waist circumference in centimeters
        stomach_cm (float): Stomach circumference in centimeters
        chest_cm (float): Chest circumference in centimeters
        neck_cm (float): Neck circumference in centimeters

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
