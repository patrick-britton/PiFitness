-- Additive migration: update activities.vw_activity_training_status to carry
-- forward the latest valid resting heart rate row from health.vw_heart_rates
-- on or before each activity's start date, using a materialized CTE to avoid
-- re-evaluating the 7-day rolling percentile view per activity row.
--
-- migrate:up

CREATE OR REPLACE VIEW activities.vw_activity_training_status AS
WITH hr_daily AS MATERIALIZED (
    SELECT hr_date,
        resting_hr_asleep,
        resting_hr_awake
    FROM health.vw_heart_rates
    WHERE resting_hr_asleep IS NOT NULL
       OR resting_hr_awake IS NOT NULL
)
SELECT a.activity_id,
    ts.vo2_max_value,
    ts.altitude_acclimation_m,
    ts.heat_acclimation_pct,
    ts.training_load_acute,
    ts.training_load_pct,
    ts.training_readiness,
    ts.training_load_mid,
    ts.training_load_max,
    ts.training_load_min,
    hr.resting_hr_asleep,
    hr.resting_hr_awake,
    st.sleep_duration_s,
    st.sleep_score,
    st.light_sleep_s,
    st.deep_sleep_s,
    st.awake_sleep_s,
    st.rem_sleep_s,
    EXTRACT(epoch FROM a.start_time_utc - st.sleep_end_utc) AS awake_s_before_activity,
    a.start_time_utc,
    st.sleep_end_utc,
    st.sleep_end_date,
    a.start_time_utc::date AS activity_start_date
FROM activities.activities a
    LEFT JOIN LATERAL (
        SELECT d.resting_hr_asleep,
            d.resting_hr_awake
        FROM hr_daily d
        WHERE d.hr_date <= a.start_time_utc::date
        ORDER BY d.hr_date DESC
        LIMIT 1
    ) hr ON true
    LEFT JOIN LATERAL (
        SELECT sleep_totals.sleep_end_date,
            sleep_totals.sleep_start_utc,
            sleep_totals.sleep_end_utc,
            sleep_totals.sleep_score,
            sleep_totals.heartrate_bpm,
            sleep_totals.spo2,
            sleep_totals.breaths_per_min,
            sleep_totals.hrv_value,
            sleep_totals.sleep_duration_s,
            sleep_totals.rem_sleep_s,
            sleep_totals.light_sleep_s,
            sleep_totals.awake_sleep_s,
            sleep_totals.deep_sleep_s,
            sleep_totals.score_label
        FROM health.sleep_totals
        WHERE sleep_totals.sleep_end_utc < a.start_time_utc
        ORDER BY sleep_totals.sleep_end_utc DESC
        LIMIT 1
    ) st ON true
    LEFT JOIN LATERAL (
        SELECT training_status_raw.ts_utc,
            training_status_raw.vo2_max_value,
            training_status_raw.altitude_acclimation_m,
            training_status_raw.heat_acclimation_pct,
            training_status_raw.training_load_acute,
            training_status_raw.training_load_min,
            training_status_raw.training_load_max,
            (training_status_raw.training_load_max + training_status_raw.training_load_min) / 2.0 AS training_load_mid,
            round((training_status_raw.training_load_min - training_status_raw.training_load_acute) / training_status_raw.training_load_min, 3) AS training_readiness,
            round(training_status_raw.training_load_acute / training_status_raw.training_load_max, 3) AS training_load_pct
        FROM health.training_status_raw
        WHERE training_status_raw.ts_utc < a.start_time_utc
        ORDER BY training_status_raw.ts_utc DESC
        LIMIT 1
    ) ts ON true;

COMMENT ON VIEW activities.vw_activity_training_status IS 'Per-activity training status, sleep, and resting heart rate context. Resting HR is carried forward from the latest valid health.vw_heart_rates row on or before the activity start date (UTC), computed via a materialized CTE to evaluate the 7-day rolling percentile once per query.';

-- migrate:down

CREATE OR REPLACE VIEW activities.vw_activity_training_status AS
SELECT a.activity_id,
    ts.vo2_max_value,
    ts.altitude_acclimation_m,
    ts.heat_acclimation_pct,
    ts.training_load_acute,
    ts.training_load_pct,
    ts.training_readiness,
    ts.training_load_mid,
    ts.training_load_max,
    ts.training_load_min,
    hr.resting_hr_asleep,
    hr.resting_hr_awake,
    st.sleep_duration_s,
    st.sleep_score,
    st.light_sleep_s,
    st.deep_sleep_s,
    st.awake_sleep_s,
    st.rem_sleep_s,
    EXTRACT(epoch FROM a.start_time_utc - st.sleep_end_utc) AS awake_s_before_activity,
    a.start_time_utc,
    st.sleep_end_utc,
    st.sleep_end_date,
    a.start_time_utc::date AS activity_start_date
FROM activities.activities a
    LEFT JOIN health.vw_heart_rates hr ON a.start_time_utc::date = (hr.hr_date - '1 day'::interval)
    LEFT JOIN LATERAL (
        SELECT sleep_totals.sleep_end_date,
            sleep_totals.sleep_start_utc,
            sleep_totals.sleep_end_utc,
            sleep_totals.sleep_score,
            sleep_totals.heartrate_bpm,
            sleep_totals.spo2,
            sleep_totals.breaths_per_min,
            sleep_totals.hrv_value,
            sleep_totals.sleep_duration_s,
            sleep_totals.rem_sleep_s,
            sleep_totals.light_sleep_s,
            sleep_totals.awake_sleep_s,
            sleep_totals.deep_sleep_s,
            sleep_totals.score_label
        FROM health.sleep_totals
        WHERE sleep_totals.sleep_end_utc < a.start_time_utc
        ORDER BY sleep_totals.sleep_end_utc DESC
        LIMIT 1
    ) st ON true
    LEFT JOIN LATERAL (
        SELECT training_status_raw.ts_utc,
            training_status_raw.vo2_max_value,
            training_status_raw.altitude_acclimation_m,
            training_status_raw.heat_acclimation_pct,
            training_status_raw.training_load_acute,
            training_status_raw.training_load_min,
            training_status_raw.training_load_max,
            (training_status_raw.training_load_max + training_status_raw.training_load_min) / 2.0 AS training_load_mid,
            round((training_status_raw.training_load_min - training_status_raw.training_load_acute) / training_status_raw.training_load_min, 3) AS training_readiness,
            round(training_status_raw.training_load_acute / training_status_raw.training_load_max, 3) AS training_load_pct
        FROM health.training_status_raw
        WHERE training_status_raw.ts_utc < a.start_time_utc
        ORDER BY training_status_raw.ts_utc DESC
        LIMIT 1
    ) ts ON true;

COMMENT ON VIEW activities.vw_activity_training_status IS NULL;
