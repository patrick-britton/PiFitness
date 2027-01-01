"""
Health API Endpoints
====================

FastAPI endpoints for health metrics (heart rate, sleep, weight, etc.).
"""

import io
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import APIRouter, File, Form, HTTPException, UploadFile
from PIL import ExifTags, Image

from pifitness.core.files import body_photo_path
from pifitness.health.queries import (
    add_body_dimensions,
    add_photo_metadata,
    add_training_cycle,
    add_weight_target,
    get_calorie_deficit_24h,
    get_heart_rate_timeseries,
    get_sleep_data,
    get_weight_summary,
    get_weight_targets,
    get_weight_viz_data,
)
from pifitness.health.schemas import (
    BodyDimensionsRequest,
    PhotoUploadResponse,
    TrainingCycleRequest,
    WeightTargetRequest,
)

router = APIRouter(prefix="/api/health", tags=["health"])


@router.get("/weight-targets")
async def get_weight_targets_endpoint():
    """
    Get weight targets.

    Returns:
        List of weight target records
    """
    try:
        targets = get_weight_targets()
        return {"data": targets, "count": len(targets)}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch weight targets: {str(e)}",
        )


@router.get("/heartrate")
async def get_heart_rate_timeseries_endpoint(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    limit: Optional[int] = 1000,
):
    """
    Get heart rate time series data.

    Args:
        start_date: Filter by start date (inclusive)
        end_date: Filter by end date (inclusive)
        limit: Maximum number of data points to return

    Returns:
        List of heart rate data points from health.heartrate_raw
    """
    try:
        data = get_heart_rate_timeseries(
            start_date=start_date,
            end_date=end_date,
            limit=limit or 1000,
        )
        return {"data": data, "count": len(data)}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch heart rate data: {str(e)}",
        )


@router.get("/sleep")
async def get_sleep_data_endpoint(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
):
    """
    Get sleep data.

    Args:
        start_date: Filter by sleep end date (inclusive)
        end_date: Filter by sleep end date (inclusive)

    Returns:
        List of sleep records from health.sleep_totals
    """
    try:
        data = get_sleep_data(
            start_date=start_date,
            end_date=end_date,
        )
        return {"data": data, "count": len(data)}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch sleep data: {str(e)}",
        )


@router.get("/calorie-deficit")
async def get_calorie_deficit_endpoint():
    """
    Get rolling 24-hour active calorie deficit series and base burn rate.

    Returns:
        Dict with current_deficit_kcal, base_rate_kcal_per_day,
        base_rate_source, series, and events.
    """
    try:
        return get_calorie_deficit_24h()
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch calorie deficit data: {str(e)}",
        )


@router.get("/weight-summary")
async def get_weight_summary_endpoint():
    """
    Get homepage Weight tile summary, 30-day history, step-function target
    periods, and target-independent forward projection.
    """
    try:
        return get_weight_summary()
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch weight summary: {str(e)}",
        )


def _json_safe_exif_value(value: Any) -> Any:
    """Convert a Pillow EXIF tag value into a JSON-safe value, dropping bytes."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return None
    if isinstance(value, (bool, int, float, str)) or value is None:
        return value
    if hasattr(value, "numerator") and hasattr(value, "denominator"):
        try:
            return float(value)
        except (ZeroDivisionError, ValueError, TypeError):
            return str(value)
    if isinstance(value, (tuple, list)):
        items = [_json_safe_exif_value(v) for v in value]
        return [v for v in items if v is not None]
    if isinstance(value, dict):
        cleaned: Dict[str, Any] = {}
        for k, v in value.items():
            if str(k) == "GPSInfo":
                continue
            safe_v = _json_safe_exif_value(v)
            if safe_v is not None:
                cleaned[str(k)] = safe_v
        return cleaned
    return str(value)


def _extract_photo_metadata(
    raw_bytes: bytes,
    original_filename: str,
) -> tuple[Dict[str, Any], Optional[datetime]]:
    """Extract image dimensions, non-GPS/non-binary EXIF tags, and capture timestamp."""
    metadata: Dict[str, Any] = {
        "size_bytes": len(raw_bytes),
        "original_filename": original_filename,
    }
    captured_dt: Optional[datetime] = None

    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            metadata["format"] = img.format
            metadata["mode"] = img.mode
            metadata["width"] = img.width
            metadata["height"] = img.height

            exif = img.getexif()
            exif_dict: Dict[str, Any] = {}
            raw_datetime_str: Optional[str] = None

            for tag_id, value in exif.items():
                tag_name = ExifTags.TAGS.get(tag_id, str(tag_id))
                if tag_name == "GPSInfo" or tag_id == 34853:
                    continue
                if isinstance(value, (bytes, bytearray, memoryview)):
                    continue
                safe_value = _json_safe_exif_value(value)
                if safe_value is None:
                    continue
                exif_dict[str(tag_name)] = safe_value
                if tag_name == "DateTime" and isinstance(safe_value, str):
                    raw_datetime_str = safe_value

            if exif_dict:
                metadata["exif"] = exif_dict

            if raw_datetime_str:
                try:
                    captured_dt = datetime.strptime(
                        raw_datetime_str.strip(), "%Y:%m:%d %H:%M:%S"
                    ).replace(tzinfo=timezone.utc)
                except ValueError:
                    captured_dt = None
    except Exception:
        pass

    return metadata, captured_dt


@router.post("/photos", response_model=PhotoUploadResponse)
async def upload_body_photo_endpoint(
    photo_type: str = Form(...),
    file: UploadFile = File(...),
):
    """
    Upload a single body progress photo ('front' or 'side'), save it to
    LOCAL_STORAGE_PATH/body_photos, and record sanitized metadata.
    """
    normalized_type = photo_type.strip().lower()
    if normalized_type not in ("front", "side"):
        raise HTTPException(
            status_code=400,
            detail="photo_type must be 'front' or 'side'.",
        )

    raw_bytes = await file.read()
    if not raw_bytes:
        raise HTTPException(status_code=400, detail="Uploaded photo file is empty.")

    original_filename = file.filename or f"{normalized_type}.jpg"
    raw_ext = Path(original_filename).suffix.lower().lstrip(".")
    ext = raw_ext if raw_ext and raw_ext.isalnum() else "jpg"

    metadata_json, exif_dt = _extract_photo_metadata(raw_bytes, original_filename)
    captured_at_utc = exif_dt if exif_dt is not None else datetime.now(timezone.utc)

    photo_dir = body_photo_path()
    file_name = f"{normalized_type}_{captured_at_utc.strftime('%Y%m%d_%H%M%S_%f')}.{ext}"
    while (photo_dir / file_name).exists():
        captured_at_utc += timedelta(microseconds=1)
        file_name = f"{normalized_type}_{captured_at_utc.strftime('%Y%m%d_%H%M%S_%f')}.{ext}"

    try:
        (photo_dir / file_name).write_bytes(raw_bytes)
        add_photo_metadata(
            photo_type=normalized_type,
            file_name=file_name,
            captured_at_utc=captured_at_utc,
            metadata_json=metadata_json,
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save body photo: {str(e)}",
        )

    return PhotoUploadResponse(
        photo_type=normalized_type,
        file_name=file_name,
        captured_at_utc=captured_at_utc.isoformat(),
        metadata_json=metadata_json,
    )


@router.post("/dimensions")
async def add_body_dimensions_endpoint(payload: BodyDimensionsRequest):
    """Record body dimension measurements in centimeters."""
    try:
        result = add_body_dimensions(
            butt_cm=payload.butt_cm,
            waist_cm=payload.waist_cm,
            stomach_cm=payload.stomach_cm,
            chest_cm=payload.chest_cm,
            neck_cm=None,
        )
        return {"status": "ok", "result": result}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save body dimensions: {str(e)}",
        )


@router.post("/weight-targets")
async def add_weight_target_endpoint(payload: WeightTargetRequest):
    """Record a weight target (lb) and optional attainment date."""
    try:
        effective_date = date.today().isoformat()
        result = add_weight_target(
            date=effective_date,
            weight_lb=payload.weight_lb,
            target_date=payload.target_date,
        )
        return {"status": "ok", "result": result}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save weight target: {str(e)}",
        )


@router.post("/training-cycles")
async def add_training_cycle_endpoint(payload: TrainingCycleRequest):
    """Record a training cycle start date and optional name."""
    try:
        result = add_training_cycle(
            cycle_start_date=payload.cycle_start_date,
            cycle_name=payload.cycle_name,
        )
        return {"status": "ok", "result": result}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save training cycle: {str(e)}",
        )