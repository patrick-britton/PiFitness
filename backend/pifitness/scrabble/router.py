"""FastAPI router for Scrabble Shakeup screenshot parsing and solving."""

from __future__ import annotations

import logging

from fastapi import APIRouter, File, HTTPException, Query, UploadFile

from .schemas import ScrabbleSolveRequest, ScrabbleSolveResponse
from .solver import solve_board
from .vision.parse import parse_screenshot

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/scrabble", tags=["scrabble"])

_MAX_IMAGE_BYTES = 20 * 1024 * 1024


@router.post("/solve", response_model=ScrabbleSolveResponse)
async def solve_screenshot(
    file: UploadFile = File(...),
    max_results: int = Query(default=50, ge=1, le=200),
) -> ScrabbleSolveResponse:
    """Parse a Scrabble Shakeup screenshot and return ranked valid plays."""
    image_bytes = await file.read()
    if not image_bytes:
        raise HTTPException(status_code=400, detail="Uploaded screenshot is empty.")
    if len(image_bytes) > _MAX_IMAGE_BYTES:
        raise HTTPException(status_code=413, detail="Uploaded screenshot exceeds 20 MB limit.")

    try:
        parsed = parse_screenshot(image_bytes)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Could not decode screenshot: {exc}") from exc
    except Exception as exc:
        logger.exception("Scrabble parse_screenshot failed")
        raise HTTPException(
            status_code=500,
            detail=f"[parse_screenshot] {type(exc).__name__}: {exc}",
        ) from exc

    try:
        parsed_req = ScrabbleSolveRequest.model_validate({**parsed.to_dict(), "max_results": max_results})
    except Exception as exc:
        logger.exception("Scrabble parsed_board validation failed")
        raise HTTPException(
            status_code=500,
            detail=f"[validate_parsed_board] {type(exc).__name__}: {exc}",
        ) from exc

    try:
        response = solve_board(parsed_req)
    except Exception as exc:
        logger.exception("Scrabble solve_board failed")
        raise HTTPException(
            status_code=500,
            detail=f"[solve_board] {type(exc).__name__}: {exc}",
        ) from exc

    return response.model_copy(update={"parsed_board": parsed_req})


@router.post("/resolve", response_model=ScrabbleSolveResponse)
async def resolve_board(req: ScrabbleSolveRequest) -> ScrabbleSolveResponse:
    """Re-solve an edited Scrabble Shakeup board, rack, key tile, and rules."""
    try:
        response = solve_board(req)
    except Exception as exc:
        logger.exception("Scrabble resolve_board failed")
        raise HTTPException(
            status_code=500,
            detail=f"[resolve_board] {type(exc).__name__}: {exc}",
        ) from exc
    return response.model_copy(update={"parsed_board": req})
