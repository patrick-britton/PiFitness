"""FastAPI router for Scrabble Shakeup screenshot parsing and solving."""

from __future__ import annotations

from fastapi import APIRouter, File, HTTPException, Query, UploadFile

from .schemas import ScrabbleSolveRequest, ScrabbleSolveResponse
from .solver import solve_board
from .vision.parse import parse_screenshot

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

    parsed_req = ScrabbleSolveRequest.model_validate({**parsed.to_dict(), "max_results": max_results})
    response = solve_board(parsed_req)
    return response.model_copy(update={"parsed_board": parsed_req})


@router.post("/resolve", response_model=ScrabbleSolveResponse)
async def resolve_board(req: ScrabbleSolveRequest) -> ScrabbleSolveResponse:
    """Re-solve an edited Scrabble Shakeup board, rack, key tile, and rules."""
    response = solve_board(req)
    return response.model_copy(update={"parsed_board": req})
