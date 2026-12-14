"""Pydantic request and response schemas for the Scrabble Shakeup solver."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class TileSchema(BaseModel):
    """A tile on the board, in the rack, or in the extra bonus slot."""

    letter: str | None = None
    value: int | None = None
    is_blank: bool = False
    ink: str = "dark"
    value_boosted: bool = False
    round_only: bool = False
    key_tile: bool = False
    needs_review: bool = False
    reasons: list[str] = Field(default_factory=list)
    alts: list[str] = Field(default_factory=list)
    letter_score: float = 0.0


class BoardCellSchema(BaseModel):
    """A single cell in the visible Scrabble board window."""

    r: int
    c: int
    state: str
    tile: TileSchema | None = None
    premium: str | None = None
    reason: str | None = None


class RuleSchema(BaseModel):
    """A structured round modifier parsed from the Shakeup banner."""

    id: str
    title: str = ""
    text: str = ""
    params: dict[str, Any] = Field(default_factory=dict)
    note: str = ""
    affects_play: bool = False
    affects_score: bool = False


class ScrabbleSolveRequest(BaseModel):
    """Input board, rack, key tile, and round rules for move generation."""

    window: dict[str, int] = Field(default_factory=dict)
    cells: list[BoardCellSchema] = Field(default_factory=list)
    rack: list[TileSchema] = Field(default_factory=list)
    extra_tile: TileSchema | None = None
    key_tile: tuple[int, int] | None = None
    rules: list[RuleSchema] = Field(default_factory=list)
    ui: dict[str, Any] = Field(default_factory=dict)
    warnings: list[str] = Field(default_factory=list)
    max_results: int = Field(default=50, ge=1, le=200)


class PlacedTileSchema(BaseModel):
    """A single tile placement in a candidate play."""

    r: int
    c: int
    letter: str
    value: int
    is_blank: bool = False
    from_extra: bool = False


class WordScoreDetail(BaseModel):
    """Breakdown for one word formed (main or cross-word) in a play."""

    word: str
    score: int
    direction: Literal["across", "down"]
    r: int
    c: int
    middle_bonus: int = 0


class RankedPlay(BaseModel):
    """A valid, scored Scrabble play ranked by total points."""

    rank: int
    word: str
    direction: Literal["across", "down"]
    start_r: int
    start_c: int
    score: int
    tiles_used: int
    uses_key_tile: bool = False
    bingo_bonus: int = 0
    placements: list[PlacedTileSchema] = Field(default_factory=list)
    words_formed: list[WordScoreDetail] = Field(default_factory=list)


class ScrabbleSolveResponse(BaseModel):
    """Solver output with ranked plays and key-tile gating metadata."""

    plays: list[RankedPlay] = Field(default_factory=list)
    key_tile_required: bool = False
    key_tile_missing: bool = False
    board_rows: int
    board_cols: int
    padding: int = 8
    warnings: list[str] = Field(default_factory=list)
    parsed_board: ScrabbleSolveRequest | None = None
