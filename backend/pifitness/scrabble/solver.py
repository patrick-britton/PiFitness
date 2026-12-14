"""Orthogonal Scrabble Shakeup move generator and scorer."""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Literal

from .dictionary import ScrabbleDictionary, get_dictionary
from .schemas import (
    BoardCellSchema,
    PlacedTileSchema,
    RankedPlay,
    ScrabbleSolveRequest,
    ScrabbleSolveResponse,
    TileSchema,
    WordScoreDetail,
)

_PAD_CELLS = 8
_MAX_TILES_PER_PLAY = 8
_ALL_LETTERS_MASK = (1 << 26) - 1
_FLAT_BONUS_RE = re.compile(r"^(?:\+|BONUS)(\d+)$", re.IGNORECASE)

_STANDARD_VALUES: dict[str, int] = dict(
    zip(
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
        [1, 3, 3, 2, 1, 4, 2, 4, 1, 8, 5, 1, 3, 1, 1, 3, 10, 1, 1, 1, 1, 4, 4, 8, 4, 10],
    )
)


@dataclass(frozen=True)
class _RackTile:
    letter: str | None
    value: int
    is_blank: bool
    from_extra: bool


@dataclass
class _GridCell:
    r: int
    c: int
    playable: bool
    letter: str | None = None
    value: int = 0
    letter_mult: int = 1
    word_mult: int = 1
    flat_bonus: int = 0
    is_key: bool = False


def _parse_premium(premium: str | None) -> tuple[int, int, int]:
    """Return (letter_mult, word_mult, flat_bonus) for a cell premium string."""
    if not premium:
        return 1, 1, 0
    norm = premium.strip().upper()
    if norm == "DL":
        return 2, 1, 0
    if norm == "TL":
        return 3, 1, 0
    if norm == "DW":
        return 1, 2, 0
    if norm == "TW":
        return 1, 3, 0
    match = _FLAT_BONUS_RE.match(norm)
    if match:
        return 1, 1, int(match.group(1))
    return 1, 1, 0


def _tile_value(tile: TileSchema) -> int:
    """Resolve effective point value for a tile."""
    if tile.is_blank:
        return 0
    if tile.value is not None:
        return int(tile.value)
    if tile.letter:
        return _STANDARD_VALUES.get(tile.letter.upper(), 1)
    return 0


def _build_rack(req: ScrabbleSolveRequest) -> list[_RackTile]:
    """Convert rack and optional extra_tile into usable solver tiles."""
    tiles: list[_RackTile] = []
    for item in req.rack:
        letter = item.letter.upper() if item.letter else None
        if letter is None and not item.is_blank:
            continue
        tiles.append(
            _RackTile(
                letter=letter,
                value=_tile_value(item),
                is_blank=item.is_blank,
                from_extra=False,
            )
        )
    if req.extra_tile is not None:
        extra = req.extra_tile
        letter = extra.letter.upper() if extra.letter else None
        if letter is not None or extra.is_blank:
            tiles.append(
                _RackTile(
                    letter=letter,
                    value=_tile_value(extra),
                    is_blank=extra.is_blank,
                    from_extra=True,
                )
            )
    return tiles


def _build_padded_grid(
    req: ScrabbleSolveRequest,
    warnings: list[str],
) -> tuple[list[list[_GridCell]], int, int, int, int, bool]:
    """Build padded 2D grid around the visible board and played tiles.

    Returns (grid, row_offset, col_offset, vis_rows, vis_cols, has_any_tile).
    """
    max_r = max((cell.r for cell in req.cells), default=-1)
    max_c = max((cell.c for cell in req.cells), default=-1)
    vis_rows = max(req.window.get("rows", 0), max_r + 1, 1)
    vis_cols = max(req.window.get("cols", 0), max_c + 1, 1)

    tile_rows = [c.r for c in req.cells if c.state == "tile" and c.tile and c.tile.letter]
    tile_cols = [c.c for c in req.cells if c.state == "tile" and c.tile and c.tile.letter]
    has_any_tile = bool(tile_rows)

    if has_any_tile:
        min_r = min(0, min(tile_rows) - _PAD_CELLS)
        max_pad_r = max(vis_rows - 1, max(tile_rows) + _PAD_CELLS)
        min_c = min(0, min(tile_cols) - _PAD_CELLS)
        max_pad_c = max(vis_cols - 1, max(tile_cols) + _PAD_CELLS)
    else:
        min_r = -_PAD_CELLS
        max_pad_r = vis_rows - 1 + _PAD_CELLS
        min_c = -_PAD_CELLS
        max_pad_c = vis_cols - 1 + _PAD_CELLS

    total_rows = max_pad_r - min_r + 1
    total_cols = max_pad_c - min_c + 1
    grid = [
        [_GridCell(r=min_r + ri, c=min_c + ci, playable=True) for ci in range(total_cols)]
        for ri in range(total_rows)
    ]

    key_pos = tuple(req.key_tile) if req.key_tile is not None else None
    unreadable_board_tiles = 0
    for cell in req.cells:
        ri = cell.r - min_r
        ci = cell.c - min_c
        if not (0 <= ri < total_rows and 0 <= ci < total_cols):
            continue
        gcell = grid[ri][ci]
        if cell.state == "tile":
            if cell.tile and cell.tile.letter:
                gcell.playable = False
                gcell.letter = cell.tile.letter.upper()
                gcell.value = _tile_value(cell.tile)
                gcell.is_key = (key_pos == (cell.r, cell.c)) or cell.tile.key_tile
            else:
                gcell.playable = False
                unreadable_board_tiles += 1
        elif cell.state == "empty":
            l_mult, w_mult, flat = _parse_premium(cell.premium)
            gcell.playable = True
            gcell.letter_mult = l_mult
            gcell.word_mult = w_mult
            gcell.flat_bonus = flat
        else:
            # 'blocked' or 'occluded' squares cannot receive tiles or be crossed.
            gcell.playable = False

    if unreadable_board_tiles:
        warnings.append(
            f"{unreadable_board_tiles} board tile(s) had unreadable letters and were treated as blocked."
        )

    return grid, min_r, min_c, vis_rows, vis_cols, has_any_tile


def _extract_rule_modifiers(
    req: ScrabbleSolveRequest,
    grid: list[list[_GridCell]],
) -> tuple[bool, bool, str | None, int]:
    """Return (key_required, key_missing, key_letter, middle_bonus_points)."""
    key_letter: str | None = None
    key_pos_found = False
    for row in grid:
        for cell in row:
            if cell.is_key and cell.letter:
                key_letter = cell.letter
                key_pos_found = True
                break
        if key_pos_found:
            break

    key_required = key_pos_found
    middle_bonus_points = 0
    for rule in req.rules:
        if rule.id == "KEY_LETTER":
            key_required = True
            if not key_letter and isinstance(rule.params.get("letter"), str):
                key_letter = rule.params["letter"].upper()
        elif rule.id == "MIDDLE_BONUS":
            pts = rule.params.get("points")
            if isinstance(pts, int) and pts > 0:
                middle_bonus_points += pts

    key_missing = key_required and not key_pos_found
    return key_required, key_missing, key_letter, middle_bonus_points


def _compute_cross_checks(
    grid: list[list[_GridCell]],
    dictionary: ScrabbleDictionary,
    rack_letter_mask: int,
) -> tuple[list[list[int]], list[list[tuple[str, str, int, bool]]]]:
    """Compute per-cell vertical cross-check masks and perpendicular word metadata."""
    rows = len(grid)
    cols = len(grid[0])
    masks = [[0] * cols for _ in range(rows)]
    cross_info: list[list[tuple[str, str, int, bool]]] = [
        [("", "", 0, False)] * cols for _ in range(rows)
    ]

    for r in range(rows):
        for c in range(cols):
            cell = grid[r][c]
            if not cell.playable:
                continue

            up_letters: list[str] = []
            up_sum = 0
            up_has_key = False
            rr = r - 1
            while rr >= 0 and grid[rr][c].letter is not None:
                up_letters.append(grid[rr][c].letter or "")
                up_sum += grid[rr][c].value
                up_has_key = up_has_key or grid[rr][c].is_key
                rr -= 1
            up_prefix = "".join(reversed(up_letters))

            down_letters: list[str] = []
            down_sum = 0
            down_has_key = False
            rr = r + 1
            while rr < rows and grid[rr][c].letter is not None:
                down_letters.append(grid[rr][c].letter or "")
                down_sum += grid[rr][c].value
                down_has_key = down_has_key or grid[rr][c].is_key
                rr += 1
            down_suffix = "".join(down_letters)

            if not up_prefix and not down_suffix:
                masks[r][c] = _ALL_LETTERS_MASK
                continue

            valid_mask = 0
            for idx in range(26):
                bit = 1 << idx
                if not (rack_letter_mask & bit):
                    continue
                ch = chr(65 + idx)
                if dictionary.has_word(up_prefix + ch + down_suffix):
                    valid_mask |= bit

            masks[r][c] = valid_mask
            cross_info[r][c] = (
                up_prefix,
                down_suffix,
                up_sum + down_sum,
                up_has_key or down_has_key,
            )

    return masks, cross_info


def _score_candidate(
    grid: list[list[_GridCell]],
    cross_info: list[list[tuple[str, str, int, bool]]],
    row_idx: int,
    start_col: int,
    main_word: str,
    placements_local: list[tuple[int, int, str, _RackTile]],
    direction: Literal["across", "down"],
    key_letter: str | None,
    middle_bonus_points: int,
) -> tuple[int, bool, int, list[WordScoreDetail]]:
    """Score main word + cross words with Shakeup premiums and MIDDLE_BONUS."""
    placed_map = {(r, c): (letter, tile) for r, c, letter, tile in placements_local}
    words_formed: list[WordScoreDetail] = []
    uses_key = False

    main_letter_sum = 0
    main_word_mult = 1
    main_flat_bonus = 0
    for offset, ch in enumerate(main_word):
        c = start_col + offset
        gcell = grid[row_idx][c]
        if (row_idx, c) in placed_map:
            _, rtile = placed_map[(row_idx, c)]
            main_letter_sum += rtile.value * gcell.letter_mult
            main_word_mult *= gcell.word_mult
            main_flat_bonus += gcell.flat_bonus
        else:
            main_letter_sum += gcell.value
            if gcell.is_key:
                uses_key = True

    main_middle = 0
    if (
        middle_bonus_points > 0
        and key_letter
        and main_word[0] != key_letter
        and main_word[-1] != key_letter
    ):
        main_middle = middle_bonus_points

    main_score = main_letter_sum * main_word_mult + main_flat_bonus + main_middle
    main_origin_r = grid[row_idx][start_col].r
    main_origin_c = grid[row_idx][start_col].c
    words_formed.append(
        WordScoreDetail(
            word=main_word,
            score=main_score,
            direction=direction,
            r=main_origin_r,
            c=main_origin_c,
            middle_bonus=main_middle,
        )
    )

    total_score = main_score
    cross_dir: Literal["across", "down"] = "down" if direction == "across" else "across"

    for r, c, ch, rtile in placements_local:
        up_prefix, down_suffix, cross_sum, cross_has_key = cross_info[r][c]
        if not up_prefix and not down_suffix:
            continue
        if cross_has_key:
            uses_key = True
        gcell = grid[r][c]
        cross_word = up_prefix + ch + down_suffix
        c_middle = 0
        if (
            middle_bonus_points > 0
            and key_letter
            and cross_word[0] != key_letter
            and cross_word[-1] != key_letter
        ):
            c_middle = middle_bonus_points
        c_score = (
            (cross_sum + rtile.value * gcell.letter_mult) * gcell.word_mult
            + gcell.flat_bonus
            + c_middle
        )
        total_score += c_score
        start_cross_r = r - len(up_prefix)
        words_formed.append(
            WordScoreDetail(
                word=cross_word,
                score=c_score,
                direction=cross_dir,
                r=grid[start_cross_r][c].r,
                c=grid[start_cross_r][c].c,
                middle_bonus=c_middle,
            )
        )

    bingo_bonus = 50 if len(placements_local) >= 7 else 0
    total_score += bingo_bonus
    return total_score, uses_key, bingo_bonus, words_formed


def _generate_horizontal(
    grid: list[list[_GridCell]],
    dictionary: ScrabbleDictionary,
    rack: list[_RackTile],
    direction: Literal["across", "down"],
    has_any_tile: bool,
    center_rc: tuple[int, int],
    key_required: bool,
    key_letter: str | None,
    middle_bonus_points: int,
) -> list[RankedPlay]:
    """Run Appel-Jacobson horizontal move generation on ``grid``."""
    rows = len(grid)
    cols = len(grid[0])

    has_blank = any(t.is_blank for t in rack)
    rack_letter_mask = _ALL_LETTERS_MASK if has_blank else 0
    if not has_blank:
        for t in rack:
            if t.letter:
                rack_letter_mask |= 1 << (ord(t.letter) - 65)

    cross_masks, cross_info = _compute_cross_checks(grid, dictionary, rack_letter_mask)

    # Group identical rack options to avoid redundant search branches.
    rack_counts: dict[tuple[str | None, int, bool, bool], int] = {}
    for t in rack:
        key = (t.letter, t.value, t.is_blank, t.from_extra)
        rack_counts[key] = rack_counts.get(key, 0) + 1
    rack_types = list(rack_counts.keys())
    counts = [rack_counts[k] for k in rack_types]

    plays: list[RankedPlay] = []
    seen: set[tuple[tuple[int, int, str, bool], ...]] = set()

    def _extend_right(
        r: int,
        c: int,
        anchor_c: int,
        start_c: int,
        word: str,
        placements: list[tuple[int, int, str, _RackTile]],
    ) -> None:
        if c < cols and grid[r][c].letter is not None:
            ch = grid[r][c].letter or ""
            bit = 1 << (ord(ch) - 65)
            if dictionary.children_mask(word) & bit:
                _extend_right(r, c + 1, anchor_c, start_c, word + ch, placements)
            return

        # Reached an empty or blocked/out-of-bounds square: valid stop if past anchor.
        if c > anchor_c and placements and len(word) >= 2 and dictionary.has_word(word):
            score, uses_key, bingo_bonus, words_formed = _score_candidate(
                grid=grid,
                cross_info=cross_info,
                row_idx=r,
                start_col=start_c,
                main_word=word,
                placements_local=placements,
                direction=direction,
                key_letter=key_letter,
                middle_bonus_points=middle_bonus_points,
            )
            if not key_required or uses_key:
                sig = tuple(
                    (grid[pr][pc].r, grid[pr][pc].c, pch, pt.is_blank)
                    for pr, pc, pch, pt in placements
                )
                if sig not in seen:
                    seen.add(sig)
                    placed_schemas = [
                        PlacedTileSchema(
                            r=grid[pr][pc].r,
                            c=grid[pr][pc].c,
                            letter=pch,
                            value=pt.value,
                            is_blank=pt.is_blank,
                            from_extra=pt.from_extra,
                        )
                        for pr, pc, pch, pt in placements
                    ]
                    plays.append(
                        RankedPlay(
                            rank=0,
                            word=word,
                            direction=direction,
                            start_r=grid[r][start_c].r,
                            start_c=grid[r][start_c].c,
                            score=score,
                            tiles_used=len(placements),
                            uses_key_tile=uses_key,
                            bingo_bonus=bingo_bonus,
                            placements=placed_schemas,
                            words_formed=words_formed,
                        )
                    )

        if c >= cols or not grid[r][c].playable or len(placements) >= _MAX_TILES_PER_PLAY:
            return

        allowed = dictionary.children_mask(word) & cross_masks[r][c]
        if not allowed:
            return

        for idx, (t_letter, t_val, t_blank, t_extra) in enumerate(rack_types):
            if counts[idx] <= 0:
                continue
            rtile = _RackTile(t_letter, t_val, t_blank, t_extra)
            if not t_blank:
                assert t_letter is not None
                bit = 1 << (ord(t_letter) - 65)
                if not (allowed & bit):
                    continue
                counts[idx] -= 1
                placements.append((r, c, t_letter, rtile))
                _extend_right(r, c + 1, anchor_c, start_c, word + t_letter, placements)
                placements.pop()
                counts[idx] += 1
            else:
                counts[idx] -= 1
                for lidx in range(26):
                    if not (allowed & (1 << lidx)):
                        continue
                    ch = chr(65 + lidx)
                    placements.append((r, c, ch, rtile))
                    _extend_right(r, c + 1, anchor_c, start_c, word + ch, placements)
                    placements.pop()
                counts[idx] += 1

    def _build_from_start(
        r: int,
        c: int,
        anchor_c: int,
        start_c: int,
        word: str,
        placements: list[tuple[int, int, str, _RackTile]],
    ) -> None:
        if c == anchor_c:
            _extend_right(r, anchor_c, anchor_c, start_c, word, placements)
            return
        if len(placements) >= _MAX_TILES_PER_PLAY:
            return
        allowed = dictionary.children_mask(word) & cross_masks[r][c]
        if not allowed:
            return
        for idx, (t_letter, t_val, t_blank, t_extra) in enumerate(rack_types):
            if counts[idx] <= 0:
                continue
            rtile = _RackTile(t_letter, t_val, t_blank, t_extra)
            if not t_blank:
                assert t_letter is not None
                bit = 1 << (ord(t_letter) - 65)
                if not (allowed & bit):
                    continue
                counts[idx] -= 1
                placements.append((r, c, t_letter, rtile))
                _build_from_start(r, c + 1, anchor_c, start_c, word + t_letter, placements)
                placements.pop()
                counts[idx] += 1
            else:
                counts[idx] -= 1
                for lidx in range(26):
                    if not (allowed & (1 << lidx)):
                        continue
                    ch = chr(65 + lidx)
                    placements.append((r, c, ch, rtile))
                    _build_from_start(r, c + 1, anchor_c, start_c, word + ch, placements)
                    placements.pop()
                counts[idx] += 1

    # Identify anchors row by row.
    for r in range(rows):
        anchors: list[bool] = [False] * cols
        for c in range(cols):
            if not grid[r][c].playable:
                continue
            if not has_any_tile:
                if (r, c) == center_rc:
                    anchors[c] = True
            else:
                adj = (
                    (r > 0 and grid[r - 1][c].letter is not None)
                    or (r + 1 < rows and grid[r + 1][c].letter is not None)
                    or (c > 0 and grid[r][c - 1].letter is not None)
                    or (c + 1 < cols and grid[r][c + 1].letter is not None)
                )
                if adj:
                    anchors[c] = True

        last_anchor_or_blocked = -1
        for c in range(cols):
            if not grid[r][c].playable and grid[r][c].letter is None:
                last_anchor_or_blocked = c
                continue
            if not anchors[c]:
                continue

            if c > 0 and grid[r][c - 1].letter is not None:
                # Existing tile(s) immediately to the left form a fixed prefix.
                lc = c - 1
                prefix_chars: list[str] = []
                while lc >= 0 and grid[lc if False else r][lc].letter is not None:
                    prefix_chars.append(grid[r][lc].letter or "")
                    lc -= 1
                prefix = "".join(reversed(prefix_chars))
                if dictionary.has_prefix(prefix):
                    _extend_right(r, c, c, lc + 1, prefix, [])
            else:
                # Empty non-anchor playable cells immediately to the left.
                max_left = min(c - last_anchor_or_blocked - 1, _MAX_TILES_PER_PLAY - 1, len(rack))
                _extend_right(r, c, c, c, "", [])
                for left_len in range(1, max_left + 1):
                    start_c = c - left_len
                    _build_from_start(r, start_c, c, start_c, "", [])

            last_anchor_or_blocked = c

    return plays


def _transpose_grid(grid: list[list[_GridCell]]) -> list[list[_GridCell]]:
    """Return transposed grid preserving original (r, c) coordinates on each cell."""
    rows = len(grid)
    cols = len(grid[0])
    return [[grid[r][c] for r in range(rows)] for c in range(cols)]


def solve_board(req: ScrabbleSolveRequest) -> ScrabbleSolveResponse:
    """Generate and rank all legal Scrabble Shakeup plays for the given board state."""
    warnings = list(req.warnings)
    dictionary = get_dictionary()
    grid, min_r, min_c, vis_rows, vis_cols, has_any_tile = _build_padded_grid(req, warnings)
    key_required, key_missing, key_letter, middle_bonus_points = _extract_rule_modifiers(req, grid)

    if key_missing:
        warnings.append("Key tile is required for this round; select the rainbow key tile on the board to solve.")
        return ScrabbleSolveResponse(
            plays=[],
            key_tile_required=True,
            key_tile_missing=True,
            board_rows=vis_rows,
            board_cols=vis_cols,
            padding=_PAD_CELLS,
            warnings=warnings,
        )

    rack = _build_rack(req)
    if not rack:
        warnings.append("No playable rack tiles found.")
        return ScrabbleSolveResponse(
            plays=[],
            key_tile_required=key_required,
            key_tile_missing=False,
            board_rows=vis_rows,
            board_cols=vis_cols,
            padding=_PAD_CELLS,
            warnings=warnings,
        )

    center_rc = ((vis_rows // 2) - min_r, (vis_cols // 2) - min_c)
    across_plays = _generate_horizontal(
        grid=grid,
        dictionary=dictionary,
        rack=rack,
        direction="across",
        has_any_tile=has_any_tile,
        center_rc=center_rc,
        key_required=key_required,
        key_letter=key_letter,
        middle_bonus_points=middle_bonus_points,
    )

    t_grid = _transpose_grid(grid)
    down_plays = _generate_horizontal(
        grid=t_grid,
        dictionary=dictionary,
        rack=rack,
        direction="down",
        has_any_tile=has_any_tile,
        center_rc=(center_rc[1], center_rc[0]),
        key_required=key_required,
        key_letter=key_letter,
        middle_bonus_points=middle_bonus_points,
    )

    all_plays = across_plays + down_plays
    all_plays.sort(key=lambda p: (-p.score, -p.tiles_used, p.word))
    ranked = [
        play.model_copy(update={"rank": idx + 1})
        for idx, play in enumerate(all_plays[: req.max_results])
    ]

    return ScrabbleSolveResponse(
        plays=ranked,
        key_tile_required=key_required,
        key_tile_missing=False,
        board_rows=vis_rows,
        board_cols=vis_cols,
        padding=_PAD_CELLS,
        warnings=warnings,
    )
