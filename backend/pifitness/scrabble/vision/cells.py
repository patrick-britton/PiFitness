"""Per-cell occupancy: empty / tile / blocked / occluded  (+ rainbow 'key tile' ring).

Tiles come in many skins (wood, bronze, plaid, watermelon, ice-cream, Delft china, black
studs, ...), so instead of colour-matching skins we use what every tile has in common:
its letter is near-black ink (or white ink on a dark skin) - something an empty board
square (pastel / blue, grey label text) never contains.
"""
from __future__ import annotations
from dataclasses import dataclass, field
import cv2
import numpy as np
from .grid import Grid
from .colors import boardlike_mask as _boardlike_mask
from .glyphs import crop_tile, tile_polarity


@dataclass
class Cell:
    r: int
    c: int
    box: tuple                      # float (x1,y1,x2,y2) in image px
    visible: float                  # fraction of the cell not covered by UI / off-screen
    state: str = "empty"            # 'empty' | 'tile' | 'blocked' | 'occluded'
    ink: str | None = None          # tiles: 'dark' (black letter) | 'light' (white letter on dark skin)
    rainbow: bool = False           # tile has the rainbow key-tile ring
    extra: dict = field(default_factory=dict)


def _norm_origin(x0, pitch):
    """Index 0 is the first cell that shows at least ~10% on screen, so a cell that is
    cut off at the top/left edge is reported (as 'offscreen') instead of silently dropped."""
    while x0 > 0.10 * pitch:
        x0 -= pitch
    return x0


# hue sectors of the rainbow ring (OpenCV hue 0-179); blue starts above the board's own blue (H<=110)
_SECTORS = [(0, 6), (7, 38), (39, 85), (95, 125), (126, 168), (169, 179)]   # 1 yellow, 2 green, 3 blue, 4 purple


def rainbow_score(hsv: np.ndarray, box) -> float:
    """Strength (0 = not a key tile) of the rainbow ring around a tile: yellow, green, blue AND purple
    all present on the saturated ring, which must run along all four sides of the tile."""
    h, w = hsv.shape[:2]
    x1, y1, x2, y2 = box
    pw, ph = x2 - x1, y2 - y1
    s = pw / 112.7
    ox1, oy1, ox2, oy2 = int(max(0, x1 - .10 * pw)), int(max(0, y1 - .10 * ph)), int(min(w, x2 + .10 * pw)), int(min(h, y2 + .10 * ph))
    ix1, iy1, ix2, iy2 = int(x1 + .03 * pw), int(y1 + .03 * ph), int(x2 - .03 * pw), int(y2 - .03 * ph)
    m = np.zeros((h, w), bool)
    m[oy1:oy2, ox1:ox2] = True
    m[max(0, iy1):max(0, iy2), max(0, ix1):max(0, ix2)] = False
    H, S, V = hsv[..., 0], hsv[..., 1], hsv[..., 2]
    sat = m & (S >= 140) & (V >= 140) & ~_boardlike_mask(hsv)      # board's own blue is excluded
    counts = [int((sat & (H >= lo) & (H <= hi)).sum()) for lo, hi in _SECTORS]
    yellow, green, blue, purple = counts[1], counts[2], counts[3], counts[4]
    if yellow < 45 * s * s or green < 45 * s * s or purple < 45 * s * s or blue < 20 * s * s:
        return 0.0
    sides = [sat[oy1:int(y1 + .03 * ph), ox1:ox2], sat[int(y2 - .03 * ph):oy2, ox1:ox2],
             sat[oy1:oy2, ox1:int(x1 + .03 * pw)], sat[oy1:oy2, int(x2 - .03 * pw):ox2]]
    if any(sd.size == 0 or int(sd.sum()) < int(60 * s) for sd in sides):
        return 0.0
    return float(min(yellow, green, purple, 3 * blue))


def _has_letter_blob(strong_flat, ok, hh, ww, cell_h) -> bool:
    """Strong-contrast evidence must contain a compact letter-sized blob that does not touch the
    edge of the visible area.  Edges / shadows of game UI produce long strokes that do touch it."""
    full = np.zeros((hh, ww), np.uint8)
    full[ok] = strong_flat.astype(np.uint8)
    unknown = (~ok).astype(np.uint8)
    border = cv2.dilate(unknown, np.ones((7, 7), np.uint8)) > 0
    border[0, :] = border[-1, :] = True
    border[:, 0] = border[:, -1] = True
    n, lab, stats, _ = cv2.connectedComponentsWithStats(full, connectivity=8)
    for i in range(1, n):
        x, y, w, h, a = stats[i]
        if h >= 0.18 * cell_h and a >= 0.004 * cell_h * cell_h and not border[lab == i].any():
            return True
    return False


def glyph_hidden_fraction(box, uimask) -> float:
    """Fraction of the tile's letter zone / value zone that is covered by game UI or off-screen
    (worst of the two).  A tile whose top edge is under the banner but whose letter and value are
    clear is still perfectly readable."""
    h, w = uimask.shape
    x1, y1, x2, y2 = box
    pw, ph = x2 - x1, y2 - y1
    worst = 0.0
    for (zx1, zx2, zy1, zy2) in ((.28, .72, .26, .66), (.60, .88, .62, .96)):
        ax1, ax2 = x1 + zx1 * pw, x1 + zx2 * pw
        ay1, ay2 = y1 + zy1 * ph, y1 + zy2 * ph
        total = max(1e-6, (ax2 - ax1) * (ay2 - ay1))
        cx1, cx2, cy1, cy2 = int(round(max(0, ax1))), int(round(min(w, ax2))), int(round(max(0, ay1))), int(round(min(h, ay2)))
        in_img = max(0.0, min(w, ax2) - max(0, ax1)) * max(0.0, min(h, ay2) - max(0, ay1))
        off_frac = 1.0 - in_img / total                       # off-screen part of the zone
        masked = 0.0
        if cx2 > cx1 and cy2 > cy1:
            masked = float(uimask[cy1:cy2, cx1:cx2].mean())   # covered part of the on-screen zone
        hidden = off_frac + (in_img / total) * masked
        worst = max(worst, hidden)
    return worst


def _is_blocked(hsv, box, ok_mask) -> bool:
    """The grey 'no entry' square: slate-grey ring (V~135, S~65) with a white symbol inside."""
    x1, y1, x2, y2 = [int(v) for v in box]
    pw, ph = x2 - x1, y2 - y1
    h, w = hsv.shape[:2]
    if x1 < 0 or y1 < 0 or x2 > w or y2 > h:
        return False
    ring = np.zeros((h, w), bool)
    ring[y1 + int(.07 * ph):y2 - int(.07 * ph), x1 + int(.07 * pw):x2 - int(.07 * pw)] = True
    ring[y1 + int(.25 * ph):y2 - int(.25 * ph), x1 + int(.25 * pw):x2 - int(.25 * pw)] = False
    ring &= ok_mask
    if ring.sum() < 200:
        return False
    H, S, V = (np.median(hsv[..., i][ring]) for i in range(3))
    cen = hsv[y1 + int(.25 * ph):y2 - int(.25 * ph), x1 + int(.25 * pw):x2 - int(.25 * pw)]
    white = float(((cen[..., 2] >= 225) & (cen[..., 1] <= 45)).mean())
    return 96 <= H <= 108 and 40 <= S <= 90 and 110 <= V <= 165 and white >= 0.25


def build_cells(img_bgr: np.ndarray, grid: Grid, uimask: np.ndarray, min_visible=0.40,
                ink_thresh=0.025):
    h, w = img_bgr.shape[:2]
    grid.x0 = _norm_origin(grid.x0, grid.pitch_x)
    grid.y0 = _norm_origin(grid.y0, grid.pitch_y)
    hsv = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2HSV)
    V = hsv[..., 2]
    Lstar = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2Lab)[..., 0].astype(np.float32) * (100.0 / 255.0)
    boardlike = _boardlike_mask(hsv)
    cells = []
    for r in grid.row_range():
        for c in grid.col_range():
            x1, y1, x2, y2 = grid.cell_box(r, c)
            if x2 <= 0 or y2 <= 0 or x1 >= w or y1 >= h:
                continue
            pw, ph = x2 - x1, y2 - y1
            ix1, iy1 = int(max(0, x1 + 0.12 * pw)), int(max(0, y1 + 0.12 * ph))
            ix2, iy2 = int(min(w, x2 - 0.12 * pw)), int(min(h, y2 - 0.12 * ph))
            if ix2 - ix1 < 4 or iy2 - iy1 < 4:
                continue
            full_area = (pw * 0.76) * (ph * 0.76)
            ok = ~uimask[iy1:iy2, ix1:ix2]
            visible = ok.sum() / full_area
            on_screen = ((ix2 - ix1) * (iy2 - iy1)) / full_area
            cell = Cell(r, c, (x1, y1, x2, y2), float(visible))
            cell.extra["on_screen"] = float(on_screen)
            if visible < min_visible:
                cell.state = "occluded"
                cell.extra["reason"] = "offscreen" if on_screen < 0.6 else "covered by game UI"
            else:
                n = max(1, ok.sum())
                # skin-agnostic tile test: how much of the cell differs strongly in lightness from the
                # cell's own median?  Real tiles (letter ink) >= 4.5%, real empty squares (faint label
                # text) <= 1%, so 2.5% sits in a wide gap.
                Lc = Lstar[iy1:iy2, ix1:ix2]
                vals = Lc[ok]
                d = vals - float(np.median(vals)) if vals.size else vals
                strong = np.abs(d) >= 30.0
                dfrac = float(strong.mean()) if d.size else 0.0
                if _is_blocked(hsv, cell.box, ok_mask=~uimask):
                    cell.state = "blocked"
                elif dfrac >= ink_thresh and _has_letter_blob(strong, ok, iy2 - iy1, ix2 - ix1, ph):
                    cell.state = "tile"
                    cell.ink = tile_polarity(crop_tile(img_bgr, cell.box))
                    cell.extra["rainbow"] = rainbow_score(hsv, cell.box)
                    cell.extra["glyph_hidden"] = glyph_hidden_fraction(cell.box, uimask)
                if cell.state == "empty":
                    # a tile hidden mostly behind UI shows no ink in its visible part: only call the
                    # square empty if what we can see really looks like bare board
                    bl = float((boardlike[iy1:iy2, ix1:ix2] & ok).sum() / n)
                    if bl < 0.75:
                        cell.state = "occluded"
                        cell.extra["reason"] = "covered by game UI"
            cells.append(cell)
    # exactly one tile carries the key ring: keep the strongest candidate only
    cands = [c for c in cells if c.state == "tile" and c.extra.get("rainbow", 0) > 0]
    if cands:
        max(cands, key=lambda c: c.extra["rainbow"]).rainbow = True
    return cells
