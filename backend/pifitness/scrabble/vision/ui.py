"""Find the parts of the screenshot that are NOT board: header, banner, Pass/Hint buttons, floating
labels, the scroll-to-rack button, the bonus tile and the rack itself.  Cells under these are
'occluded' - the parser reports them instead of guessing.

Phones differ (aspect ratio, safe areas) so nothing is hard-coded in absolute pixels:
  * the rack row is located by projection (a row of tile-like pixels spanning the screen width),
  * the scroll button / bonus-tile slot are anchored to the rack, sized by width/1008,
  * the header is located by its dark-purple buttons,
  * banner, Pass, Hint and the score label are found by colour.
"""
from __future__ import annotations
from dataclasses import dataclass
import cv2
import numpy as np
from .colors import boardlike_mask, rack_blue_mask

REF_W = 1008


@dataclass
class Layout:
    sx: float                 # size scale of UI elements (width / 1008)
    rack_band: tuple          # (y1, y2) of the rack tile row
    rack_top: int             # everything below this line is rack / buttons
    rack_x: tuple             # (x1, x2) of the rack
    header: tuple
    scroll_btn: tuple
    extra_tile: tuple         # floating bonus tile (above the rack, right)
    extra_container: tuple
    rack_slots: int = 7


def _cream_button_top(img_bgr: np.ndarray):
    """Top edge of the cream-coloured swap button at the bottom-left.  It is part of the game UI (no
    skin can change it) and sits at a fixed distance below the rack, so it anchors the rack position."""
    h, w = img_bgr.shape[:2]
    hsv = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2HSV)
    m = ((hsv[..., 1] <= 60) & (hsv[..., 2] >= 205) & (hsv[..., 0] >= 5) & (hsv[..., 0] <= 35)).astype(np.uint8)
    m[:int(.80 * h)] = 0
    m[:, int(.30 * w):] = 0
    m = cv2.morphologyEx(m, cv2.MORPH_CLOSE, np.ones((9, 9), np.uint8))
    n, lab, st, _ = cv2.connectedComponentsWithStats(m, connectivity=8)
    sx = w / REF_W
    best = None
    for i in range(1, n):
        x, y, bw, bh, a = st[i]
        if a >= 8000 * sx * sx and 0.6 <= bw / max(bh, 1) <= 2.2 and (best is None or a > best[4]):
            best = (x, y, bw, bh, a)
    return None if best is None else int(best[1])


def find_rack_band(img_bgr: np.ndarray):
    """(y1, y2) of the rack tile row.  Primary: anchored to the cream swap button (skin-proof).
    Fallback: rows where >=75% of the width is neither rack-blue nor bare board."""
    h, w = img_bgr.shape[:2]
    sx = w / REF_W
    top = _cream_button_top(img_bgr)
    if top is not None:
        y1 = int(round(top - 184 * sx))
        return (y1, int(round(y1 + 144 * sx)))
    hsv = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2HSV)
    tilelike = ~rack_blue_mask(hsv) & ~boardlike_mask(hsv)
    frac = tilelike[:, int(.03 * w):int(.97 * w)].mean(axis=1)
    runs, start = [], None
    for y in range(int(.6 * h), h):
        if frac[y] >= 0.75:
            start = y if start is None else start
        elif start is not None:
            runs.append((start, y - 1)); start = None
    if start is not None:
        runs.append((start, h - 1))
    ok = [r for r in runs if 0.04 * h <= r[1] - r[0] <= 0.09 * h]
    if ok:
        return max(ok, key=lambda r: r[1] - r[0])
    return (int(1826 / 2244 * h), int(1972 / 2244 * h))           # fallback: first phone's proportions


def _find_header(img_bgr: np.ndarray, sx: float):
    h, w = img_bgr.shape[:2]
    hsv = cv2.cvtColor(img_bgr[:int(.2 * h)], cv2.COLOR_BGR2HSV)
    m = ((hsv[..., 0] >= 130) & (hsv[..., 0] <= 156) & (hsv[..., 1] >= 100) & (hsv[..., 2] <= 135)).astype(np.uint8)
    m = cv2.morphologyEx(m, cv2.MORPH_CLOSE, np.ones((9, 9), np.uint8))
    n, lab, st, _ = cv2.connectedComponentsWithStats(m, connectivity=8)
    boxes = [(x, y, x + bw, y + bh) for (x, y, bw, bh, a) in st[1:] if a >= 600 * sx * sx]
    if not boxes:
        return (int(300 * sx), int(140 * sx), int(710 * sx), int(275 * sx))
    x1 = min(b[0] for b in boxes); y1 = min(b[1] for b in boxes)
    x2 = max(b[2] for b in boxes); y2 = max(b[3] for b in boxes)
    pad = int(10 * sx)
    return (x1 - pad, y1 - pad, x2 + pad, y2 + pad)


def compute_layout(img_bgr: np.ndarray) -> Layout:
    h, w = img_bgr.shape[:2]
    sx = w / REF_W
    y1, y2 = find_rack_band(img_bgr)
    rack_top = int(y1 - 4 * sx)
    ex2x, ex2y = w - 18 * sx, rack_top - 25 * sx
    ex1x, ex1y = ex2x - 142 * sx, ex2y - 142 * sx
    return Layout(
        sx=sx, rack_band=(y1, y2), rack_top=rack_top, rack_x=(int(15 * sx), int(w - 13 * sx)),
        header=_find_header(img_bgr, sx),
        scroll_btn=(int(15 * sx), int(rack_top - 152 * sx), int(190 * sx), rack_top),
        extra_tile=tuple(int(v) for v in (ex1x, ex1y, ex2x, ex2y)),
        extra_container=(int(w - 180 * sx), int(rack_top - 184 * sx), w, int(rack_top - 4 * sx)),
    )


def _bbox_of_largest(mask: np.ndarray, min_area: int, accept=None):
    """Largest connected component with area >= min_area whose (x, y, w, h) passes ``accept``.
    The shape test keeps a tile skin that happens to share a button's colour from being mistaken for it."""
    n, lab, stats, _ = cv2.connectedComponentsWithStats(mask.astype(np.uint8), connectivity=8)
    best = None
    for i in range(1, n):
        x, y, w, h, a = stats[i]
        if a >= min_area and (accept is None or accept(int(x), int(y), int(w), int(h))) and (best is None or a > best[4]):
            best = (x, y, w, h, a)
    return best


def ui_mask(img_bgr: np.ndarray, layout: Layout | None = None):
    """Return (mask, info).  mask is True where the pixel is covered by non-board UI."""
    layout = layout or compute_layout(img_bgr)
    h, w = img_bgr.shape[:2]
    s = layout.sx
    hsv = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2HSV)
    H, S, V = hsv[..., 0], hsv[..., 1], hsv[..., 2]
    mask = np.zeros((h, w), bool)
    info = {"rack_top": (layout.rack_top,), "rack_band": layout.rack_band}

    x1, y1, x2, y2 = layout.header
    mask[max(0, y1):y2, max(0, x1):x2] = True
    x1, y1, x2, y2 = layout.scroll_btn
    mask[max(0, y1):y2, max(0, x1):x2] = True
    mask[layout.rack_top:, :] = True

    # banner: saturated blue gradient, more saturated than any board cell (S>=175 vs <=150)
    banner = (S >= 175) & (H >= 100) & (H <= 114) & (V <= 215)
    banner[layout.rack_top:] = False
    banner = cv2.morphologyEx(banner.astype(np.uint8), cv2.MORPH_CLOSE, np.ones((15, 15), np.uint8))
    # a banner is a wide, shallow strip in the upper half of the screen
    b = _bbox_of_largest(banner, min_area=int(20000 * s * s),
                         accept=lambda x, y, bw, bh: bw >= 0.75 * w and y <= 0.35 * h and bh <= 0.25 * h and bw >= 2.5 * bh)
    if b:
        bx, by, bw, bh, _ = b
        m = int(3 * s)          # bbox already includes the banner's dark rim
        mask[max(0, by - m):by + bh + m, max(0, bx - m):bx + bw + m] = True
        # the banner's icon pokes out above its top-right corner
        mask[max(0, int(by - 0.45 * bh)):by, int(bx + bw - 260 * s):bx + bw] = True
        info["banner"] = (bx, by, bx + bw, by + bh)

    # Pass button: orange-red, hue ~5, unlike wood/bronze tiles (hue 16-19)
    ps = ((H <= 10) | (H >= 172)) & (S >= 150) & (V >= 200)
    ps[layout.rack_top:] = False
    ps = cv2.morphologyEx(ps.astype(np.uint8), cv2.MORPH_CLOSE, np.ones((9, 9), np.uint8))
    b = _bbox_of_largest(ps, min_area=int(8000 * s * s),
                         accept=lambda x, y, bw, bh: x >= 0.55 * w and 0.18 * w <= bw <= 0.45 * w and 0.03 * h <= bh <= 0.08 * h)
    if b:
        bx, by, bw, bh, _ = b
        mask[max(0, by - 6):by + bh + 12, max(0, bx - 6):bx + bw + 6] = True
        info["pass"] = (bx, by, bx + bw, by + bh)

    # Hint button: violet-blue (hue ~120, S ~165), unlike the board's plain blue (hue ~104, S ~120)
    hb = (H >= 113) & (H <= 126) & (S >= 140) & (V >= 190)
    hb[layout.rack_top:] = False
    hb = cv2.morphologyEx(hb.astype(np.uint8), cv2.MORPH_CLOSE, np.ones((9, 9), np.uint8))
    b = _bbox_of_largest(hb, min_area=int(8000 * s * s),
                         accept=lambda x, y, bw, bh: x >= 0.55 * w and 0.18 * w <= bw <= 0.45 * w and 0.03 * h <= bh <= 0.08 * h)
    if b:
        bx, by, bw, bh, _ = b
        mask[max(0, by - 6):by + bh + 12, max(0, bx - 6):bx + bw + 6] = True
        info["hint"] = (bx, by, bx + bw, by + bh)

    # bonus tile floating above the rack (Make It Rain / This or That / Don't Wait ...): skin-agnostic
    # test - letter-sized contrast in a slot where the board would otherwise be bare
    ex1, ey1, ex2, ey2 = layout.extra_tile
    reg = cv2.cvtColor(img_bgr[ey1:ey2, ex1:ex2], cv2.COLOR_BGR2Lab)[..., 0].astype(np.float32) * (100.0 / 255.0)
    if reg.size and (np.abs(reg - np.median(reg)) >= 30).mean() >= 0.04:
        cx1, cy1, cx2, cy2 = layout.extra_container
        mask[cy1:cy2, cx1:cx2] = True
        info["extra_tile"] = (ex1, ey1, ex2, ey2)

    # floating score label ("BOVINE 15 pts"): slate-blue pill
    pill = (np.abs(H.astype(int) - 109) <= 4) & (np.abs(S.astype(int) - 95) <= 14) & (np.abs(V.astype(int) - 126) <= 14)
    pill = cv2.morphologyEx(pill.astype(np.uint8), cv2.MORPH_CLOSE, np.ones((15, 15), np.uint8))
    b = _bbox_of_largest(pill, min_area=int(6000 * s * s),
                         accept=lambda x, y, bw, bh: x <= 0.1 * w and 0.2 * w <= bw <= 0.5 * w and 0.02 * h <= bh <= 0.05 * h)
    if b:
        bx, by, bw, bh, _ = b
        mask[max(0, by - 4):by + bh + 4, max(0, bx - 4):bx + bw + 4] = True
        info["label"] = (bx, by, bx + bw, by + bh)
    return mask, info
