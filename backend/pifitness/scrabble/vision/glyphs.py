"""Tile glyph extraction: crop a tile, isolate the ink (letter + value subscript), and
turn them into comparable feature vectors.

The same ink-mask trick works on all three skins:
  * wood / bronze tiles: letter + value are near-black           (V <= 70)
  * dark-teal tiles:     letter + value are white               (V >= 190, S <= 90)
Decorative texture (coin portrait, flowers) is neither, so it drops out.
"""
from __future__ import annotations
from dataclasses import dataclass
import cv2
import numpy as np

S = 128            # canonical tile size (px)
CANVAS = 96        # letter canvas
DW, DH = 16, 24    # digit canvas


@dataclass
class TileInk:
    letter: np.ndarray | None        # cropped binary mask of the letter (uint8 0/255)
    letter_bbox: tuple | None        # (x, y, w, h) inside the canonical tile
    digits: list                     # cropped binary masks, left to right
    arrow: bool                      # green "value changed" arrow present
    n_comps: int
    digit_boxes: list = None         # (x, y, w, h) of each digit, same order
    digit_doubt: bool = False        # unexplained ink beside the digits (merged with border? missing digit?)


def crop_tile(img: np.ndarray, box) -> np.ndarray:
    x1, y1, x2, y2 = [int(round(v)) for v in box]
    h, w = img.shape[:2]
    pad_l, pad_t = max(0, -x1), max(0, -y1)
    pad_r, pad_b = max(0, x2 - w), max(0, y2 - h)
    c = img[max(0, y1):min(h, y2), max(0, x1):min(w, x2)]
    if pad_l or pad_t or pad_r or pad_b:
        c = cv2.copyMakeBorder(c, pad_t, pad_b, pad_l, pad_r, cv2.BORDER_REPLICATE)
    return cv2.resize(c, (S, S), interpolation=cv2.INTER_CUBIC)


def _lstar(tile_bgr: np.ndarray) -> np.ndarray:
    """Perceptual lightness L* (0-100)."""
    return cv2.cvtColor(tile_bgr, cv2.COLOR_BGR2Lab)[..., 0].astype(np.float32) * (100.0 / 255.0)


def _ink_delta(tile_bgr: np.ndarray):
    """Lightness of every pixel relative to the tile's own body colour (median of the centre).
    Returns (delta, threshold).  The threshold is half the ink's own contrast (98th percentile of
    |delta|), clamped: skin-agnostic - works for any body colour, texture or ink colour as long
    as the ink differs in lightness from the body."""
    L = _lstar(tile_bgr)
    c = L[int(.12 * S):int(.88 * S), int(.12 * S):int(.88 * S)]
    d = L - float(np.median(c))
    p98 = float(np.percentile(np.abs(d[int(.12 * S):int(.88 * S), int(.12 * S):int(.88 * S)]), 98))
    return d, float(np.clip(0.5 * p98, 28.0, 45.0))


def _arrow_pixels(tile_bgr: np.ndarray) -> np.ndarray:
    """Mint-green 'value changed' arrow (a UI overlay, not part of any skin) at the bottom-right.
    Only SMALL compact blobs count, so a green (or mint) tile body is never mistaken for it."""
    hsv = cv2.cvtColor(tile_bgr, cv2.COLOR_BGR2HSV)
    m = ((hsv[..., 0] >= 55) & (hsv[..., 0] <= 85) & (hsv[..., 1] >= 70) & (hsv[..., 1] <= 140)
         & (hsv[..., 2] >= 245)).astype(np.uint8)
    m[:int(.5 * S)] = 0; m[:, :int(.5 * S)] = 0
    n, lab, stats, _ = cv2.connectedComponentsWithStats(m, connectivity=8)
    out = np.zeros_like(m)
    for i in range(1, n):
        if 30 <= stats[i][4] <= 800:
            out[lab == i] = 1
    return cv2.dilate(out, np.ones((5, 5), np.uint8)) > 0


def _polar_mask(d, thr, sign, tile_bgr, trim):
    m = ((sign * d) >= thr)
    m &= ~_arrow_pixels(tile_bgr)
    m = m.astype(np.uint8) * 255
    f = int(trim * S)
    m[:f] = 0; m[-f:] = 0; m[:, :f] = 0; m[:, -f:] = 0
    return m


def _letter_area(m) -> int:
    """Area of the tallest central component (the letter), 0 if there is none."""
    f = int(0.11 * S)
    lab, comps = _components(m)
    best = 0
    for (i, x, y, w, h, a) in comps:
        touches = x <= f + 1 or y <= f + 1 or x + w >= S - f - 1 or y + h >= S - f - 1
        cx, cy = x + w / 2, y + h / 2
        if (not touches) and 0.22 * S <= cx <= 0.78 * S and 0.18 * S <= cy <= 0.66 * S and h >= 0.28 * S:
            best = max(best, a)
    return best


def tile_polarity(tile_bgr: np.ndarray) -> str:
    """'light' = letter lighter than the tile body (white on a dark skin); 'dark' = darker.
    Decided by which side yields a valid, central, letter-sized blob - so a bright rind stripe or a
    dark pattern line on the skin cannot flip it."""
    d, thr = _ink_delta(tile_bgr)
    sc = {}
    for pol, sign in (("dark", -1), ("light", 1)):
        sc[pol] = _letter_area(_polar_mask(d, thr, sign, tile_bgr, 0.11))
    if sc["dark"] == sc["light"] == 0:                   # no letter (blank tile): fall back to the stronger side
        c = d[int(.12 * S):int(.88 * S), int(.12 * S):int(.88 * S)]
        return "light" if (c >= thr).sum() > (c <= -thr).sum() else "dark"
    return "light" if sc["light"] > sc["dark"] else "dark"


def digit_ink_mask(tile_bgr: np.ndarray, pol: str, trim: float = 0.012) -> np.ndarray:
    """Ink mask for the value subscript.  Thin digit strokes are antialiased to a lower peak contrast
    than the big letter, so their threshold comes from the digit area's own contrast."""
    d, thr = _ink_delta(tile_bgr)
    sign = 1 if pol == "light" else -1
    zone = sign * d[int(.55 * S):int(.97 * S), int(.45 * S):int(.97 * S)]
    pos = zone[zone > 0]
    thr_d = thr
    if pos.size >= 30:
        thr_d = float(np.clip(0.5 * np.percentile(pos, 98), 16.0, thr))
    return _polar_mask(d, thr_d, sign, tile_bgr, trim)


def ink_mask(tile_bgr: np.ndarray, ink: str | None = None, trim: float = 0.11) -> np.ndarray:
    """Binary mask (0/255) of letter + value ink: pixels that differ from the tile's own body in
    lightness, on the ink's side only (polarity auto-detected unless given)."""
    d, thr = _ink_delta(tile_bgr)
    pol = ink or tile_polarity(tile_bgr)
    return _polar_mask(d, thr, 1 if pol == "light" else -1, tile_bgr, trim)


def _components(m, min_area=12):
    n, lab, stats, _ = cv2.connectedComponentsWithStats(m, connectivity=8)
    return lab, [(i, *stats[i][:4], stats[i][4]) for i in range(1, n) if stats[i][4] >= min_area]


def extract_ink(tile_bgr: np.ndarray, ink: str | None = None) -> TileInk:
    f = int(0.11 * S)

    def central(t):
        _, x, y, w, h, a = t
        touches = x <= f + 1 or y <= f + 1 or x + w >= S - f - 1 or y + h >= S - f - 1
        cx, cy = x + w / 2, y + h / 2
        return (not touches) and 0.22 * S <= cx <= 0.78 * S and 0.18 * S <= cy <= 0.66 * S

    # --- letter: tallest central component of the 11%-trimmed ink mask (drops the rainbow ring etc.)
    pol = ink or tile_polarity(tile_bgr)
    lab, comps = _components(ink_mask(tile_bgr, pol, 0.11))
    letter = None; lbox = None
    cands = [t for t in comps if central(t)]
    if cands:
        big = max(cands, key=lambda t: t[4])
        if big[4] >= 0.28 * S:
            letter = (lab[big[2]:big[2] + big[4], big[1]:big[1] + big[3]] == big[0]).astype(np.uint8) * 255
            lbox = (big[1], big[2], big[3], big[4])
    # --- value digits: small components bottom-right.  The digits sit close to the tile edge, so
    # use a much smaller trim than for the letter (a hard 11% trim cuts '20' / '3' into fragments)
    t = int(0.012 * S)
    lab2, comps2 = _components(digit_ink_mask(tile_bgr, pol, 0.012), min_area=14)
    digs = []
    for (i, x, y, w, h, a) in comps2:
        cx, cy = x + w / 2, y + h / 2
        touches = x <= t + 1 or y <= t + 1 or x + w >= S - t - 1 or y + h >= S - t - 1
        fill = a / float(w * h)
        if ((not touches) and 0.07 * S <= h <= 0.26 * S and 0.03 * S <= w <= 0.30 * S and fill >= 0.28
                and cy >= 0.58 * S and cx >= 0.5 * S):
            digs.append((x, (lab2[y:y + h, x:x + w] == i).astype(np.uint8) * 255, y + h / 2, (x, y, w, h)))
    if len(digs) > 1:                                   # keep comps on the same baseline as the biggest
        ref = max(digs, key=lambda d: d[1].shape[0])[2]
        digs = [d for d in digs if abs(d[2] - ref) <= 0.06 * S]
    digs = sorted(digs, key=lambda t: t[0])
    # --- doubt check: a missing neighbouring digit would sit immediately left/right of the digits we
    # found, on the same baseline.  Ink there that was not accepted as a digit (merged into the tile
    # border, cut off, ...) means the value may be incomplete - never silently trust it.
    doubt = False
    if digs:
        dm = digit_ink_mask(tile_bgr, pol, 0.012)
        labr, cr = _components(dm, min_area=50)
        for (i, x, y, w, h, a) in cr:                         # the tile's own border ring spans the tile
            if w >= 0.8 * S and h >= 0.8 * S:
                dm[labr == i] = 0
        top = min(d[3][1] for d in digs); bot = max(d[3][1] + d[3][3] for d in digs)
        left = min(d[3][0] for d in digs); right = max(d[3][0] + d[3][2] for d in digs)
        gap = int(0.09 * S)
        slots = [(right + 1, min(int(.925 * S), right + gap)), (max(int(.50 * S), left - gap), left - 1)]
        for (sx1, sx2) in slots:
            if sx2 - sx1 < 3:
                continue
            reg = dm[max(0, top - 3):bot + 3, sx1:sx2].copy()
            if lbox is not None:                           # the letter (e.g. Q's tail) is not a digit
                lx, ly, lw, lh = lbox
                ry0 = max(0, top - 3)
                reg_mask = np.ones_like(reg)
                yy1, yy2 = ly - ry0 - 4, ly - ry0 + lh + 4
                xx1, xx2 = lx - sx1 - 4, lx - sx1 + lw + 4
                reg_mask[max(0, yy1):max(0, yy2), max(0, xx1):max(0, xx2)] = 0
                reg = reg * reg_mask
            _, rc = _components(reg, min_area=25)
            if any(h >= 0.09 * S for (_, _, _, _, h, _) in rc):      # digit-sized, not a speck of ornament
                doubt = True
    return TileInk(letter, lbox, [d[1] for d in digs], False, len(comps), [d[3] for d in digs], doubt)


def letter_feature(letter_mask: np.ndarray) -> np.ndarray:
    """Place the glyph's bbox centre at the canvas centre (no rescale: the tile scale is
    already normalised), blur, L2-normalise."""
    h, w = letter_mask.shape
    canvas = np.zeros((CANVAS, CANVAS), np.float32)
    y0, x0 = (CANVAS - h) // 2, (CANVAS - w) // 2
    ys, xs = max(0, y0), max(0, x0)
    canvas[ys:ys + min(h, CANVAS), xs:xs + min(w, CANVAS)] = \
        letter_mask[(ys - y0):(ys - y0) + min(h, CANVAS), (xs - x0):(xs - x0) + min(w, CANVAS)] / 255.0
    canvas = cv2.GaussianBlur(canvas, (0, 0), 2.2)
    v = canvas.ravel()
    return v / (np.linalg.norm(v) + 1e-9)


def digit_feature(mask: np.ndarray) -> np.ndarray:
    d = cv2.resize(mask, (DW, DH), interpolation=cv2.INTER_AREA).astype(np.float32) / 255.0
    d = cv2.GaussianBlur(d, (0, 0), 0.9)
    v = d.ravel()
    return v / (np.linalg.norm(v) + 1e-9)
