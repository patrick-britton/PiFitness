"""Grid geometry: recover cell pitch and phase of the (scrolled, zoomed) board window.

The Scrabble GO board is drawn as rounded squares separated by thin gaps.  The
screenshot shows only a *window* of the board, at one of a few zoom levels, so
we cannot hardcode the geometry.  We find it from the periodic edge structure.
"""
from __future__ import annotations
from dataclasses import dataclass
import cv2
import numpy as np


@dataclass
class Grid:
    pitch_x: float
    pitch_y: float
    x0: float          # x position of a cell boundary (phase), in [0, pitch_x)
    y0: float          # y position of a cell boundary (phase), in [0, pitch_y)
    width: int
    height: int

    # --- geometry helpers -------------------------------------------------
    def col_range(self):
        return range(0, int(np.ceil((self.width - self.x0) / self.pitch_x)) + 1)

    def row_range(self):
        return range(0, int(np.ceil((self.height - self.y0) / self.pitch_y)) + 1)

    def cell_box(self, r: int, c: int):
        """(x1, y1, x2, y2) of cell (r, c) in image pixels (float)."""
        return (self.x0 + c * self.pitch_x, self.y0 + r * self.pitch_y,
                self.x0 + (c + 1) * self.pitch_x, self.y0 + (r + 1) * self.pitch_y)

    def locate(self, x: float, y: float):
        return int((y - self.y0) // self.pitch_y), int((x - self.x0) // self.pitch_x)


def _edge_profile(gray: np.ndarray, axis: int, band: int = 100) -> np.ndarray:
    """Periodic edge structure along one axis, as the MEDIAN over many bands.  Board gaps run through
    every band; tiles (whatever their skin) occupy only some of them, so the median suppresses them."""
    g = gray.astype(np.float32)
    if axis == 0:                                   # profile along x: bands stacked in y
        d = np.abs(np.diff(g, axis=1))
        profs = [d[y:y + band].sum(axis=0) for y in range(0, d.shape[0] - band + 1, band)]
    else:                                           # profile along y: bands stacked in x
        d = np.abs(np.diff(g, axis=0))
        profs = [d[:, x:x + band].sum(axis=1) for x in range(0, d.shape[1] - band + 1, band)]
    p = np.median(np.stack(profs), axis=0) * len(profs) ** 0.0
    # high-pass: remove the slow trend so only the periodic structure remains
    p = p - cv2.blur(p.reshape(-1, 1), (1, 61)).ravel()
    return p


def _edge_profile_sum(gray: np.ndarray, axis: int) -> np.ndarray:
    """Plain summed edge profile: sharper boundary localisation than the median (used only to refine
    the phase once the robust profile has fixed the pitch)."""
    g = gray.astype(np.float32)
    d = np.abs(np.diff(g, axis=1 if axis == 0 else 0))
    p = d.sum(axis=0 if axis == 0 else 1)
    return p - cv2.blur(p.reshape(-1, 1), (1, 61)).ravel()


def _comb_scores(ps, pitches, step=1.0):
    n = len(ps)
    idx = np.arange(n)
    out = []
    for pitch in pitches:
        phases = np.arange(0, pitch, step)
        k = np.arange(0, int(n / pitch) + 1)
        pos = phases[:, None] + k[None, :] * pitch
        valid = pos < n - 1
        vals = np.interp(np.where(valid, pos, 0), idx, ps)
        m = (vals * valid).sum(1) / np.maximum(valid.sum(1), 1)
        j = int(np.argmax(m))
        out.append((float(m[j]), float(pitch), float(phases[j])))
    return out


def _smooth(p):
    return cv2.GaussianBlur(p.reshape(-1, 1), (1, 7), 0).ravel()


def _fine(ps, p0):
    fine = _comb_scores(ps, np.arange(p0 - 2.0, p0 + 2.0, 0.05), step=0.5)
    _, pitch, phase = max(fine)
    return pitch, phase


def detect_grid(img_bgr: np.ndarray, board_y=(300, 1800), lo=80, hi=260) -> Grid:
    """Detect the cell pitch/phase.  The game zoom is continuous (pinch), so scan a wide range of
    pitches with a comb score, fit x and y JOINTLY (cells are square), then take the SMALLEST pitch
    that scores close to the best (a comb at 2x the pitch scores about as well; 0.5x scores worse)."""
    h, w = img_bgr.shape[:2]
    gray = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2GRAY)
    y1, y2 = board_y
    px = _smooth(_edge_profile(gray[y1:y2], axis=0))
    py = _smooth(_edge_profile(gray[:y2, :], axis=1))
    pitches = np.arange(lo, hi, 0.5)
    sx = np.array([c[0] for c in _comb_scores(px, pitches, 2.0)])
    sy = np.array([c[0] for c in _comb_scores(py, pitches, 2.0)])
    s = sx / sx.max() + sy / sy.max()
    best = s.max()
    # Known zoom steps: cell pitch = 0.0502 * screen height * {1, 1.25, 1.75} (seen on two phones).  A pitch that
    # matches one needs less evidence; it never overrides a smaller, equally good pitch.
    p_unit = 112.7 * h / 2244.0
    prior = [p_unit * z for z in (1.0, 1.25, 1.75)]
    cand = []
    for i in range(3, len(s) - 3):
        if s[i] < s[i - 3:i + 4].max():
            continue
        near_prior = any(abs(pitches[i] - q) / q <= 0.03 for q in prior)
        if s[i] >= 0.65 * best or (near_prior and s[i] >= 0.5 * best):
            cand.append(pitches[i])
    p0 = min(cand) if cand else float(pitches[int(np.argmax(s))])
    # refine pitch/phase locally (+-2px around the robust pitch) on the sharper summed profile
    pitch_x, x0 = _fine(_smooth(_edge_profile_sum(gray[y1:y2], 0)), p0)
    pitch_y, y0 = _fine(_smooth(_edge_profile_sum(gray[:y2, :], 1)), p0)
    return Grid(pitch_x, pitch_y, x0, y0, w, h)
