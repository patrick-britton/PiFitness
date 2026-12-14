"""Premium-square type of an EMPTY cell, from the colour of its border band.

Only empty squares matter for scoring future plays (premiums are used up once a tile
sits on them), so tiles need no premium info.  Palette measured on Scrabble GO:
    plain  H~104 S 100-140     DL  H 98  S~61      DW H 91 S~60
    TL     H 131 S~40          TW  H 170 S~63      +20 hotspot  H 116 S~39
"""
from __future__ import annotations
import cv2
import numpy as np

# (upper hue bound, label) - ordered; premium squares are low-saturation
_BANDS = [(94.5, "DW"), (107.0, "DL"), (123.5, "BONUS20"), (150.0, "TL"), (181.0, "TW")]


def has_label_text(lstar: np.ndarray, box, ui_mask: np.ndarray):
    """True/False if the cell's centre carries printed label text ('DOUBLE LETTER BONUS', '+20'),
    None if too little of it is visible to tell.  Every premium square has text, plain squares never do,
    and that holds on any phone/colour rendering, unlike the plain-vs-pastel colour difference."""
    h, w = lstar.shape
    x1, y1, x2, y2 = box
    pw, ph = x2 - x1, y2 - y1
    cx1, cy1, cx2, cy2 = int(max(0, x1 + .2 * pw)), int(max(0, y1 + .2 * ph)), int(min(w, x2 - .2 * pw)), int(min(h, y2 - .2 * ph))
    if cx2 - cx1 < 8 or cy2 - cy1 < 8:
        return None
    ok = ~ui_mask[cy1:cy2, cx1:cx2]
    reg = lstar[cy1:cy2, cx1:cx2][ok]
    full = (.6 * pw) * (.6 * ph)
    if reg.size < 0.9 * full:                       # partly covered / cut off: cannot rule text out
        return None
    body = np.percentile(reg, 60)
    return float((reg <= body - 9).mean()) >= 0.08


def classify_premium(hsv: np.ndarray, box, ui_mask: np.ndarray, lstar: np.ndarray | None = None):
    """Return (label, confidence-ish saturation) for an empty cell; label in
    {'plain','DL','TL','DW','TW','BONUS20','unknown'}."""
    label, sat = _color_premium(hsv, box, ui_mask)
    if lstar is not None and label != "unknown":
        txt = has_label_text(lstar, box, ui_mask)
        if txt is False:
            return "plain", sat
        if txt is True and label == "plain":
            return "unknown", sat                    # text but plain colour: do not guess
    return label, sat


def _color_premium(hsv: np.ndarray, box, ui_mask: np.ndarray):
    x1, y1, x2, y2 = box
    pw, ph = x2 - x1, y2 - y1
    h, w = hsv.shape[:2]
    out = (int(max(0, x1 + 0.06 * pw)), int(max(0, y1 + 0.06 * ph)), int(min(w, x2 - 0.06 * pw)), int(min(h, y2 - 0.06 * ph)))
    inn = (int(max(0, x1 + 0.17 * pw)), int(max(0, y1 + 0.17 * ph)), int(min(w, x2 - 0.17 * pw)), int(min(h, y2 - 0.17 * ph)))
    if out[2] - out[0] < 8 or out[3] - out[1] < 8:
        return "unknown", 0.0
    m = np.zeros((h, w), bool)
    m[out[1]:out[3], out[0]:out[2]] = True
    if inn[2] > inn[0] and inn[3] > inn[1]:
        m[inn[1]:inn[3], inn[0]:inn[2]] = False            # drop the centre: the label text lives there
    m &= ~ui_mask
    if m.sum() < 60:
        return "unknown", 0.0
    H, S, V = (np.median(hsv[..., i][m]) for i in range(3))
    if S >= 82:
        return "plain", float(S)
    for bound, lab in _BANDS:
        if H < bound:
            return lab, float(S)
    return "TW", float(S)
