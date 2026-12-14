"""Locate the rack tiles in the bottom bar."""
from __future__ import annotations
import cv2
import numpy as np
from .colors import rack_blue_mask
from .ui import Layout, compute_layout


def rack_slots(img_bgr: np.ndarray, layout: Layout | None = None):
    """Return a list of (x1,y1,x2,y2) boxes, one per rack tile, left to right."""
    layout = layout or compute_layout(img_bgr)
    y1, y2 = layout.rack_band
    hsv = cv2.cvtColor(img_bgr[y1:y2], cv2.COLOR_BGR2HSV)
    # skin-independent: a tile is whatever is NOT the rack's saturated blue background
    m = (~rack_blue_mask(hsv)).astype(np.uint8)
    col = m.mean(axis=0)
    xs = np.where(col > 0.35)[0]
    if len(xs) == 0:
        return []
    xmin, xmax = int(xs.min()), int(xs.max())
    slot_w = (layout.rack_x[1] - layout.rack_x[0]) / layout.rack_slots
    n = max(1, min(layout.rack_slots, int(round((xmax - xmin + 1) / slot_w))))
    sw = (xmax - xmin + 1) / n
    return [(xmin + i * sw, y1, xmin + (i + 1) * sw, y2) for i in range(n)]
