"""Low-level analysis shared by training, evaluation and the public parser."""
from __future__ import annotations
import numpy as np
from .grid import detect_grid
from .ui import ui_mask, compute_layout
from .cells import build_cells
from .rack import rack_slots


def analyze(img_bgr: np.ndarray):
    h = img_bgr.shape[0]
    layout = compute_layout(img_bgr)
    grid = detect_grid(img_bgr, board_y=(int(.134 * h), layout.rack_top - 10))
    mask, ui_info = ui_mask(img_bgr, layout)
    cells = build_cells(img_bgr, grid, mask)
    slots = rack_slots(img_bgr, layout)
    return grid, mask, ui_info, cells, slots
