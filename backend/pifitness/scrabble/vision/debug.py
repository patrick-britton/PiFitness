"""Draw what the parser saw on top of the screenshot.
    python -m scrabble_vision.debug screenshot.png overlay.png
Green box = tile read confidently, orange = needs review, magenta = KEY tile (rainbow ring: every
play must use it), red X = blocked square, grey = covered by game UI, small labels on empty squares =
premium type (DL/TL/DW/TW/+20), blue box = bonus tile above the rack, top-left text = banner rule."""
from __future__ import annotations
import sys
import cv2
import numpy as np
from .parse import parse_screenshot, ParseResult
from .pipeline import analyze


def _label(img, text, org, scale, color, bg=(0, 0, 0)):
    (tw, th), bl = cv2.getTextSize(text, cv2.FONT_HERSHEY_SIMPLEX, scale, 2)
    x, y = org
    cv2.rectangle(img, (x - 2, y - th - 3), (x + tw + 2, y + bl), bg, -1)
    cv2.putText(img, text, (x, y), cv2.FONT_HERSHEY_SIMPLEX, scale, color, 2, cv2.LINE_AA)


def draw_overlay(img: np.ndarray, result: ParseResult | None = None) -> np.ndarray:
    result = result or parse_screenshot(img)
    grid, uimask, _, cells, slots = analyze(img)
    by = {(c.r, c.c): c for c in cells}
    out = img.copy()
    dim = out.copy()
    dim[uimask] = (dim[uimask] * 0.35 + 90).astype(np.uint8)
    out = dim
    s = grid.pitch_x / 112.65
    for bc in result.cells:
        x1, y1, x2, y2 = [int(v) for v in by[(bc.r, bc.c)].box]
        if bc.state == "blocked":
            cv2.line(out, (x1 + 20, y1 + 20), (x2 - 20, y2 - 20), (0, 0, 255), 6)
            cv2.line(out, (x2 - 20, y1 + 20), (x1 + 20, y2 - 20), (0, 0, 255), 6)
        if bc.state == "tile":
            col = (0, 140, 255) if bc.tile.needs_review else (0, 200, 0)
            if bc.tile.key_tile:
                col = (200, 0, 200)
            cv2.rectangle(out, (x1 + 3, y1 + 3), (x2 - 3, y2 - 3), col, 4)
            t = bc.tile
            txt = ("KEY " if t.key_tile else "") + (t.letter or "?") + ("" if t.value is None else str(t.value)) + ("(blank)" if t.is_blank else "")
            _label(out, txt, (x1 + 8, y1 + int(30 * s)), 0.8 * s, (255, 255, 255), bg=col)
        elif bc.state == "empty" and bc.premium not in ("plain", None):
            lab = {"BONUS20": "+20"}.get(bc.premium, bc.premium)
            _label(out, lab, (x1 + int(35 * s), y2 - int(12 * s)), 0.6 * s, (255, 255, 255), bg=(120, 60, 0))
    for t, b in zip(result.rack, slots):
        x1, y1, x2, y2 = [int(v) for v in b]
        col = (0, 140, 255) if t.needs_review else (0, 200, 0)
        cv2.rectangle(out, (x1 + 3, y1 + 3), (x2 - 3, y2 - 3), col, 4)
        txt = (t.letter or "BLANK") + ("" if t.value is None else str(t.value)) + ("^" if t.value_boosted else "") + ("@" if t.round_only else "")
        _label(out, txt, (x1 + 8, y1 + 34), 0.9, (255, 255, 255), bg=col)
    if result.extra_tile is not None:
        t = result.extra_tile
        x1, y1, x2, y2 = [int(v) for v in analyze(img)[2]["extra_tile"]]
        cv2.rectangle(out, (x1, y1), (x2, y2), (255, 120, 0), 5)
        _label(out, "BONUS " + (t.letter or "?") + ("" if t.value is None else str(t.value)) + ("@" if t.round_only else ""), (x1 - 40, y1 - 8), 0.8, (255, 255, 255), bg=(255, 120, 0))
    for i, rl in enumerate(result.rules):
        _label(out, "RULE: " + rl["id"] + " " + " ".join(f"{k}={v}" for k, v in rl["params"].items()), (10, 40 + 40 * i), 0.9, (255, 255, 255), bg=(120, 0, 120))
    return out


if __name__ == "__main__":
    src, dst = sys.argv[1], sys.argv[2]
    cv2.imwrite(dst, draw_overlay(cv2.imread(src)))
    print("wrote", dst)
