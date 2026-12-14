"""Public entry point:  parse_screenshot(image) -> ParseResult"""
from __future__ import annotations
import os
from dataclasses import dataclass, field, asdict
import cv2
import numpy as np
from .pipeline import analyze
from .glyphs import crop_tile, extract_ink, tile_polarity
from .premium import classify_premium
from .recognizer import Recognizer
from .banner import read_banner
from .rules import parse_rules

_TEMPLATES = os.path.join(os.path.dirname(__file__), "templates.npz")
_REC: Recognizer | None = None


def _recognizer() -> Recognizer:
    global _REC
    if _REC is None:
        _REC = Recognizer.load(_TEMPLATES)
    return _REC


# normal English tile values; a tile that shows the green 'value changed' arrow cannot show one of these
STANDARD_VALUE = dict(zip("ABCDEFGHIJKLMNOPQRSTUVWXYZ",
                          [1, 3, 3, 2, 1, 4, 2, 4, 1, 8, 5, 1, 3, 1, 1, 3, 10, 1, 1, 1, 1, 4, 4, 8, 4, 10]))


@dataclass
class Tile:
    letter: str | None            # None for an un-assigned blank in the rack, or a tile we could not read
    value: int | None             # point value printed on the tile (boosted / overridden by game modifiers)
    is_blank: bool                # value 0 -> blank tile
    ink: str                      # 'dark' | 'light' letter colour (a cosmetic hint)
    value_boosted: bool = False   # green arrow next to the value
    round_only: bool = False      # teal clock badge: this tile / value lasts this round only
    key_tile: bool = False        # rainbow ring: the tile every play must use
    needs_review: bool = False
    reasons: list = field(default_factory=list)
    alts: list = field(default_factory=list)
    letter_score: float = 0.0


@dataclass
class BoardCell:
    r: int
    c: int
    state: str                    # 'tile' | 'empty' | 'blocked' | 'occluded'
    tile: Tile | None = None
    premium: str | None = None    # empty cells: plain|DL|TL|DW|TW|BONUS20|unknown
    reason: str | None = None     # occluded cells


@dataclass
class ParseResult:
    window: dict
    cells: list
    rack: list
    extra_tile: Tile | None       # bonus tile floating above the rack (usable in addition to the 7)
    key_tile: tuple | None        # (row, col) of the rainbow tile; every play must use it
    rules: list                   # banner modifiers
    ui: dict
    warnings: list

    def to_dict(self):
        return asdict(self)

    def ascii(self) -> str:
        R = max(c.r for c in self.cells) + 1
        C = max(c.c for c in self.cells) + 1
        g = [["  "] * C for _ in range(R)]
        sym = {"plain": " .", "DL": "dl", "TL": "tl", "DW": "dw", "TW": "tw", "BONUS20": "+20", "unknown": " ?"}
        for c in self.cells:
            if c.state == "tile":
                t = c.tile
                ch = (t.letter or "?").lower() if t.is_blank else (t.letter or "?")
                mark = "*" if t.key_tile else ("!" if t.needs_review else " ")
                g[c.r][c.c] = f"{mark}{ch}"
            elif c.state == "occluded":
                g[c.r][c.c] = " #"
            elif c.state == "blocked":
                g[c.r][c.c] = " X"
            else:
                g[c.r][c.c] = sym.get(c.premium, " .")
        return "\n".join(f"{r:2d} " + " ".join(row) for r, row in enumerate(g))


def _has_clock(hsv, box) -> bool:
    """teal clock badge on a tile's top-right corner ('this round only')."""
    x1, y1, x2, y2 = box
    w, h = x2 - x1, y2 - y1
    rx1, rx2 = int(max(0, x2 - .40 * w)), int(min(hsv.shape[1], x2 + .06 * w))
    ry1, ry2 = int(max(0, y1 - .14 * h)), int(min(hsv.shape[0], y1 + .30 * h))
    reg = hsv[ry1:ry2, rx1:rx2]
    if reg.size == 0:
        return False
    m = (reg[..., 0] >= 83) & (reg[..., 0] <= 89) & (reg[..., 1] >= 95) & (reg[..., 1] <= 145) & (reg[..., 2] >= 170)
    return int(m.sum()) >= 150


def _has_arrow(hsv, box) -> bool:
    """mint-green 'value changed' arrow at the tile's bottom-right (it pokes out past the tile edge)."""
    x1, y1, x2, y2 = box
    w, h = x2 - x1, y2 - y1
    rx1, rx2 = int(max(0, x2 - .30 * w)), int(min(hsv.shape[1], x2 + .12 * w))
    ry1, ry2 = int(max(0, y2 - .38 * h)), int(min(hsv.shape[0], y2 + .03 * h))
    reg = hsv[ry1:ry2, rx1:rx2]
    if reg.size == 0:
        return False
    m = (reg[..., 0] >= 55) & (reg[..., 0] <= 85) & (reg[..., 1] >= 70) & (reg[..., 1] <= 140) & (reg[..., 2] >= 230)
    return int(m.sum()) >= 120


def _read_tile(img, hsv, box, ink, partial, rec: Recognizer, key=False) -> Tile:
    crop = crop_tile(img, box)
    ink = ink or tile_polarity(crop)
    ti = extract_ink(crop, ink)
    reasons = []
    letter, alts, score = None, [], 0.0
    if ti.letter is not None:
        res = rec.letter(ti.letter)
        letter, alts, score = res.label, list(res.alts), res.score
        if not res.confident:
            reasons.append("letter not confidently matched (new/unseen glyph) - please confirm")
    value, vscore, vdoubt = rec.value(ti.digits)
    if value is None:
        reasons.append("value unreadable")
    elif vdoubt:
        reasons.append("value digits not clearly matched (unseen digit shape?) - please confirm")
    elif ti.digit_doubt:
        reasons.append("unexplained ink beside the value (a digit may be cut off or merged with the tile edge) - please confirm")
    if letter is None and value != 0 and not partial:
        reasons.append("no letter found")
    boosted = _has_arrow(hsv, box)
    if boosted and letter and value is not None and value == STANDARD_VALUE.get(letter):
        reasons.append("arrow says the value changed but the value read is the normal one (a digit may be cut off)")
    if partial:
        # a half-hidden E reads as F, etc. - never assert a letter we only half saw
        reasons.append("tile partly hidden by game UI" + (f" (best guess {letter})" if letter else ""))
        alts = ([letter] if letter else []) + alts
        letter = None
        if value is not None:                       # digits under a banner can read as 0 -> fake 'blank'
            reasons[-1] += f" (value guess {value})"
        value = None
    return Tile(letter=letter, value=value, is_blank=(value == 0), ink=ink, value_boosted=boosted,
                round_only=_has_clock(hsv, box), key_tile=key, needs_review=bool(reasons), reasons=reasons,
                alts=alts, letter_score=round(score, 3))


def parse_screenshot(image, recognizer: Recognizer | None = None, read_rules: bool = True) -> ParseResult:
    """image: bytes (png/jpg), a path, or a BGR ndarray."""
    if isinstance(image, (bytes, bytearray)):
        img = cv2.imdecode(np.frombuffer(image, np.uint8), cv2.IMREAD_COLOR)
    elif isinstance(image, str):
        img = cv2.imread(image)
    else:
        img = image
    if img is None:
        raise ValueError("could not decode image")
    rec = recognizer or _recognizer()
    grid, uimask, ui_info, cells, slots = analyze(img)
    hsv = cv2.cvtColor(img, cv2.COLOR_BGR2HSV)
    lstar = cv2.cvtColor(img, cv2.COLOR_BGR2Lab)[..., 0].astype(np.float32) * (100.0 / 255.0)
    out, warnings, key = [], [], None
    rack_top = ui_info["rack_top"][0]
    for c in cells:
        if c.box[1] >= rack_top:            # entirely behind the rack / buttons: nothing to report
            continue
        if c.state == "tile":
            tile = _read_tile(img, hsv, c.box, c.ink, c.extra.get("glyph_hidden", 0.0) > 0.02, rec, key=c.rainbow)
            out.append(BoardCell(c.r, c.c, "tile", tile=tile))
            if c.rainbow:
                key = (c.r, c.c)
        elif c.state == "occluded":
            out.append(BoardCell(c.r, c.c, "occluded", reason=c.extra.get("reason")))
        elif c.state == "blocked":
            out.append(BoardCell(c.r, c.c, "blocked"))
        else:
            prem, _ = classify_premium(hsv, c.box, uimask, lstar)
            out.append(BoardCell(c.r, c.c, "empty", premium=prem))
    rack = [_read_tile(img, hsv, b, None, False, rec) for b in slots]
    extra = _read_tile(img, hsv, ui_info["extra_tile"], None, False, rec) if "extra_tile" in ui_info else None
    if len(rack) not in (0, 7):
        warnings.append(f"rack has {len(rack)} tiles (expected 7 unless the bag is empty)")
    n_occ = sum(1 for c in out if c.state == "occluded" and c.reason == "covered by game UI")
    if n_occ:
        warnings.append(f"{n_occ} board cells are covered by game UI (banner/buttons/rack): board state there is unknown")
    if key is None:
        warnings.append("no rainbow key tile found on screen (it may be scrolled off or hidden)")
    rules = []
    if read_rules and "banner" in ui_info:
        title, sub = read_banner(img, ui_info["banner"])
        rules = parse_rules(title, sub)
        if key is not None:                      # rules that refer to "the key letter" mean the rainbow tile's letter
            kt0 = next(c.tile for c in out if (c.r, c.c) == key)
            for r_ in rules:
                if r_["id"] in ("MIDDLE_BONUS", "KEY_LETTER") and kt0.letter:
                    r_["params"].setdefault("key_letter", kt0.letter)
        kl = next((r["params"].get("letter") for r in rules if r["id"] == "KEY_LETTER"), None)
        if kl and key is not None:
            kt = next(c.tile for c in out if (c.r, c.c) == key)
            if kt.letter and kt.letter != kl:
                warnings.append(f"banner says key letter {kl} but the rainbow tile reads {kt.letter}")
    warnings.append("window shows only part of the board; coordinates are relative to this screenshot")
    window = dict(pitch=round(float(grid.pitch_x), 2), origin=(round(float(grid.x0), 1), round(float(grid.y0), 1)),
                  rows=max(c.r for c in out) + 1, cols=max(c.c for c in out) + 1, size=(int(img.shape[1]), int(img.shape[0])))
    return ParseResult(window, out, rack, extra, key, rules, {k: tuple(int(v) for v in b) for k, b in ui_info.items()}, warnings)
