"""Build templates from labelled screenshots.  Usage: python -m scrabble_vision.train"""
from __future__ import annotations
import json, sys, os
import cv2
import numpy as np
from .pipeline import analyze
from .glyphs import crop_tile, extract_ink, letter_feature, digit_feature, tile_polarity
from .recognizer import Recognizer
from . import synth


def load_labels(path):
    return {k: v for k, v in json.load(open(path)).items() if not k.startswith("_")}


def collect(labels_path, img_dir, only=None, skip=None):
    """Return one dict per labelled tile with its raw ink masks (for training / cross-validation)."""
    L = load_labels(labels_path)
    rows = []
    for name, spec in L.items():
        if (only and name not in only) or (skip and name in skip):
            continue
        img = cv2.imread(os.path.join(img_dir, name))
        grid, mask, info, cells, slots = analyze(img)
        by = {(c.r, c.c): c for c in cells}
        for r, c, letter, value, ink in spec["board"]:
            cell = by[(r, c)]
            assert cell.state == "tile" and cell.ink == ink, (name, r, c, cell.state, cell.ink, ink)
            ti = extract_ink(crop_tile(img, cell.box), ink)
            rows.append(dict(img=name, where="board", letter=letter, value=value, ink=ink, glyph=ti, zoom=round(grid.pitch_x)))
        for i, (letter, value) in enumerate(spec["rack"]):
            crop = crop_tile(img, slots[i])
            ink = tile_polarity(crop)
            rows.append(dict(img=name, where="rack", letter=letter, value=value, ink=ink, glyph=extract_ink(crop, ink), zoom=0))
        if "extra" in spec:
            crop = crop_tile(img, info["extra_tile"])
            ink = tile_polarity(crop)
            rows.append(dict(img=name, where="extra", letter=spec["extra"][0], value=spec["extra"][1], ink=ink,
                             glyph=extract_ink(crop, ink), zoom=0))
    return rows


def build_recognizer(rows) -> Recognizer:
    LX, Ly, Ls, DX, Dy, Ds = [], [], [], [], [], []
    caps, digs = [], []
    for r in rows:
        ti = r["glyph"]
        if ti.letter is not None and r["letter"] != "?":
            LX.append(letter_feature(ti.letter)); Ly.append(r["letter"]); Ls.append("real")
            caps.append(ti.letter.shape[0])
        vs = str(r["value"]) if r["value"] is not None else ""
        if vs and len(vs) == len(ti.digits):
            for ch, dm in zip(vs, ti.digits):
                DX.append(digit_feature(dm)); Dy.append(ch); Ds.append("real"); digs.append(dm.shape[0])
    cap_h, dig_h = float(np.median(caps)), float(np.median(digs))
    for ch, f in synth.synthetic_letters(cap_h):
        LX.append(f); Ly.append(ch); Ls.append("synthetic")
    for ch, f in synth.synthetic_digits(dig_h):
        DX.append(f); Dy.append(ch); Ds.append("synthetic")
    return Recognizer(dict(letter_X=np.array(LX, np.float32), letter_y=np.array(Ly), letter_src=np.array(Ls),
                           digit_X=np.array(DX, np.float32), digit_y=np.array(Dy), digit_src=np.array(Ds)))


if __name__ == "__main__":
    here = os.path.dirname(os.path.dirname(__file__))
    rows = collect(os.path.join(here, "tests", "labels.json"), sys.argv[1] if len(sys.argv) > 1 else os.path.join(here, "tests", "fixtures"))
    rec = build_recognizer(rows)
    out = os.path.join(here, "scrabble_vision", "templates.npz")
    rec.save(out)
    print("saved", out, "letters:", len(rec.L["letter_y"]), "digits:", len(rec.D["digit_y"]))
