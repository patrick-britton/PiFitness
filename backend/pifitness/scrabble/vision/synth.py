"""Render fallback templates with Poppins (close to the game's geometric sans).
Only needed when (re)building templates.npz - not at inference time."""
from __future__ import annotations
import numpy as np
import cv2
from PIL import Image, ImageDraw, ImageFont
from .glyphs import letter_feature, digit_feature

FONTS = ["/usr/share/fonts/truetype/google-fonts/Poppins-Medium.ttf",
         "/usr/share/fonts/truetype/google-fonts/Poppins-Bold.ttf"]


def _render(ch, font_path, target_h):
    # pick the point size whose rendering of ch (cap/digit height) == target_h
    size = 40
    for _ in range(8):
        f = ImageFont.truetype(font_path, size)
        l, t, r, b = f.getbbox("H")
        size = max(8, int(round(size * target_h / (b - t))))
    f = ImageFont.truetype(font_path, size)
    im = Image.new("L", (size * 3, size * 3), 0)
    ImageDraw.Draw(im).text((size, size), ch, font=f, fill=255)
    a = np.array(im)
    ys, xs = np.where(a > 127)
    return (a[ys.min():ys.max() + 1, xs.min():xs.max() + 1] > 127).astype(np.uint8) * 255


def _stroke_variants(mask):
    k = np.ones((3, 3), np.uint8)
    yield mask
    yield cv2.dilate(mask, k)                       # slightly bolder
    yield cv2.erode(mask, k)                        # slightly lighter


def synthetic_letters(cap_h):
    out = []
    for ch in "ABCDEFGHIJKLMNOPQRSTUVWXYZ":
        for fp in FONTS:
            for m in _stroke_variants(_render(ch, fp, cap_h)):
                if m.any():
                    out.append((ch, letter_feature(m)))
    return out


def synthetic_digits(digit_h):
    out = []
    for ch in "0123456789":
        for fp in FONTS:
            out.append((ch, digit_feature(_render(ch, fp, digit_h))))
    return out
