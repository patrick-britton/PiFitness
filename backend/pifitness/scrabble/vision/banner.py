"""Read the round-modifier banner ('Start the Party', 'Heavy Hitter', ...) with Tesseract and turn
it into structured rules.  White text on a blue banner: threshold the white pixels, upscale, OCR."""
from __future__ import annotations
import logging
import re
import cv2
import numpy as np

logger = logging.getLogger(__name__)

try:
    import pytesseract
except Exception:          # pragma: no cover - OCR is optional at import time
    pytesseract = None


def _ocr(gray_white: np.ndarray, psm: int) -> str:
    # gray_white: 0/255 image with text WHITE; Tesseract likes dark text on white
    im = cv2.resize(255 - gray_white, None, fx=2.0, fy=2.0, interpolation=cv2.INTER_CUBIC)
    im = cv2.copyMakeBorder(im, 12, 12, 12, 12, cv2.BORDER_CONSTANT, value=255)
    try:
        return pytesseract.image_to_string(im, config=f"--psm {psm}").strip()
    except Exception as exc:
        logger.warning("Tesseract OCR unavailable for banner: %s", exc)
        return ""


def read_banner(img_bgr: np.ndarray, box):
    """box = (x1,y1,x2,y2) of the banner.  Returns (title, subtitle) raw OCR strings."""
    if pytesseract is None:
        return "", ""
    x1, y1, x2, y2 = [int(v) for v in box]
    sx = img_bgr.shape[1] / 1008.0
    h = y2 - y1
    hsv = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2HSV)
    white = ((hsv[..., 2] >= 225) & (hsv[..., 1] <= 45)).astype(np.uint8) * 255
    # title row: top ~45% of the banner, left of the icon;  subtitle: the rest, full width
    title = white[y1 + int(.10 * h):y1 + int(.47 * h), x1 + int(55 * sx):x2 - int(250 * sx)]
    sub = white[y1 + int(.50 * h):y2 - int(.05 * h), x1 + int(55 * sx):x2 - int(30 * sx)]
    return _ocr(title, 7), _ocr(sub, 6)
