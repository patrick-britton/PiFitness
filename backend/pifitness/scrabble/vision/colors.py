"""Colour classes shared by several modules (OpenCV HSV: H 0-179, S/V 0-255)."""
import numpy as np


def boardlike_mask(hsv: np.ndarray) -> np.ndarray:
    """Pixels that look like an empty board square: plain blue, pastel premium colours, or the
    grey-blue label text printed on them."""
    H, S, V = (hsv[..., i].astype(np.int16) for i in range(3))
    plain = (H >= 98) & (H <= 110) & (S >= 85) & (S <= 175) & (V >= 165)
    pastel = (S >= 25) & (S <= 95) & (V >= 200) & (((H >= 85) & (H <= 135)) | ((H >= 160) & (H <= 179)))
    text = (V >= 120) & (V <= 205) & (S <= 140) & (H >= 85) & (H <= 135)
    return plain | pastel | text


def rack_blue_mask(hsv: np.ndarray) -> np.ndarray:
    """The saturated blue behind the rack tiles."""
    H, S, V = (hsv[..., i].astype(np.int16) for i in range(3))
    return (H >= 98) & (H <= 118) & (S >= 110) & (V >= 90)
