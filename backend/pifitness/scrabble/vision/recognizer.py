"""Nearest-template letter / digit recognition.

Templates come from two places:
  * 'real'      - glyphs cropped from labelled screenshots (exact game font)
  * 'synthetic' - Poppins renderings, used for any letter/digit that no labelled
                  screenshot contains yet.  Lower trust: results using them are flagged.
"""
from __future__ import annotations
import numpy as np
from dataclasses import dataclass
from .glyphs import letter_feature, digit_feature

LETTERS = list("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
DIGITS = list("0123456789")


REAL_ACCEPT = 0.96     # best 'real' match must reach this to be trusted (tuned on 6 screenshots)
REAL_MARGIN = 0.02


@dataclass
class Result:
    label: str | None
    score: float          # cosine similarity of the best template (0-1)
    margin: float         # best minus best-of-other-label
    source: str           # 'real' | 'synthetic'
    confident: bool = True
    alts: tuple = ()      # runner-up labels, best first


class Recognizer:
    def __init__(self, data: dict):
        self.L = {k: data[k] for k in ("letter_X", "letter_y", "letter_src")}
        self.D = {k: data[k] for k in ("digit_X", "digit_y", "digit_src")}

    @classmethod
    def load(cls, path):
        z = np.load(path, allow_pickle=False)
        return cls({k: z[k] for k in z.files})

    def save(self, path):
        np.savez_compressed(path, **self.L, **self.D)

    @staticmethod
    def _rank(X, y, v):
        sims = X @ v
        per = {str(l): float(sims[y == l].max()) for l in np.unique(y)}
        return sorted(per.items(), key=lambda kv: kv[1], reverse=True)

    @classmethod
    def _best(cls, X, y, src, v) -> Result:
        real = np.asarray(src) == "real"
        rr = cls._rank(X[real], y[real], v) if real.any() else []
        # 1) a clear match against glyphs cropped from the real game: trust it
        if len(rr) >= 1:
            m = rr[0][1] - (rr[1][1] if len(rr) > 1 else 0.0)
            if rr[0][1] >= REAL_ACCEPT and m >= REAL_MARGIN:
                return Result(rr[0][0], rr[0][1], m, "real", True, tuple(l for l, _ in rr[1:3]))
        # 2) otherwise it may be a letter we have never seen: rank real + synthetic together
        ar = cls._rank(X, y, v)
        idx = np.where(y == ar[0][0])[0][np.argmax((X @ v)[y == ar[0][0]])]
        return Result(ar[0][0], ar[0][1], ar[0][1] - ar[1][1], str(src[idx]), False, tuple(l for l, _ in ar[1:3]))

    def letter(self, mask) -> Result:
        return self._best(self.L["letter_X"], self.L["letter_y"], self.L["letter_src"], letter_feature(mask))

    def digit(self, mask) -> Result:
        return self._best(self.D["digit_X"], self.D["digit_y"], self.D["digit_src"], digit_feature(mask))

    def value(self, digit_masks):
        """Return (value | None, min_score, needs_confirm).  needs_confirm is True when any digit
        was not a clear match against real glyphs (e.g. a digit we have no real sample of yet)."""
        if not digit_masks:
            return None, 0.0, False
        rs = [self.digit(m) for m in digit_masks]
        try:
            val = int("".join(r.label for r in rs))
        except ValueError:
            return None, 0.0, False
        return val, min(r.score for r in rs), any((not r.confident) for r in rs)
