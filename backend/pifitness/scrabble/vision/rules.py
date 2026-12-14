"""Turn the banner text into structured round rules.

The subtitle carries the details and OCRs reliably; the title is only used as a hint.
Anything not in the catalogue comes back as id='UNKNOWN' so the app can ask the user
instead of silently ignoring a rule.
"""
from __future__ import annotations
import re

# id, regex on the subtitle (case-insensitive), how it matters for move generation / scoring
_CATALOGUE = [
    ("KEY_LETTER", r"chose (?P<letter>[A-Z]) as the key letter",
     "Every play this round must use the key letter (the rainbow-ringed tile on the board)."),
    ("MIDDLE_BONUS", r"words that don'?t begin or end with the key letter score (?P<points>\d+) bonus points",
     "SCORING: a word that neither starts nor ends with the key letter (the rainbow tile's letter) gets +N bonus points."),
    ("LETTER_VALUE", r"letter (?P<letter>[A-Z]) is now worth (?P<value>\d+) points",
     "Point value of that letter changed; tile subscripts on screen already show it."),
    ("ALL_LETTERS_VALUE", r"all letters are worth (?P<value>\d+) points this round",
     "Every tile is worth this many points this round; subscripts on screen already show it."),
    ("LETTER_BONUS", r"letters (?P<letters>[A-Z][A-Za-z, ]*?) are worth (?P<extra>\d+) extra points",
     "Those letters score extra this round; subscripts on screen already show it."),
    ("ROUND_ONLY_TILE", r"got a letter (?P<letter>[A-Z]) to use this round only",
     "A bonus tile (clock icon, above the rack) that can be used this round only."),
    ("GIFT_TILE", r"gave everyone a letter (?P<letter>[A-Z])",
     "A bonus tile was added above the rack."),
    ("NEW_LETTER", r"added a new letter to your tray",
     "A bonus tile was added above the rack."),
    ("HOTSPOT", r"this square is now a \+(?P<points>\d+) bonus",
     "One square became a flat +N bonus (shown on the board)."),
    ("BLANK_LETTER", r"turned a letter blank", "One tray letter became a blank (shows as a 0 tile)."),
    ("SWAP_TILES", r"swapped (?P<n>\d+) tiles", "Tray tiles were swapped; the screenshot shows the new tray."),
    ("COPY_TRAY", r"copied (?P<who>.+?)'?s tray", "Tray was replaced by a copy of another player's tray."),
    ("DOUBLE_UNUSED", r"tiles you don't use this round will score\s+double",
     "STRATEGY: tiles you keep this round score double for the rest of the game (not part of this move's score)."),
    ("SHAKE_UP_WORD", r"added (?P<word>[A-Z]{3,}) to the board", "A word was added to the board."),
]
_AFFECTS_PLAY = {"KEY_LETTER": True}
_AFFECTS_SCORE = {"MIDDLE_BONUS": True, "HOTSPOT": True}


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", s.replace("\n", " ")).strip()


def parse_rules(title: str, subtitle: str):
    """Return a list of rule dicts (usually one)."""
    text = _clean(subtitle)
    low = text.lower()
    out = []
    for rid, pat, note in _CATALOGUE:
        m = re.search(pat, text, flags=re.I)
        if not m:
            continue
        params = {k: v for k, v in m.groupdict().items() if v is not None}
        if "letter" in params:
            params["letter"] = params["letter"].upper()
        if "value" in params:
            params["value"] = int(params["value"])
        for k in ("extra", "points", "n"):
            if k in params:
                params[k] = int(params[k])
        if "letters" in params:
            # OCR sometimes reads a lone capital I as 'Il'/'l'
            toks = [t.strip() for t in re.split(r"[,\s]+|\band\b", params["letters"]) if t.strip()]
            params["letters"] = [("I" if t in ("Il", "lI", "l", "I") else t.upper()) for t in toks if len(t) <= 2]
        out.append(dict(id=rid, title=_clean(title), text=text, params=params, note=note,
                        affects_play=_AFFECTS_PLAY.get(rid, False), affects_score=_AFFECTS_SCORE.get(rid, False)))
        break
    if not out and text:
        out.append(dict(id="UNKNOWN", title=_clean(title), text=text, params={}, affects_play=False, affects_score=False,
                        note="Unrecognised round modifier - please check the rule manually."))
    return out
