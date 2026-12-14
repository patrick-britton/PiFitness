"""In-memory CSW24 Scrabble dictionary with O(1) word and prefix-bitmask lookups."""

from __future__ import annotations

import gzip
from pathlib import Path
import threading

_WORD_BIT = 1 << 26
_CHILDREN_MASK = _WORD_BIT - 1
_WORDS_PATH = Path(__file__).with_name("csw_words.txt.gz")


class ScrabbleDictionary:
    """Fast in-memory Collins Scrabble Words dictionary.

    Stores the full uppercase word set for O(1) membership checks and a
    prefix -> 27-bit mask table where bits 0..25 represent valid next letters
    ``A``..``Z`` and bit 26 marks whether the prefix itself is a valid word.
    """

    def __init__(self, words: frozenset[str], prefixes: dict[str, int]) -> None:
        self._words = words
        self._prefixes = prefixes

    @classmethod
    def from_gzip(cls, path: Path = _WORDS_PATH) -> ScrabbleDictionary:
        """Load newline-delimited uppercase words from a gzipped text file."""
        word_list: list[str] = []
        prefixes: dict[str, int] = {}

        with gzip.open(path, "rt", encoding="ascii") as handle:
            for raw in handle:
                word = raw.strip().upper()
                if not word:
                    continue
                word_list.append(word)
                prefixes[word] = prefixes.get(word, 0) | _WORD_BIT
                for idx in range(len(word)):
                    prefix = word[:idx]
                    bit = 1 << (ord(word[idx]) - 65)
                    prefixes[prefix] = prefixes.get(prefix, 0) | bit

        return cls(frozenset(word_list), prefixes)

    @property
    def word_count(self) -> int:
        """Return the number of valid words in the dictionary."""
        return len(self._words)

    def has_word(self, word: str) -> bool:
        """Return True when ``word`` is a valid CSW dictionary word."""
        if not word:
            return False
        return word.upper() in self._words

    def has_prefix(self, prefix: str) -> bool:
        """Return True when ``prefix`` is a word or prefix of at least one word."""
        return prefix.upper() in self._prefixes

    def children_mask(self, prefix: str) -> int:
        """Return the 26-bit A..Z bitmask of valid next letters after ``prefix``."""
        return self._prefixes.get(prefix.upper(), 0) & _CHILDREN_MASK

    def children(self, prefix: str) -> tuple[str, ...]:
        """Return valid single-letter extensions ``A``..``Z`` after ``prefix``."""
        mask = self.children_mask(prefix)
        if not mask:
            return ()
        return tuple(chr(65 + idx) for idx in range(26) if mask & (1 << idx))


_DICTIONARY: ScrabbleDictionary | None = None
_LOCK = threading.Lock()


def get_dictionary() -> ScrabbleDictionary:
    """Return the process-wide singleton ``ScrabbleDictionary`` instance."""
    global _DICTIONARY
    if _DICTIONARY is None:
        with _LOCK:
            if _DICTIONARY is None:
                _DICTIONARY = ScrabbleDictionary.from_gzip()
    return _DICTIONARY
