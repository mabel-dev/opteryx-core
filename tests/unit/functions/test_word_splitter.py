"""The terms a text index stores (src/cpp/word_splitter.hpp)."""

import os
import random
import re
import sys
import unicodedata

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

from opteryx.compiled.nanobind.vectors import search_words, split_words


def terms(text):
    return [t.decode("utf-8") for t in split_words(text.encode("utf-8"))]


@pytest.mark.parametrize(
    "text, expected",
    [
        ("", []),
        (" \t\n--- ...", []),
        ("Disk failure, DISK!", ["disk", "failure", "disk"]),
        ("don't", ["don", "t"]),
        # words joined by a single '-', '.' or '_': the whole string, then each word
        ("zero-day user_id", ["zero-day", "zero", "day", "user_id", "user", "id"]),
        ("CVE-2026-10039", ["cve-2026-10039", "cve", "2026", "10039"]),
        ("10.0.0.1", ["10.0.0.1", "10", "0", "0", "1"]),
        ("a-b.c_d", ["a-b.c_d", "a", "b", "c", "d"]),
        ("It failed. Then... a._b", ["it", "failed", "then", "a", "b"]),
        ("-a b- c--d e - f", ["a", "b", "c", "d", "e", "f"]),
        ("a-b--c", ["a-b", "a", "b", "c"]),
        # truncation, at 16 characters
        ("a" * 16, ["a" * 16]),
        ("a" * 17, ["a" * 16]),
        ("getElementsByTagNameNS", ["getelementsbytag"]),
        ("CVE-2026-1234567", ["cve-2026-1234567", "cve", "2026", "1234567"]),
        ("authentication-bypass", ["authentication-b", "authentication", "bypass"]),
        ("123e4567-e89b-12d3-a456-426614174000", ["123e4567-e89b-12", "123e4567", "e89b", "12d3", "a456", "426614174000"]),
        # characters, not bytes
        ("É" * 17, ["é" * 16]),
        ("\U00010400" * 17, ["\U00010428" * 16]),
        # composed and decomposed spellings are one term; marks stay inside words
        ("Caf\u00e9 Cafe\u0301", ["café", "café"]),
        ("हिन्दी", ["हिन्दी"]),
        ("ПРИВЕТ-Мир", ["привет-мир", "привет", "мир"]),
        ("naïve“quoted”—dash", ["naïve", "quoted", "dash"]),
        ("ĐẠI HỌC", ["đại", "học"]),
        ("İstanbul", ["istanbul"]),
    ],
)
def test_terms(text, expected):
    assert terms(text) == expected


@pytest.mark.skipif(unicodedata.unidata_version != "16.0.0", reason="the tables are Unicode 16")
def test_every_letter_is_lowercased():
    letters = [chr(cp) for cp in range(0x110000) if unicodedata.category(chr(cp))[0] == "L"]
    wrong = [
        c for c in letters
        if unicodedata.normalize("NFC", c) == c and terms(c) != [c.lower()[0]]
    ]
    assert not wrong


def test_invalid_utf8_separates_words():
    assert split_words(b"ab\xffcd \xc3") == [b"ab", b"cd"]
    # the end of a buffer cuts a character short
    assert split_words(b"ab\xe2\x82") == [b"ab"]


def _reference(text):
    """The rules again, over Python's Unicode data."""
    text = unicodedata.normalize("NFC", text)
    kept = "".join(c if c in "-._" or unicodedata.category(c)[0] in "LNM" else " " for c in text)
    out = []
    for joined in re.findall(r"[^ ._-]+(?:[._-][^ ._-]+)*", kept):
        words = re.split("[._-]", joined)
        out += [t.lower()[:16] for t in ([joined] if len(words) > 1 else []) + words]
    return out


def test_fuzz_matches_reference():
    rng = random.Random(0)
    alphabet = "abcXYZ019----  .,_'éÉñÑßжЖהア漢\u0301\u200b\U0001f600"
    for _ in range(20000):
        text = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 60)))
        assert terms(text) == _reference(text), repr(text)


def test_a_star_after_a_searched_word_leaves_it_open():
    def terms(text):
        return [found for _, found, _ in search_words(text.encode("utf-8"))]

    assert terms("Fail* red") == [[b"fail*"], [b"red"]]
    assert terms("cve-* cve-2026*") == [[b"cve-*"], [b"cve-2026*"]]
    assert terms("fail * *red") == [[b"fail"], [b"red"]]
    # 15 characters leave room; at 16 the stored term is already as long as it gets.
    assert terms("a" * 15 + "*") == [[b"a" * 15 + b"*"]]
    assert terms("a" * 16 + "*") == terms("a" * 17 + "-*") == [[b"a" * 16]]
    assert terms("a" * 15 + "-*") == [[b"a" * 15 + b"-"]]
    assert terms("authentication-byp*") == [[b"authentication-b", b"authentication", b"byp*"]]
    assert terms("authentication-bypass-*") == [[b"authentication-b", b"authentication", b"bypass"]]
    assert split_words(b"fail*") == [b"fail"]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__])
