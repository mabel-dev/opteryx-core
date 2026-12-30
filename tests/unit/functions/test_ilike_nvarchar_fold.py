"""ILIKE on NVARCHAR folds each letter to its Unicode lowercase, one character to one.

U+0130 and the Kelvin sign U+212A lowercase to ASCII and are left alone: the parquet page
search relies on no letter folding into ASCII (docs/PARQUET_PAGE_SEARCH_CI_DESIGN.md).
"""

import os
import struct
import sys
import unicodedata

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx.compiled.vector_ops import compile_like_any

UNFOLDED = {"\u0130", "\u212a"}
CHARACTERS = [chr(cp) for cp in range(1, 0x110000) if not 0xD800 <= cp < 0xE000 and chr(cp) not in "%_"]
LETTERS = [c for c in CHARACTERS if c.lower() != c and c not in UNFOLDED]
# Letters whose lowercase takes a different number of UTF-8 bytes.
WIDTH_CHANGERS = [c for c in LETTERS if len(c.encode()) != len(c.lower().encode())]

pytestmark = pytest.mark.skipif(
    unicodedata.unidata_version != "16.0.0", reason="the fold is Unicode 16; this Python's data is not"
)


def _columns(sql):
    """The result, one list per column."""
    names, columns = None, None
    for morsel in opteryx.session().execute_to_morsels(sql):
        if columns is None:
            names, columns = morsel.column_names, [[] for _ in morsel.column_names]
        for name, values in zip(names, columns):
            values.extend(morsel.column(name).to_pylist())
    return columns


def _holds(subject, predicate, kind="NVARCHAR"):
    ((answer,),) = _columns(f"SELECT s {predicate} AS r FROM (SELECT CAST('{subject}' AS {kind}) AS s) AS t")
    return answer


def _folded_pattern(text, utf8):
    """What compile_like_any folded the pattern `text` to: the blob's one exact literal."""
    blob = compile_like_any([text], True, utf8=utf8)
    count, length = struct.unpack_from("<II", blob, 4)
    assert count == 1
    return blob[12 : 12 + length]


def test_every_character_folds_as_python_lowercases_it():
    expected = "".join(c if c in UNFOLDED else c.lower() for c in CHARACTERS)
    assert _folded_pattern("".join(CHARACTERS), utf8=True).decode() == expected
    assert len(LETTERS) == 1458 and len(WIDTH_CHANGERS) == 25


def test_ascii_fold_leaves_other_letters_alone():
    text = "".join(CHARACTERS).encode()
    assert _folded_pattern(text, utf8=False) == text.lower()


def test_every_letter_matches_its_lowercase_in_the_kernels():
    for start in range(0, len(LETTERS), 200):
        letters = LETTERS[start : start + 200]
        rows = ", ".join(f"('{c}', '{c.lower()}', '{c.lower()}%')" for c in letters)
        got = _columns(
            "SELECT CAST(u AS NVARCHAR) ILIKE CAST(l AS NVARCHAR) AS up, "
            "CAST(l AS NVARCHAR) ILIKE CAST(u AS NVARCHAR) AS down, "
            f"CAST(u AS NVARCHAR) ILIKE CAST(g AS NVARCHAR) AS glob FROM (VALUES {rows}) AS t(u, l, g)"
        )
        for answers in got:
            assert len(answers) == len(letters)
            wrong = [c for c, answer in zip(letters, answers) if answer is not True]
            assert not wrong, wrong


@pytest.mark.parametrize("upper", WIDTH_CHANGERS)
def test_width_changing_letters_match_in_every_form(upper):
    cases = []
    for subject, needle in ((upper, upper.lower()), (upper.lower(), upper)):
        cases += [
            (subject, needle),
            # the letter alone, with nothing to make up the length
            (subject, f"{needle}%"),
            (subject, f"%{needle}"),
            (subject, f"%{needle}%"),
            (f"{subject}b", f"{needle}%"),
            (f"b{subject}", f"%{needle}"),
            (f"b{subject}b", f"%{needle}%"),
            (f"b{subject}bb", f"b%{needle}b%"),
        ]
    subjects = ", ".join(f"CAST('{text}' AS NVARCHAR) AS s{i}" for i, (text, _) in enumerate(cases))
    for operator, expected in (
        ("ILIKE '{}'", True),
        ("NOT ILIKE '{}'", False),
        ("ILIKE ANY ('{}', 'zz')", True),
        ("ILIKE ALL ('{}', '%')", True),
    ):
        tests = ", ".join(f"s{i} {operator.format(p)} AS r{i}" for i, (_, p) in enumerate(cases))
        got = _columns(f"SELECT {tests} FROM (SELECT {subjects}) AS t")
        assert got == [[expected]] * len(cases), operator


@pytest.mark.parametrize(
    "subject, pattern, expected",
    [
        ("ĐẠI HỌC", "đại học", True),
        ("ԲԱՐԵՎ", "բարեվ", True),
        ("CAFÉ", "café", True),
        ("Ӂ", "ӂ", True),
        ("ӂ", "Ӄ", False),
        ("\u0130", "\u0130", True),
        ("\u0130", "i", False),
        ("\u212a", "k", False),
    ],
)
def test_nvarchar_ilike(subject, pattern, expected):
    assert _holds(subject, f"ILIKE '{pattern}'") is expected
    assert _holds(subject, f"ILIKE '%{pattern}%'") is expected
    assert _holds(subject, f"ILIKE ANY ('{pattern}', 'zz')") is expected


@pytest.mark.parametrize("kind", ["VARCHAR", "VARBINARY"])
def test_varchar_and_varbinary_fold_ascii_only(kind):
    """ILIKE ANY folds its patterns as the subject is folded, so it agrees with ILIKE."""
    for pattern, expected in (("%fÉ%", True), ("%fé%", False)):
        assert _holds("CAFÉ", f"ILIKE '{pattern}'", kind) is expected
        assert _holds("CAFÉ", f"ILIKE ANY ('{pattern}', 'zz')", kind) is expected


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
