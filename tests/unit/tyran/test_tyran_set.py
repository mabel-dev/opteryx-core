"""tyran pattern sets: one walk answers which of several patterns match.

`compile_set` builds one byte-DFA over up to 31 patterns; `RegexSet.match_mask`
returns the bitmask of the patterns that match the WHOLE subject. The oracle is
tyran itself: each pattern compiled alone as `^(?:p)$` must agree with its bit.
"""

import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

import tyran

HEX = rb"[0-9a-fA-F]{1,4}"
PATTERNS = [
    rb"https?://[^\s/]+[^\s]*",
    rb"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}",
    rb"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
    rb"(?:\d{1,3}\.){3}\d{1,3}",
    rb"(?:" + HEX + rb":){7}" + HEX + rb"|(?:" + HEX + rb"(?::" + HEX + rb")*)?::(?:" + HEX + rb"(?::" + HEX + rb")*)?",
    rb"[0-9A-Fa-f]{2}(?:[:-][0-9A-Fa-f]{2}){5}",
    rb"CVE-\d{4}-\d{4,7}",
    rb"CWE-\d{1,5}",
    rb"GHSA(?:-[23456789cfghjmpqrvwx]{4}){3}",
    rb"v?\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?",
    rb"(?s)\s*(?:\{.*\}|\[.*\])\s*",
    rb"[^\s,]+(?:, ?[^\s,]+)+",
    rb"[^\t]+(?:\t[^\t]+)+",
]

SAMPLES = [
    b"",
    b"CVE-2024-1234567",
    b"CVE-1999-0001",
    b"CWE-79",
    b"CWE-79,CWE-89",
    b"CWE-79, CWE-89",
    b"GHSA-xxxx-yyyy-zzzz",
    b"GHSA-2c8h-mmvx-q9qw",
    b"https://nvd.nist.gov/vuln/detail/CVE-2024-1",
    b"https://a.com/x,https://b.com/y",
    b"HTTPS://EXAMPLE.COM",
    b"x@y.io",
    b"550e8400-e29b-41d4-a716-446655440000",
    b"10.0.0.1",
    b"::1",
    b"fe80::1ff:fe23:4567:890a",
    b"2001:0db8:85a3:0000:0000:8a2e:0370:7334",
    b"12:30:45",
    b"00:1A:2b:3C:4d:5E",
    b"00-1a-2b-3c-4d-5e",
    b"1.2.3",
    b"v10.0.0-rc.1+build.5",
    b'{"a": 1}',
    b"[1, 2, 3]",
    b'{\n  "a": 1\n}',
    b"a\tb\tc",
    b"Smith, John",
    b"The quick brown fox, which was quick, jumped.",
    b"Earth",
]


def _oracle(subject: bytes) -> int:
    mask = 0
    for i, pattern in enumerate(PATTERNS):
        single = tyran.Regex(tyran.compile(b"^(?:" + pattern + b")$", match_only=True))
        if single.is_match(subject):
            mask |= 1 << i
    return mask


@pytest.fixture(scope="module")
def regex_set():
    return tyran.RegexSet(tyran.compile_set(PATTERNS))


def test_the_set_fits_and_reports_its_shape(regex_set):
    assert regex_set.pattern_count == len(PATTERNS)
    assert 0 < regex_set.state_count <= 1024


@pytest.mark.parametrize("subject", SAMPLES)
def test_each_bit_agrees_with_the_pattern_alone(regex_set, subject):
    assert regex_set.match_mask(subject) == _oracle(subject)


def test_random_subjects_agree_with_the_patterns_alone(regex_set):
    rng = random.Random(20261209)
    alphabet = b"0123456789abcdefABCDEF:.-,@/ \t{}[]\"vCVEWGHShtps\n"
    for _ in range(400):
        subject = bytes(rng.choice(alphabet) for _ in range(rng.randint(0, 24)))
        assert regex_set.match_mask(subject) == _oracle(subject), subject


def test_values_can_match_several_patterns(regex_set):
    mask = regex_set.match_mask(b"https://a.com/x,https://b.com/y")
    assert mask == (1 << 0) | (1 << 11)


def test_case_insensitive_patterns_join_a_set():
    regex_set = tyran.RegexSet(tyran.compile_set([rb"(?i)cve-\d+", rb"CVE-\d+", rb"(?i)[a-c]+", rb"a(?i)b"]))
    for subject, mask in (
        (b"CVE-1", 0b0011), (b"cVe-1", 0b0001), (b"aBC", 0b0100), (b"aB", 0b1100), (b"AB", 0b0100), (b"d", 0),
    ):
        assert regex_set.match_mask(subject) == mask, subject


def test_outer_anchors_change_nothing():
    plain = tyran.RegexSet(tyran.compile_set([rb"CVE-\d+"]))
    anchored = tyran.RegexSet(tyran.compile_set([rb"^CVE-\d+$"]))
    for subject in (b"CVE-1", b"xCVE-1", b"CVE-1x", b""):
        assert plain.match_mask(subject) == anchored.match_mask(subject)
    assert plain.match_mask(b"xCVE-1") == 0


@pytest.mark.parametrize(
    "patterns",
    [
        [],
        [rb"a"] * 32,
        [rb"a\bb"],
        [rb"(unclosed"],
        [b"caf\xc3\xa9"],
    ],
)
def test_refused_sets_raise(patterns):
    with pytest.raises(ValueError):
        tyran.compile_set(patterns)


def test_a_set_too_large_is_refused():
    # Each of these alone is small; together their counted repeats multiply.
    patterns = [rb"[a-z]{%d}x[a-z]{%d}" % (n, 30 - n) for n in range(1, 31)]
    with pytest.raises(ValueError, match="states"):
        tyran.compile_set(patterns)


def test_a_blob_that_is_not_a_set_is_refused():
    with pytest.raises(ValueError):
        tyran.RegexSet(tyran.compile(rb"abc", match_only=True))
    with pytest.raises(ValueError):
        tyran.RegexSet(b"\x04\x01\x01\x00")
