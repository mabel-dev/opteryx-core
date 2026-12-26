"""tyran regex engine: differential tests against RE2, plus the refusals.

PyArrow's regex kernels are RE2, and on binary arrays they run it in byte
(Latin-1) mode — the same contract as tyran, so they are the reference for
"RE2 answers". PyArrow is a test-only dependency here.
"""

import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "..", "..", ".."))

import pyarrow
import pyarrow.compute
import pytest

import tyran

# fmt: off
PATTERNS = [
    # literals, classes, dot
    "a", "abc", "[aeiou]", "[^aeiou]", "[a-c]+", "a.c", ".", ".*", ".+", r"\d+", r"\w+", r"\s+",
    r"\D", r"\W+", r"\S+", "[[:alpha:]]+", "[[:digit:][:space:]]", r"\.", r"a\|b", r"\x61",
    # anchors and boundaries
    "^a", "a$", "^abc$", "^", "$", "^$", r"\Aab", r"c\z", r"\bab", r"ab\b", r"\B", r"\b",
    "(?m)^a", "(?m)a$", "(?m)^$", "(?m)^.*$",
    # alternation: the first alternative that matches wins
    "a|ab", "ab|a", "a|b|c", "(a|ab)(c|bcd)", "(a|ab)(c|bcd)(d*)", "abc|", "|abc", "(|a)+",
    # repetition, greedy and lazy
    "a*", "a+", "a?", "a*?", "a+?", "a??", "a{2}", "a{2,}", "a{1,3}", "a{1,3}?", "(ab)*",
    "(ab)+c", "a*b*", "(a*)*", "(a*)+", "(a+)*", "(a|b)*c", "(a*?)*", "(a?)*?b", "x*", "(?U)a+",
    "(?U)a+?", "b.*c", "b.*?c", "<.*>", "<.*?>", "(a+)(b+)?", "(a)|(b)", "((a)|(b))+",
    # groups
    "(a)(b)(c)", "(?:ab)+", "(a(b(c)))", "(?P<x>a+)(?P<y>b+)", "(a)?b", "(a)*b", "(a|(b))c",
    # flags
    "(?i)abc", "(?i)[a-c]+", "(?i:a)b", "(?s).", "(?s)a.c", "a(?i)b", "(?i)a(?-i)b",
    # a folded letter whose lower case another alternative already added
    "a|(?i:a)", "(?i:a)|a", "[ab]|(?i:b)", "(a|(?i:a))$", "a|b|(?i:[a-c])",
    # case-insensitive on the table tier, with and without a literal to look for first
    "(?i)ab.*c", "(?i)[ab]+c$", "(?i)^ab", "(?i)a@|b", "(?i:ab)c", "A(?i)bc", "(?i)xyz+", "(?i)(ab|bc)",
    # the shapes SQL users write
    r"^https?://(?:www\.)?([^/]+)/.*$", r"[?&]id=([^&]*)", r"^\s+|\s+$", "^0+",
    r"(\d{4})-(\d{2})-(\d{2})", r"\?.*$", "[^a-zA-Z0-9]",
    # text every match has at a fixed place, at its start or further in
    "ab(.)", "[ab]bc", "[^a]ab(c?)", r"\bab+", "a(bc)", "(?m)^ab", "abc|abd", "[ab][ab]bc(.*)",
    # tried at offset 0 only: one walk (find_onepass_first), greedy, lazy and with
    # assertions deciding where the match stops
    "^([^/]+)", "^(a+)(b?)", "^(a)?(b)?(c)?", "^a+?", "^(a|b)*c", r"^([a-z]+)\b", "^(ab)*", "^a*$", "^[^X]*XB",
    # and by the ordered DFA, then a search of the match: not one-pass
    "^(.*)b", "^(.*?)b", "^(a|ab)(c|bcd)", "^(?:[a-c]+)?([a-c]+)", "^(a*)(a*)",
    # settled from the end of the subject (Program::from_end, the reversed table)
    # ... with a tail that can run back over the whole subject
    "/([^/]*)$", "[0-9]+b[^ ]*$", "ab.*$", "a(.*)$", "(?s)b(.*)$", "[ab]+c.*$", ".*$", "[^\\n]*$",
    "[ab]+$", "a|b$", "(a|b)$", "(a|ab)(c|bcd)$", "(a+)(b?)$", "a.{2}$", "a*b$", "(?:a|)b?$", "(b|a)*c$",
    "[ab]+?$", "(a)|(b)$", "a.*[bc]$", "(?s)a.$", "x?$",
    "[^a]*$", "a[^b]*$", "(a.*)$", "b(?s).*.$",
    # assertions inside the table: at the front, the back, the middle, one behind another,
    # in a loop, and read backwards
    r"\bab\b", r"\Bab\B", r"\bab|c\b", r"a\b.", r"a\B.", r"(?m)c$|^b", "(?m)a$\n^b", r"\b^.{2,}a", r"(?m)^\b",
    r"(?m)\b$", "(^a|b$)", r"(?:\ba|b)+c", r"\bab$", r"\b[ab]+$", "(?m)^[ab]*$\n?b", r"\b\B", r"(?i)\bab\b",
    # the literal more than once, with the first place it occurs no match
    "abc[^a]a", "[ab]?abX", "(?i)[^b]abc.*A", r"\babc\b.*1",
    # one walk from each place the text at the front occurs (find_leading)
    "ab([^c]*)c", "ab([^c]*)X", "<([^>]*)>", "a([bc]*)(X?)", "[ab]bc(a?)", "(?i)ab([^c]*)c", "(?i)[^b]bc(a*)",
    # text looked for in either case, away from the front
    "(?i)[a-c]+bc", "(?i)[^a]*xb", "(?i)(a|b)+ab(c?)",
]
# fmt: on

HAND_SUBJECTS = [
    "", "a", "b", "abc", "aaa", "ab", "ba", "abcd", "aXc", "a\nc", "\n", "a\n", "\na", "ABC", "aBc",
    "ab ab", "  padded  ", "<a><b>", "aab", "abab", "abcabc", "xyz", "0042", "2026-12-08",
    "http://www.example.com/path?id=7&x=1", "https://example.com/", "a b\tc\nd", "a_b c-d",
    "line one\nline two\n", "aaab", "bbbc", "c",
    # longer than the 16 bytes the vector searches take at a time
    "xxxxxxxxxxxxxxxxxxxxabc", "abcxxxxxxxxxxxxxxxabcxxxxxxxxxxxxxxxxxxxABCxxabd", "ab" * 20 + "c", "b" * 17 + "ab\n" * 9,
]


def _subjects():
    rng = random.Random(20261208)
    generated = [
        "".join(rng.choice("abc\n XB1<>") for _ in range(rng.randrange(0, 12))) for _ in range(250)
    ]
    return [s.encode() for s in HAND_SUBJECTS + generated]


SUBJECTS = _subjects()
ARRAY = pyarrow.array(SUBJECTS, type=pyarrow.binary())


@pytest.mark.parametrize("pattern", PATTERNS)
def test_is_match_agrees_with_re2(pattern):
    regex = tyran.Regex(tyran.compile(pattern.encode()))
    expected = pyarrow.compute.match_substring_regex(ARRAY, pattern=pattern).to_pylist()
    actual = [regex.is_match(subject) for subject in SUBJECTS]
    assert actual == expected


# fmt: off
MATCH_TIERS = [
    # literals joined by `.*` / `.+`: the literal program
    ("abc", "literal-program"), ("^abc", "literal-program"), ("abc$", "literal-program"),
    ("^abc$", "literal-program"), ("a.*c", "literal-program"), ("^a.+c$", "literal-program"),
    ("^a.*$", "literal-program"), ("a.*b.*c", "literal-program"), ("ab.*$", "literal-program"),
    # everything else a byte-DFA can hold: the table
    ("[aeiou]", "table"), ("a|ab", "table"), ("(a|ab)(c|bcd)", "table"), ("(?s)a.c", "table"),
    ("a{1,3}", "table"), (r"\d+", "table"), ("^$", "table"), ("^", "table"), (".*", "table"),
    ("a.{3}$", "table"), ("abc|", "table"), ("é", "literal-program"), (r"\xff+", "table"),
    # ... assertions inside the pattern too, but no huge DFA
    (r"\bab", "table"), ("(?m)^a", "table"), ("(?i)abc", "table"), ("$", "general"),
    ("a.{12}b", "general"), ("a.{12}$", "table"), ("(^a|b)", "table"), ("a(?i)b", "table"),
]
# fmt: on


@pytest.mark.parametrize("pattern,tier", MATCH_TIERS)
def test_match_only_tiers(pattern, tier):
    regex = tyran.Regex(tyran.compile(pattern.encode(), match_only=True))
    assert regex.tier == tier
    expected = pyarrow.compute.match_substring_regex(ARRAY, pattern=pattern).to_pylist()
    assert [regex.is_match(subject) for subject in SUBJECTS] == expected
    if tier != "general":
        with pytest.raises(ValueError, match="matching only"):
            regex.extract(b"abc")


@pytest.mark.parametrize("pattern", PATTERNS)
def test_match_only_agrees_with_re2(pattern):
    regex = tyran.Regex(tyran.compile(pattern.encode(), match_only=True))
    expected = pyarrow.compute.match_substring_regex(ARRAY, pattern=pattern).to_pylist()
    assert [regex.is_match(subject) for subject in SUBJECTS] == expected


# The last iteration of these loops matches empty. tyran follows Perl, where that
# iteration ends the loop and sets group 1 to it; RE2 keeps the one before
# (docs/TYRAN_EMPTY_ITERATION_DESIGN.md, and test_empty_iteration_ends_the_loop).
EMPTY_LAST_ITERATION = {"(a*)*", "(a*)+"}


@pytest.mark.parametrize("pattern", PATTERNS)
def test_replace_agrees_with_re2(pattern):
    groups = tyran.Regex(tyran.compile(pattern.encode())).group_count
    templates = ["", "-", r"[\0]", r"\\\0\\"]
    if groups >= 1 and pattern not in EMPTY_LAST_ITERATION:
        templates += [r"<\1>", r"\1\1"]
    if groups >= 2:
        templates += [r"\2-\1", r"\0:\2"]
    for template in templates:
        regex = tyran.Regex(tyran.compile(pattern.encode(), template.encode()))
        expected = pyarrow.compute.replace_substring_regex(
            ARRAY, pattern=pattern, replacement=template
        ).to_pylist()
        actual = [regex.replace(subject) for subject in SUBJECTS]
        assert actual == expected, template


@pytest.mark.parametrize("pattern", PATTERNS)
def test_count_is_the_number_of_replacements(pattern):
    # \x01 never occurs in a subject, so replacing each match with it counts them.
    counter = tyran.Regex(tyran.compile(pattern.encode()))
    marker = tyran.Regex(tyran.compile(pattern.encode(), b"\x01"))
    for subject in SUBJECTS:
        assert counter.count(subject) == marker.replace(subject).count(b"\x01"), subject


@pytest.mark.parametrize(
    "pattern",
    [
        "(?P<g>a+)",
        "b(?P<g>.*)c",
        "b(?P<g>.*?)c",
        r"(?P<g>\w+) ",
        "(?P<g>a|ab)(?:c|bcd)",
        r"^https?://(?:www\.)?(?P<g>[^/]+)/",
        "(?P<g>a)?b",
        "(?P<g>x*)",
    ],
)
def test_extract_agrees_with_re2(pattern):
    regex = tyran.Regex(tyran.compile(pattern.encode()))
    expected = pyarrow.compute.extract_regex(ARRAY, pattern=pattern).to_pylist()
    for subject, row in zip(SUBJECTS, expected):
        actual = regex.extract(subject, 1)
        if row is None:
            assert actual is None and not regex.is_match(subject), subject
        else:
            # RE2 reports a group the match did not use as empty; tyran as None.
            assert (actual or b"") == row["g"], subject


def _re2_match_bounds(marked, subject):
    # Each match was replaced by \x01 match \x02; walk the output to recover its
    # (begin, end) in the subject. No subject holds \x01 or \x02.
    bounds, offset, i = [], 0, 0
    while i < len(marked):
        if marked[i] == 1:
            close = marked.index(2, i)
            bounds.append((offset, offset + close - i - 1))
            offset += close - i - 1
            i = close + 1
        else:
            offset += 1
            i += 1
    assert offset == len(subject)
    return bounds


@pytest.mark.parametrize("pattern", PATTERNS)
def test_findall_bounds_agree_with_re2(pattern):
    regex = tyran.Regex(tyran.compile(pattern.encode()))
    expected = pyarrow.compute.replace_substring_regex(
        ARRAY, pattern=pattern, replacement="\x01\\0\x02"
    ).to_pylist()
    for subject, marked in zip(SUBJECTS, expected):
        matches = regex.findall(subject)
        assert [m[0] for m in matches] == _re2_match_bounds(marked, subject), subject
        assert len(matches) == regex.count(subject)
        assert regex.search(subject) == (matches[0] if matches else None), subject


@pytest.mark.parametrize("pattern", PATTERNS)
def test_search_groups_agree_with_extract(pattern):
    regex = tyran.Regex(tyran.compile(pattern.encode()))
    for subject in SUBJECTS:
        found = regex.search(subject)
        if found is None:
            assert regex.extract(subject, 0) is None, subject
            continue
        assert len(found) == regex.group_count + 1
        for group, span in enumerate(found):
            text = regex.extract(subject, group)
            assert (None if span is None else subject[span[0] : span[1]]) == text, (subject, group)


def test_search_and_findall_hand_cases():
    regex = tyran.Regex(tyran.compile(rb"(\w+)=(\d+)?"))
    assert regex.search(b"zzz") is None
    assert regex.findall(b"zzz") == []
    assert regex.search(b"a=1 b=") == ((0, 3), (0, 1), (2, 3))
    assert regex.findall(b"a=1 b=") == [((0, 3), (0, 1), (2, 3)), ((4, 6), (4, 5), None)]
    # RE2's empty-match rule, as count and replace: no empty match right after a match.
    assert tyran.Regex(tyran.compile(b"x*")).findall(b"x") == [((0, 1),)]
    assert tyran.Regex(tyran.compile(b"b*")).findall(b"ab") == [((0, 0),), ((1, 2),)]
    with pytest.raises(ValueError, match="matching only"):
        tyran.Regex(tyran.compile(b"abc", match_only=True)).findall(b"abc")


def test_replace_hand_cases():
    def replace(pattern, template, subject):
        return tyran.Regex(tyran.compile(pattern, template)).replace(subject)

    assert replace(b"[aeiou]", b"_", b"Mercury") == b"M_rc_ry"
    assert replace(b"x*", b"-", b"abc") == b"-a-b-c-"
    assert replace(b"b*", b"-", b"ab") == b"-a-"
    assert replace(rb"(\d{4})-(\d{2})-(\d{2})", rb"\3/\2/\1", b"on 2026-12-08.") == b"on 08/12/2026."
    assert replace(b"(a)|(b)", rb"[\1\2]", b"abc") == b"[a][b]c"
    assert replace(b"zzz", b"-", b"abc") == b"abc"
    assert replace(b"a", rb"$1\\", b"a") == b"$1\\"
    # `^` is judged against the whole subject, not the rest after a match.
    assert replace(b"^a", b"-", b"aaa") == b"-aa"
    assert tyran.Regex(tyran.compile(b"^a")).count(b"aaa") == 1


def test_bytes_not_characters():
    e_acute = "é".encode()  # two bytes
    assert tyran.Regex(tyran.compile(e_acute)).is_match(b"caf" + e_acute)
    assert tyran.Regex(tyran.compile(b"^.$")).is_match(e_acute) is False
    assert tyran.Regex(tyran.compile(b"^..$")).is_match(e_acute)
    assert tyran.Regex(tyran.compile(b"(?i)abc")).is_match(b"xABCx")


def test_extract_no_match_and_unused_group():
    regex = tyran.Regex(tyran.compile(b"(a)|(b)"))
    assert regex.extract(b"xyz", 0) is None
    assert regex.extract(b"xbz", 0) == b"b"
    assert regex.extract(b"xbz", 1) is None
    assert regex.extract(b"xbz", 2) == b"b"
    with pytest.raises(ValueError, match="no group 3"):
        regex.extract(b"b", 3)


def test_groups_are_numbered_as_parsed():
    # Simplify copies a group under a counted repeat and drops one under {0};
    # the group count is RE2's, from the pattern as written.
    regex = tyran.Regex(tyran.compile(b"(.){1,3}"))
    assert regex.group_count == 1
    assert regex.extract(b"xyz", 1) == b"z"
    with pytest.raises(ValueError, match="only 1 capture group"):
        tyran.compile(b"(.){1,3}", rb"\3")
    for pattern in (b"(a){0}(b)", b"(?:(a)){0}(b)", b"(a){0,0}?(b)"):
        regex = tyran.Regex(tyran.compile(pattern))
        assert regex.group_count == 2
        assert regex.extract(b"xb", 1) is None
        assert regex.extract(b"xb", 2) == b"b"
    assert tyran.Regex(tyran.compile(b"(a)(b){0}")).group_count == 2


def test_match_only_literal_with_a_newline():
    # The literal-program walker searches newline-free windows, so a literal
    # newline stays out of it.
    for pattern, subject in ((rb"\n-.*?/", b"\n-/"), (rb"(?:\n).+?a", b"\n+a"), (rb"\xe9\n.*ab", b"\xe9\nab")):
        assert tyran.Regex(tyran.compile(pattern, match_only=True)).is_match(subject), pattern


def test_table_reads_the_end_of_a_long_row_first():
    # A reversed table settles most long rows in their last 256 bytes, then looks for its
    # literal in the whole row, then walks all of it.
    regex = tyran.Regex(tyran.compile(rb"\.php[^/]*$", match_only=True))
    assert regex.tier == "table"
    for before in (0, 1, 250, 251, 252, 253, 255, 256, 257, 300, 5000):
        for after in (0, 1, 250, 251, 252, 253, 255, 256, 257, 300, 5000):
            subject = b"x" * before + b".php" + b"y" * after
            assert regex.is_match(subject), (before, after)
            assert not regex.is_match(subject + b"/"), (before, after)
            assert not regex.is_match(subject.replace(b".", b"/")), (before, after)


def test_general_tier_match_end_is_leftmost_first():
    # find runs the ordered DFA to the match end, then step 3 up to it: the DFA
    # cuts lower priority at a match, stops restarting once one is found, and
    # step 3 judges `$` against the whole subject, not the end it was given.
    for pattern, subject, first, count in (
        (rb"a|", b"xa", b"", 2),
        (rb"a$|a", b"ab", b"a", 1),
        (rb"b|bc", b"abc", b"b", 1),
        (rb"x*|a", b"ab", b"", 3),
        (rb"(?:a|ab)(?:c|bcd)", b"abcd", b"abcd", 1),
        # a thread left waiting only at `$` after the last byte still matches
        (rb"b$|c", b"ab", b"b", 1),
        (rb"a$|", b"xa", b"", 2),
    ):
        regex = tyran.Regex(tyran.compile(pattern))
        assert regex.tier == "general", pattern
        assert regex.extract(subject, 0) == first, pattern
        assert regex.count(subject) == count, pattern


def test_empty_iteration_ends_the_loop():
    # Perl's rule: an iteration that matches empty ends the loop, and its groups
    # count. RE2 has no consistent rule here; Go keeps looping. Expected = Perl.
    for pattern, subject, whole, group in (
        (rb"(?:|.+?)+-", b"a-b-", b"a-", None),
        (rb"(?:|.+?)*-", b"a-b-", b"a-", None),
        (rb"x(?:|.+?)*-", b"xa-b-", b"xa-", None),
        (rb"(?:|.+?){2,}-", b"a-b-", b"a-", None),
        (rb"(|.+?)+-", b"a-b-", b"a-", b""),
        (rb"(?:(?:|.+?)+|z)+-", b"a-b-", b"a-", None),
        (rb"x(?:|a+)*", b"xa", b"x", None),
        (rb"(?:|b)+", b"bb", b"", None),
        (rb"(?:b|)+", b"bb", b"bb", None),
        (rb"(a*)*", b"aa", b"aa", b""),
        (rb"(a*)+", b"aa", b"aa", b""),
        # unchanged: a body that cannot match empty, and bounded repeats
        (rb"(?:.+?|){2,}-", b"a-b-", b"a-b-", None),
        (rb"(?:|.+?){2}-", b"a-b-", b"a-", None),
        (rb"(a+)*", b"aa", b"aa", b"aa"),
    ):
        regex = tyran.Regex(tyran.compile(pattern))
        assert regex.tier == "general", pattern
        assert regex.extract(subject, 0) == whole, pattern
        if group is not None:
            assert regex.extract(subject, 1) == group, pattern


# fmt: off
@pytest.mark.parametrize("pattern,subject,groups,re2_agrees", [
    # a group keeps its value through iterations that skip it
    ("((a)|b)+", "ab", ["b", "a"], True),
    ("(?:(a)|(b)|)+", "ab", ["a", "b"], True),
    # Perl reports what an abandoned attempt captured: here `-`, matched after the loop
    ("(?:(.)|)*-", "a-", ["a"], True),
    ("(?:(.)|a*)+-", "a-", ["a"], True),
    ("(((.|a)|a*)){2,}b", "xba", ["", "", "x"], True),
    # the group around the empty last iteration is empty, as in Perl; the one
    # inside it keeps its value, as in RE2
    ("((.)|)*-", "a-", ["", "a"], False),
    ("((a)|b*)*-", "ab-", ["", "a"], False),
    ("((?:(a*).|a*))*-", "ab-ba", ["", "a"], False),
    ("(((.a*|a))|b??)*-", "bx-", ["", "x", "x"], False),
])
# fmt: on
def test_groups_of_a_loop_whose_body_can_match_empty(pattern, subject, groups, re2_agrees):
    regex = tyran.Regex(tyran.compile(pattern.encode()))
    numbers = range(1, regex.group_count + 1)
    assert [regex.extract(subject.encode(), n).decode() for n in numbers] == groups
    template = "|".join(rf"\{n}" for n in numbers)
    replaced = tyran.Regex(tyran.compile(pattern.encode(), template.encode())).replace(subject.encode())
    assert replaced.decode().startswith("|".join(groups))
    if re2_agrees:
        assert replaced.decode() == pyarrow.compute.replace_substring_regex(
            pyarrow.array([subject]), pattern=pattern, replacement=template
        )[0].as_py()


def test_general_tier_dfa_flushes_when_full():
    # `[ab]*a[ab]{12}c` needs ~8192 DFA states, twice the budget: the DFAs drop
    # their states and go on, and every answer still matches a backtracker's.
    import re

    rng = random.Random(11)
    no_c = bytes(rng.choice(b"ab") for _ in range(20000))
    subject = bytes(b if i % 200 != 199 else ord("c") for i, b in enumerate(no_c))
    pattern = rb"[ab]*a[ab]{12}c"
    regex = tyran.Regex(tyran.compile(pattern))
    assert regex.tier == "general"
    expected = re.findall(pattern, subject)
    assert regex.count(subject) == len(expected) > 0
    assert regex.extract(subject, 0) == expected[0]
    assert regex.is_match(subject)
    assert not regex.is_match(no_c)


def test_match_only_literal_trailing_plus_takes_a_byte():
    # `b.+$` needs a byte after the last b; the literal program once read it as `b.*$`.
    regex = tyran.Regex(tyran.compile(rb"b.+?$", match_only=True))
    assert regex.tier == "literal-program"
    assert not regex.is_match(b"b0\n\nb")
    assert regex.is_match(b"x\nbc")


def test_match_only_table_optional_group_around_a_loop():
    # The x+ loop jumps back to the group's first state; `?` must not make that
    # state an exit, or "bx" leaves the group without its `a`.
    regex = tyran.Regex(tyran.compile(rb"b(?:x+a)?c", match_only=True))
    assert regex.tier == "table"
    assert not regex.is_match(b"bxc")
    assert regex.is_match(b"bxxac")
    assert regex.is_match(b"bc")


def test_thread_list_search_after_a_skip():
    # Long enough that find leaves BitState for the thread-list simulation. After
    # the A thread dies at offset 1 the search skips to the next B; the \b it
    # tried at offset 1 must be tried again there.
    subject = b"Aa{B" + b"." * 50_000
    regex = tyran.Regex(tyran.compile(rb"A?\bB"))
    assert regex.count(subject) == 1
    assert regex.extract(subject, 0) == b"B"


@pytest.mark.parametrize(
    "pattern, message",
    [
        (rb"\pL+", "invalid regular expression"),
        (rb"[\p{Greek}]", "invalid regular expression"),
        ("[é]".encode(), "non-ASCII character inside"),
        ("[^aé]".encode(), "non-ASCII character inside"),
        ("(?i)café".encode(), "ASCII-only"),
        (b"(?=a)", "invalid regular expression"),
        (b"(?<!a)b", "invalid regular expression"),
        (rb"(a)\1", "invalid regular expression"),
        (b"a++", "invalid regular expression"),
        (b"(", "invalid regular expression"),
        (b"a{1001}", "invalid regular expression"),
        (b"((a{1000}){1000}){1000}", "invalid regular expression"),
        (b"[a-z]{1000}" * 101, "pattern too large"),  # instruction budget
        (b"(a)" * 1500, "pattern too large"),  # instructions x capture slots budget
    ],
)
def test_refused_patterns(pattern, message):
    with pytest.raises(ValueError, match=message):
        tyran.compile(pattern)


def test_non_ascii_outside_a_class_is_accepted():
    # `é]` is not in a class; `\[` and `\Q[\E` do not open one.
    for pattern in ("é]", r"\[é", r"\Q[\Eé", "[a]é", "[]a]é"):
        tyran.compile(pattern.encode())


@pytest.mark.parametrize(
    "template, message",
    [
        (rb"\1", "only 0 capture group"),
        (rb"\n", "unknown escape"),
        (b"trailing\\", "lone backslash"),
    ],
)
def test_refused_templates(template, message):
    with pytest.raises(ValueError, match=message):
        tyran.compile(b"a", template)


def test_malformed_blobs_are_refused():
    blob = tyran.compile(b"(a|b)+c", rb"\1")
    with pytest.raises(ValueError, match="malformed program"):
        tyran.Regex(b"")
    with pytest.raises(ValueError, match="malformed program"):
        tyran.Regex(blob[:-1])
    with pytest.raises(ValueError, match="malformed program"):
        tyran.Regex(b"XXXX" + blob[4:])
    # Every single-byte corruption is either refused or still safe to run.
    for index in range(len(blob)):
        corrupt = blob[:index] + bytes([blob[index] ^ 0xFF]) + blob[index + 1 :]
        try:
            regex = tyran.Regex(corrupt)
        except ValueError:
            continue
        regex.replace(b"abcabc")


def test_replace_needs_a_template():
    with pytest.raises(ValueError, match="without a replacement"):
        tyran.Regex(tyran.compile(b"a")).replace(b"a")


def test_long_subject_is_linear():
    # A backtracking engine never finishes this one.
    regex = tyran.Regex(tyran.compile(b"(a*)*b"))
    assert regex.is_match(b"a" * 20000) is False
    assert regex.is_match(b"a" * 20000 + b"b")


TIERS = [
    ("abc", "literal"), ("a", "literal"), (r"www\.", "literal"), (r"\x61b", "literal"),
    ("é", "literal"), ("[aeiou]", "class-run"), ("[^aeiou]", "class-run"), (r"\d", "class-run"),
    (r"\s+", "class-run"), ("[a-c]+", "class-run"), ("(?i)[a-c]+", "class-run"),
    # near misses stay on the general tier
    ("(?i)abc", "general"), ("(abc)", "general"), ("[a-c]*", "general"), ("[a-c]+?", "general"),
    ("^abc", "general"), ("abc|abd", "general"), ("[a]+", "general"), (".", "class-run"), ("(?s).", "general"),
]


def _as_general(blob):
    # Every program carries its instructions: clearing the tier runs them instead.
    return blob[:6] + b"\x01" + blob[7:28] + b"\x00\x00\x00\x00" + blob[32:]


@pytest.mark.parametrize("pattern,tier", TIERS)
def test_tier_choice_and_agreement_with_the_general_tier(pattern, tier):
    for template in ("", "-", r"[\0]", r"\\\0\\"):
        blob = tyran.compile(pattern.encode(), template.encode())
        fast = tyran.Regex(blob)
        general = tyran.Regex(_as_general(blob))
        assert fast.tier == tier and general.tier == "general"
        for subject in SUBJECTS:
            assert fast.replace(subject) == general.replace(subject), (template, subject)
            assert fast.count(subject) == general.count(subject), subject
            assert fast.is_match(subject) == general.is_match(subject), subject
            assert fast.extract(subject) == general.extract(subject), subject


STEP_TIERS = [
    (r"^https?://(?:www\.)?([^/]+)/.*$", "steps"), (r"(?s)^https?://([^/]+)/.*", "steps"),
    (r"^a?ab$", "steps"), (r"^(?:ab)?a?([^b]+)b.+$", "steps"), (r"^x([^,]+),([^,]+),.*$", "steps"),
    (r"^abc$", "steps"), (r"^a?b?c?.*$", "steps"),
    # near misses stay on the general tier
    (r"^https?://(?:www\.)?([^/]+)/.*", "general"), (r"^https?://([^/]+)/.*?$", "steps"),
    (r"(?i)^http://([^/]+)/.*$", "general"), (r"^a??b$", "general"), (r"^([^/]+)x$", "general"),
    (r"^([^/]+)$", "general"), (r"^abc", "general"), (r"^(a)?b$", "general"),
]
STEP_SUBJECTS = [
    b"", b"a", b"ab", b"aab", b"abab", b"b", b"abc", b"abcd", b"c", b"\n", b"a\n",
    b"http://example.com/", b"https://www.example.com/a/b", b"http://www./x", b"http:///",
    b"https://www.example.com/a\nb", b"https://example.com", b"http://w.example.com/x?y",
    b"httpss://example.com/", b"x1,2,", b"x1,2,3\n", b"x,2,", b"x1,,", b"x1,2", b"abx",
    b"abab b b", b"aaab\nb", "https://www.пример.рф/путь".encode(),
]


@pytest.mark.parametrize("pattern,tier", STEP_TIERS)
def test_step_tier_agrees_with_the_general_tier_and_re2(pattern, tier):
    groups = pattern.count("(") - pattern.count("(?")
    for template in ["", r"<\0>"] + [f"[\\{g}]" for g in range(1, groups + 1)]:
        blob = tyran.compile(pattern.encode(), template.encode())
        fast = tyran.Regex(blob)
        general = tyran.Regex(_as_general(blob))
        assert fast.tier == tier and general.tier == "general"
        array = pyarrow.array(STEP_SUBJECTS, pyarrow.binary())
        expected = pyarrow.compute.replace_substring_regex(
            array, pattern=pattern, replacement=template
        ).to_pylist()
        for subject, want in zip(STEP_SUBJECTS, expected):
            assert fast.replace(subject) == general.replace(subject) == want, (template, subject)
            assert fast.count(subject) == general.count(subject), subject
            assert fast.is_match(subject) == general.is_match(subject), subject
            assert fast.extract(subject) == general.extract(subject), subject


def _agrees_with_re2(pattern, subjects):
    array = pyarrow.array(subjects, pyarrow.binary())
    regex = tyran.Regex(tyran.compile(pattern.encode(), b"<\\0>"))
    assert [regex.replace(s) for s in subjects] == pyarrow.compute.replace_substring_regex(
        array, pattern=pattern, replacement=r"<\0>"
    ).to_pylist()
    # a count is the replacements made; pyarrow's own count differs on empty matches
    marker = b"<~match~>"
    marked = pyarrow.compute.replace_substring_regex(array, pattern=pattern, replacement=marker)
    assert [regex.count(s) for s in subjects] == [m.count(marker) for m in marked.to_pylist()]


@pytest.mark.parametrize("pattern", ["[0-9]", "[0-9]+", "[^0-9]+", "[0-9]x", "[A-Z0-9]+", "[\\x80-\\xff]+"])
def test_class_scans_around_the_vector_width(pattern):
    # runs and gaps of every length from 0 to 35, on both sides of 16 and 32
    subjects = [b"x" * gap + b"7" * run + b"x" * tail for gap in range(36) for run in range(36) for tail in (0, 1, 17)]
    _agrees_with_re2(pattern, subjects + [bytes(range(256)), bytes(range(256)) * 2])


@pytest.mark.parametrize("pattern", ["ab([^c]*)c", "(?i)ab([^c]*)c", "<([^>]*)>"])
def test_failed_walks_hand_over_to_the_dfa(pattern):
    # Each walk from the front text reads on and fails; past 256 bytes of that
    # (kMaxFailedWalk) the DFAs take over, with and without a match still to come.
    subjects = [b"ab" * n + end for n in (1, 60, 127, 128, 129, 300) for end in (b"", b"c", b"C", b"cabxc")]
    subjects += [b"<" * n + end for n in (1, 255, 256, 257, 600) for end in (b"", b">", b"x><y>")]
    _agrees_with_re2(pattern, subjects)


@pytest.mark.parametrize("pattern", ["[ab]*a[ab]{10}", "([ab]*a[ab]{10})?", "x[ab]*a[ab]{10}", r"\b[ab]*a[ab]{10}\b"])
def test_a_dfa_that_outgrows_its_rows(pattern):
    # 2^11 states: past 512 (kMaxWideStates) the rows are kept by byte class
    rng = random.Random(11)
    _agrees_with_re2(pattern, [bytes(rng.choice(b"aaabbbx ") for _ in range(400)) for _ in range(300)])


def test_past_the_lazy_dfa_budget_the_answer_is_unchanged():
    # [ab]*a[ab]{12} needs 2^13 DFA states, past the matcher's budget: it stops
    # using the DFA part-way through and must still answer as RE2 does.
    rng = random.Random(7)
    subjects = [bytes(rng.choice(b"ab") for _ in range(rng.randrange(0, 400))) for _ in range(300)]
    array = pyarrow.array(subjects, pyarrow.binary())
    pattern = "[ab]*a[ab]{12}"
    regex = tyran.Regex(tyran.compile(pattern.encode(), b"<\\0>"))
    assert [regex.is_match(s) for s in subjects] == pyarrow.compute.match_substring_regex(
        array, pattern=pattern
    ).to_pylist()
    assert [regex.replace(s) for s in subjects] == pyarrow.compute.replace_substring_regex(
        array, pattern=pattern, replacement=r"<\0>"
    ).to_pylist()


@pytest.mark.parametrize(
    "pattern,subject,expected",
    [
        # the required literal appears, but not where a match needs it
        (r"google\.(com|ru)", b"google.de and .com", False),
        (r"google\.(com|ru)", b"xx google.ru", True),
        ("a(bc)+d", b"bcbcd abcd", True),
        ("a(bc)+d", b"abcbc d", False),
        (r"^ab", b"xab", False),
        (r"ab$", b"abx", False),
        (r"ab$", b"xab", True),
    ],
)
def test_prefilter_and_dfa_paths(pattern, subject, expected):
    assert tyran.Regex(tyran.compile(pattern.encode())).is_match(subject) is expected
