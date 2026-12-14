<p align="center"><img src="https://raw.githubusercontent.com/mabel-dev/tyran/main/icon.png" alt="tyran" width="180"></p>

# tyran

A small regex engine written for SQL engines. It is the regex engine of
[Opteryx](https://github.com/mabel-dev/opteryx-core), packaged on its own, with
no install dependencies.

## What it is

- **RE2 syntax, RE2 answers.** Patterns are parsed by RE2's parser. The match is
  the one RE2 would give: leftmost, first alternative wins, greedy unless
  written lazy. RE2's matchers are not used; tyran runs the pattern itself.
  One exception: in a loop whose body can match empty, RE2's answer is not
  consistent, and tyran gives Perl's (an iteration that matches empty ends
  the loop).
- **Bytes.** Patterns and subjects are `bytes`. `.` is one byte and a class
  member is one byte. Text is matched as its UTF-8 bytes.
- **Linear time.** No backtracking: `(a*)*b` against 20,000 `a`s returns at once.
- **Compiled once.** `tyran.compile` turns a pattern, and optionally a
  replacement template, into a program (a `bytes` blob). `tyran.Regex` runs a
  program. The compiler picks the program's execution tier (`general`,
  `literal` or `class-run`) and `Regex.tier` reports it.

## What it is not

- No lookahead or lookbehind.
- No backreferences in patterns (`(a)\1`), and no possessive quantifiers.
- No Unicode classes (`\p{...}`), and no non-ASCII character inside `[...]`.
- `\d`, `\w`, `\s`, `\b` and POSIX classes have their ASCII meaning, and `(?i)`
  folds ASCII letters only. A non-ASCII literal under `(?i)` is refused.
- Because matching is over bytes, `.` and `[^x]` can match half of a multi-byte
  character.
- Repeat counts over 1000 and very large patterns are refused.

A refused pattern or template raises `ValueError` from `tyran.compile`, naming
the reason.

## Use

```python
import tyran

# match and count
regex = tyran.Regex(tyran.compile(rb"\d+"))
regex.is_match(b"order 66")        # True
regex.count(b"1, 22, 333")         # 3

# replace every non-overlapping match
swap = tyran.Regex(tyran.compile(rb"(\d{4})-(\d{2})-(\d{2})", rb"\3/\2/\1"))
swap.replace(b"on 2026-12-08.")    # b"on 08/12/2026."

# extract a group of the first match
host = tyran.Regex(tyran.compile(rb"^https?://(?:www\.)?([^/]+)/"))
host.extract(b"https://example.com/", 1)   # b"example.com"
host.group_count                           # 1

# positions of the first match and of every match, per group
pair = tyran.Regex(tyran.compile(rb"(\w+)=(\d+)?"))
pair.search(b"a=1 b=")    # ((0, 3), (0, 1), (2, 3))
pair.findall(b"a=1 b=")   # [((0, 3), (0, 1), (2, 3)), ((4, 6), (4, 5), None)]
```

- `compile(pattern, replacement=None)` returns the program. `replace` needs a
  program compiled with a replacement.
- In a replacement, `\0` is the whole match, `\1` to `\9` are groups and `\\` is
  a backslash. Any other backslash sequence, or a group the pattern does not
  have, is refused. `$1` is plain text. A group the match did not use inserts
  nothing.
- `replace` returns the subject unchanged when nothing matches. Empty matches
  are replaced as RE2 does: `x*` with `-` turns `abc` into `-a-b-c-`.
- `extract(subject, group=0)` returns `None` when there is no match or the match
  did not use that group.
- `search` and `findall` give `(begin, end)` per group, group 0 being the whole
  match and `None` for a group the match did not use; slice the subject for the
  text. `search` returns `None` when nothing matches. `findall` returns the
  matches `count` counts, so empty matches follow RE2 as `replace` does: `x*`
  on `x` is one match, where Python's `re.findall` gives two.
- Flags are written inline: `(?i)`, `(?s)`, `(?m)`, `(?U)`.
- A `Regex` is not thread-safe; use one per thread. The program blob is plain
  `bytes` and can be shared.

## Pattern sets

`compile_set` compiles up to 31 patterns into one program. A single pass over a
subject answers which of them match the whole subject, as a bitmask.

```python
ids = tyran.RegexSet(tyran.compile_set([rb"CVE-\d{4}-\d{4,7}", rb"CWE-\d+", rb"https?://\S+"]))
ids.match_mask(b"CWE-79")        # 2  (bit 1)
ids.match_mask(b"CVE-2024-1234") # 1  (bit 0)
ids.match_mask(b"hello")         # 0
```

- Every pattern matches the whole subject, written with `^` and `$` or not.
- A set takes no other assertions (`\b`, an inner `^`) and no case-insensitive
  matching, and its patterns must be ASCII. A refused set raises `ValueError`
  naming the pattern.
- A set is one byte-level state machine of at most 1024 states. A set that
  needs more is refused; splitting it into two sets always works.
- A `RegexSet` is read-only after it is built and can be shared across threads.

## Licence

Apache 2.0. The wheel includes RE2's parser, which is BSD 3-Clause licensed by
The RE2 Authors; two of its files carry a Lucent Technologies notice,
reproduced in `NOTICE`.
