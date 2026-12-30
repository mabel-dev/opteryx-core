"""Generate src/cpp/qwen3_tokenizer_tables.h: the Unicode data the Qwen3 tokenizer needs.

docs/QWEN3_EMBEDDING_DESIGN.md §3.3. The reference tokenizer (HF `tokenizers`) mixes two Unicode
versions, both probed 2026-12-16:
  - its pre-split (Oniguruma) classifies characters by Unicode 16.0: letters first assigned in 16.0
    split as letters, unassigned code points do not;
  - its NFC (the `unicode-normalization-alignments` crate) knows Unicode 9.0: combining marks and
    decompositions first assigned in 10.0 or later are left alone, as unassigned characters are.
So the classes come from Unicode 16.0 (Python 3.14's `unicodedata`), and the NFC tables from the
same data restricted to code points assigned by 9.0. That restriction is exact because
normalisation data never changes once a character is assigned (Unicode's stability policy). The
ages come from DerivedAge.txt, fetched at a pinned version and checked against its SHA-256. The
generator refuses any other Unicode version rather than drift silently.

    python3 dev/generate_qwen3_tokenizer_tables.py

Tables:
  - letters (\\p{L}), numbers (\\p{N}), whitespace (\\s: the White_Space property, which is what
    Oniguruma's \\s means for Unicode text; probed against the reference)
  - NFC, Unicode 9.0 characters only: canonical combining classes, full canonical decompositions,
    primary compositions (Hangul is algorithmic and not tabled)
"""

import hashlib
import re
import sys
import unicodedata
import urllib.request
from pathlib import Path

UNICODE_VERSION = "16.0.0"
NFC_UNICODE_VERSION = (9, 0)
DERIVED_AGE_URL = f"https://www.unicode.org/Public/{UNICODE_VERSION}/ucd/DerivedAge.txt"
DERIVED_AGE_SHA256 = "60caa81b99a4dfb0bc5d38440d323073e3f356f46f9ca7869da848cd0715408b"
OUT = Path(__file__).resolve().parent.parent / "src" / "cpp" / "qwen3_tokenizer_tables.h"
MAX_CP = 0x110000
HANGUL = range(0xAC00, 0xD7A4)
# The White_Space property (PropList.txt), which unicodedata does not expose.
WHITE_SPACE = [(0x09, 0x0D), (0x20, 0x20), (0x85, 0x85), (0xA0, 0xA0), (0x1680, 0x1680),
               (0x2000, 0x200A), (0x2028, 0x2029), (0x202F, 0x202F), (0x205F, 0x205F), (0x3000, 0x3000)]


def assigned_by(version: tuple) -> set:
    """Code points first assigned in `version` or earlier, from DerivedAge.txt."""
    with urllib.request.urlopen(DERIVED_AGE_URL) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != DERIVED_AGE_SHA256:
        sys.exit(f"{DERIVED_AGE_URL} is not the pinned file (SHA-256 mismatch)")
    out = set()
    for line in data.decode("utf-8").splitlines():
        m = re.match(r"([0-9A-F]+)(?:\.\.([0-9A-F]+))?\s*;\s*(\d+)\.(\d+)", line)
        if m and (int(m[3]), int(m[4])) <= version:
            out.update(range(int(m[1], 16), int(m[2] or m[1], 16) + 1))
    return out


def ranges(predicate) -> list:
    out, start = [], None
    for cp in range(MAX_CP + 1):
        inside = cp < MAX_CP and predicate(cp)
        if inside and start is None:
            start = cp
        elif not inside and start is not None:
            out.append((start, cp - 1))
            start = None
    return out


def canonical_decomposition(cp: int) -> list:
    """Full (recursive) canonical decomposition, Hangul excluded; [] when none."""
    if cp in HANGUL:
        return []
    mapping = unicodedata.decomposition(chr(cp))
    if not mapping or mapping.startswith("<"):
        return []
    out = []
    for part in (int(p, 16) for p in mapping.split()):
        out.extend(canonical_decomposition(part) or [part])
    return out


def range_table(name: str, rs: list) -> str:
    body = ",\n".join(f"    {{0x{lo:X}, 0x{hi:X}}}" for lo, hi in rs)
    return f"inline constexpr CodeRange {name}[] = {{\n{body}\n}};\n"


def main() -> None:
    if unicodedata.unidata_version != UNICODE_VERSION:
        sys.exit(f"needs Unicode {UNICODE_VERSION} (Python 3.14's unicodedata); this Python has "
                 f"{unicodedata.unidata_version}")

    def category(cp):
        return unicodedata.category(chr(cp))

    letters = ranges(lambda cp: category(cp)[0] == "L")
    numbers = ranges(lambda cp: category(cp)[0] == "N")

    old = assigned_by(NFC_UNICODE_VERSION)
    ccc = [(cp, unicodedata.combining(chr(cp))) for cp in sorted(old) if unicodedata.combining(chr(cp))]
    decompositions = [(cp, d) for cp in sorted(old) if (d := canonical_decomposition(cp))]
    # A primary composite: a canonical decomposition of exactly two (one level) that NFC recomposes.
    compositions = []
    for cp in sorted(old):
        if cp in HANGUL:
            continue
        mapping = unicodedata.decomposition(chr(cp))
        if not mapping or mapping.startswith("<"):
            continue
        parts = [int(p, 16) for p in mapping.split()]
        if len(parts) == 2 and unicodedata.normalize("NFC", chr(cp)) == chr(cp):
            compositions.append((parts[0], parts[1], cp))
    compositions.sort()

    pool, offsets = [], []
    for _, d in decompositions:
        offsets.append((len(pool), len(d)))
        pool.extend(d)

    lines = [
        "// GENERATED by dev/generate_qwen3_tokenizer_tables.py - do not edit; edit the generator.",
        f"// Classes: Unicode {UNICODE_VERSION}. NFC: Unicode {UNICODE_VERSION} data for code points assigned by "
        f"{NFC_UNICODE_VERSION[0]}.{NFC_UNICODE_VERSION[1]}. docs/QWEN3_EMBEDDING_DESIGN.md §3.3.",
        "#pragma once",
        "",
        "#include <cstdint>",
        "",
        "namespace qwen3_tables {",
        "",
        "struct CodeRange { uint32_t lo, hi; };",
        "struct CombiningClass { uint32_t cp; uint8_t ccc; };",
        "struct Decomposition { uint32_t cp; uint16_t offset; uint8_t length; };",
        "struct Composition { uint32_t first, second, composite; };",
        "",
        range_table("kLetters", letters),
        range_table("kNumbers", numbers),
        range_table("kWhiteSpace", WHITE_SPACE),
        "inline constexpr CombiningClass kCombiningClass[] = {\n"
        + ",\n".join(f"    {{0x{cp:X}, {c}}}" for cp, c in ccc) + "\n};\n",
        "inline constexpr uint32_t kDecompositionPool[] = {\n"
        + ",\n".join("    " + ", ".join(f"0x{v:X}" for v in pool[i:i + 12]) for i in range(0, len(pool), 12)) + "\n};\n",
        "inline constexpr Decomposition kDecompositions[] = {\n"
        + ",\n".join(f"    {{0x{cp:X}, {o}, {n}}}" for (cp, _), (o, n) in zip(decompositions, offsets)) + "\n};\n",
        "inline constexpr Composition kCompositions[] = {\n"
        + ",\n".join(f"    {{0x{a:X}, 0x{b:X}, 0x{c:X}}}" for a, b, c in compositions) + "\n};\n",
        "}  // namespace qwen3_tables",
        "",
    ]
    OUT.write_text("\n".join(lines))
    print(f"{OUT}: {len(letters)} letter ranges, {len(numbers)} number ranges, {len(ccc)} combining "
          f"classes, {len(decompositions)} decompositions ({len(pool)} code points), {len(compositions)} compositions")


if __name__ == "__main__":
    main()
