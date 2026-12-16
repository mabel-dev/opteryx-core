"""The Qwen3 tokenizer gives exactly the reference's token ids (docs/QWEN3_EMBEDDING_DESIGN.md §3.3).

The reference is HF `tokenizers` loading the same tokenizer.json. Needs `tokenizers` (pip) and the
model's tokenizer.json in OPTERYX_QWEN3_MODEL_DIR; the corpus test also needs
OPTERYX_QWEN3_TOKENIZER_CORPUS, a directory of .jsonl files (one JSON string per line). Run with
`make test-embeddings`. Without them these tests FAIL - they never skip.
"""

import json
import os
import random
import sys
from pathlib import Path

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
sys.path.insert(1, ROOT)

from tokenizers import Tokenizer as Reference  # noqa: E402

from opteryx.compiled.nanobind import qwen3_native  # noqa: E402

MAX_TOKENS = 512
TOKENIZER = Path(os.environ["OPTERYX_QWEN3_MODEL_DIR"]) / "tokenizer.json"

CONSTRUCTED = [
    "", " ", "  ", "\n", "\r\n", " \n\n ", "a   ", "a  b", "a \n\n b", "\t\x0b\x0c\x1c\x1f\x85 　x",
    "'s'S'ſ'Re'VE'll'LL'd'm't'x", "don't I'll we're they've", "''s", "'ſa",
    "<|endoftext|>x<|im_start|>y<|im_end|>", "<|endoftext|", "<<|im_start|>", "<think>a</think>",
    "é", "Ą̊", "각", "각", "Ą́", "ẛ̣",
    "12345", "x1y2", "٣٤", "\U0001d7d8", "hello, world!", "  leading", "trailing  ", "\n\n\n",
    "\U0001f600\U0001f3fd", "​‍﻿", "  ", "x" * 5000, "word " * 2000,
]

# Ranges that exercise every class and the NFC tables: letters and marks across scripts, Hangul,
# presentation forms, Unicode 15/16 letters, whitespace and controls.
POOLS = [range(0x20, 0x7F), range(0xA0, 0x250), range(0x300, 0x370), range(0x370, 0x530), range(0x590, 0x700),
         range(0x8D0, 0x900), range(0x900, 0xE00), range(0x1100, 0x1200), range(0x1AB0, 0x1B00),
         range(0x1DC0, 0x2070), range(0x3000, 0x3100), range(0x4E00, 0x4F00), range(0xAC00, 0xAD00),
         range(0xFB00, 0xFB50), range(0x10D40, 0x10D90), range(0x11300, 0x11400), range(0x1F300, 0x1F700),
         range(0x31350, 0x31360), [0x09, 0x0A, 0x0D, 0x0B, 0x0C, 0x85, 0x1C, 0x1F, 0x17F, 0x27, 0x20, 0x20, 0x3C]]


def _fuzz(count: int, seed: int) -> list:
    rng = random.Random(seed)
    return ["".join(chr(rng.choice(rng.choice(POOLS))) for _ in range(rng.randint(0, 40))) for _ in range(count)]


def _assert_same(texts: list) -> None:
    reference = Reference.from_file(str(TOKENIZER))
    reference.enable_truncation(MAX_TOKENS)
    reference.no_padding()
    expected = [e.ids for e in reference.encode_batch(texts)]
    actual = qwen3_native.Tokenizer(str(TOKENIZER)).encode(texts, MAX_TOKENS)
    wrong = [i for i in range(len(texts)) if expected[i] != actual[i]]
    assert not wrong, f"{len(wrong)} of {len(texts)} differ; first: {texts[wrong[0]]!r}"


def test_constructed_cases_match_reference():
    _assert_same(CONSTRUCTED)


def test_fuzz_matches_reference():
    _assert_same(_fuzz(20000, seed=0))


def test_corpus_matches_reference():
    corpus = Path(os.environ["OPTERYX_QWEN3_TOKENIZER_CORPUS"])
    texts = [json.loads(line) for path in sorted(corpus.glob("*.jsonl")) for line in path.read_text().splitlines() if line]
    assert texts, f"no texts in {corpus}"
    _assert_same(texts)
