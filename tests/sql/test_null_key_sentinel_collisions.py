"""
A NULL key must never be the same key as a value.

A NULL row hashes to the NULL_HASH seed (draken/simd/simd_hash.h), and the INT64
value 5494274599518006474 has the same seed, so the keyed operators (GROUP BY,
DISTINCT, UNION, INTERSECT, EXCEPT) merged NULL with that value. Multi-column
keys fold the null mask into the combined hash, so (2, NULL) and (2, SENTINEL)
differ. A single key that can be NULL takes E39's 128-bit key identity, whose
NULL id no value has (E39 §8.4): a string key always, a fixed-width key unless
the plan proves it never NULL (declared non-null, or a recorded NULL count of 0,
with no outer join padding it on the way). Proven non-null keys stay 64-bit.
"""

import os
import struct
import sys
import tempfile

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

SENTINEL = 5494274599518006474
CONTROL = SENTINEL + 1


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    return rows


def _key(values):
    """A BIGINT column with a NULL where values has 0."""
    return f"(SELECT CASE WHEN x = 0 THEN NULL ELSE x END AS v FROM UNNEST([{', '.join(map(str, values))}]) AS x)"


def _null_first(rows):
    return sorted(rows, key=lambda r: tuple((v is not None, v) for v in r))


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_group_by_keeps_null_apart(value):
    rows = _rows(f"SELECT v, COUNT(*) FROM {_key([value, 0, 1])} AS t GROUP BY v")
    assert _null_first(rows) == [(None, 1), (1, 1), (value, 1)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_distinct_keeps_null_apart(value):
    rows = _rows(f"SELECT DISTINCT v FROM {_key([value, 0, 1])} AS t")
    assert _null_first(rows) == [(None,), (1,), (value,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_union_keeps_null_apart(value):
    rows = _rows(f"SELECT v FROM {_key([value])} AS a UNION SELECT v FROM {_key([0])} AS b")
    assert _null_first(rows) == [(None,), (value,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_intersect_does_not_match_null(value):
    rows = _rows(f"SELECT v FROM {_key([0])} AS a INTERSECT SELECT v FROM {_key([value])} AS b")
    assert rows == []


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_except_keeps_null(value):
    rows = _rows(f"SELECT v FROM {_key([0])} AS a EXCEPT SELECT v FROM {_key([value])} AS b")
    assert rows == [(None,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_group_by_aggregates_null_group_apart(value):
    rows = _rows(f"SELECT v, SUM(x) FROM (SELECT x, CASE WHEN x < 3 THEN NULL ELSE {value} END AS v FROM UNNEST([1, 2, 3, 4]) AS x) AS t GROUP BY v")
    assert _null_first(rows) == [(None, 3), (value, 7)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_group_by_dictionary_key_keeps_null_apart(value, tmp_path):
    """A dictionary-encoded key takes GROUP BY's per-code path, not the per-row one."""
    import pyarrow
    import pyarrow.parquet

    keys = [value, None, 1] * 2000
    table = pyarrow.table({"v": pyarrow.array(keys, pyarrow.int64()), "x": list(range(len(keys)))})
    pyarrow.parquet.write_table(table, tmp_path / "data.parquet", use_dictionary=["v"])
    rows = _rows(f"SELECT v, COUNT(*), SUM(x) FROM '{tmp_path}' GROUP BY v")
    sums = [sum(range(offset, len(keys), 3)) for offset in range(3)]
    assert _null_first(rows) == [(None, 2000, sums[1]), (1, 2000, sums[2]), (value, 2000, sums[0])]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_count_distinct_star_counts_null_apart(value):
    rows = _rows(f"SELECT COUNT(DISTINCT *) FROM {_key([value, 0, 0])} AS t")
    assert rows == [(2,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_window_partition_keeps_null_apart(value):
    rows = _rows(f"SELECT v, COUNT(*) OVER (PARTITION BY v) AS c FROM {_key([value, 0])} AS t")
    assert _null_first(rows) == [(None, 1), (value, 1)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_window_row_number_keeps_null_apart(value):
    rows = _rows(
        f"SELECT v FROM (SELECT v, ROW_NUMBER() OVER (PARTITION BY v ORDER BY v) AS rn "
        f"FROM {_key([value, 0])} AS t) AS w WHERE rn <= 1"
    )
    assert _null_first(rows) == [(None,), (value,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_multi_column_group_by_keeps_null_apart(value):
    key = f"(SELECT x % 1 + 2 AS k, CASE WHEN x = 0 THEN NULL ELSE x END AS v FROM UNNEST([{value}, 0]) AS x)"
    rows = _rows(f"SELECT k, v, COUNT(*) FROM {key} AS t GROUP BY k, v")
    assert _null_first(rows) == [(2, None, 1), (2, value, 1)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_multi_column_distinct_keeps_null_apart(value):
    rows = _rows(f"SELECT DISTINCT v AS a, v + 0 AS b FROM {_key([value, 0])} AS t")
    assert _null_first(rows) == [(None, None), (value, value)]


def test_multi_column_null_position_matters():
    """(SENTINEL, NULL) and (NULL, SENTINEL) are different keys."""
    rows = _rows(
        f"SELECT a, b, COUNT(*) FROM (SELECT CASE WHEN x = 0 THEN NULL ELSE {SENTINEL} END AS a, "
        f"CASE WHEN x = 1 THEN NULL ELSE {SENTINEL} END AS b FROM UNNEST([0, 1]) AS x) AS t GROUP BY a, b"
    )
    assert _null_first(rows) == [(None, SENTINEL, 1), (SENTINEL, None, 1)]


@pytest.fixture(scope="module")
def parquet_keys():
    """Two parquet datasets with no NULLs (recorded NULL count 0): the left one holds a
    key the right one lacks, so a LEFT JOIN pads that row's right key with NULL."""
    import pyarrow
    import pyarrow.parquet

    with tempfile.TemporaryDirectory() as folder:
        for name, values in (("left", [SENTINEL, 7]), ("right", [SENTINEL])):
            os.makedirs(os.path.join(folder, name))
            pyarrow.parquet.write_table(
                pyarrow.table({"k": pyarrow.array(values, pyarrow.int64())}),
                os.path.join(folder, name, "part.parquet"),
            )
        yield os.path.join(folder, "left"), os.path.join(folder, "right")


def test_outer_join_padded_key_keeps_null_apart(parquet_keys):
    """b.k has no NULLs in its file; the LEFT JOIN adds one, which must not join SENTINEL's group."""
    left, right = parquet_keys
    joined = f"'{left}' AS a LEFT JOIN '{right}' AS b ON a.k = b.k"
    assert _null_first(_rows(f"SELECT b.k, COUNT(*) FROM {joined} GROUP BY b.k")) == [
        (None, 1), (SENTINEL, 1)]
    assert _null_first(_rows(f"SELECT DISTINCT b.k FROM {joined}")) == [(None,), (SENTINEL,)]


def test_non_null_parquet_key_groups(parquet_keys):
    left, _right = parquet_keys
    assert _null_first(_rows(f"SELECT k, COUNT(*) FROM '{left}' GROUP BY k")) == [
        (7, 1), (SENTINEL, 1)]


# --- NULL_ID (E39 §2.4 rule 1) -------------------------------------------------------
# A K128 NULL key is NULL_ID, drawn at random per process; OPTERYX_KEY_SEED pins it with
# the AES keys (draken/morsels/cxx_morsel_ops.cpp make_key_id128_keys). With the seed
# known, the UUID whose single-key id combine({0,0}, u, 0) equals NULL_ID can be built
# by running the rounds backwards: the 2^-128 collision rule 1 accepts, made on purpose.
_M64 = (1 << 64) - 1


def _key_words(seed, n):
    """make_key_id128_keys under OPTERYX_KEY_SEED: splitmix64 words."""
    x, words = seed, []
    for _ in range(n):
        x = (x + 0x9E3779B97F4A7C15) & _M64
        z = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & _M64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & _M64
        words.append(z ^ (z >> 31))
    return words


def _gf_mul(a, b):
    product = 0
    while b:
        if b & 1:
            product ^= a
        a = ((a << 1) ^ (0x1B if a & 0x80 else 0)) & 0xFF
        b >>= 1
    return product


def _inverse_sbox():
    """The AES S-box (affine map of the GF(2^8) inverse), inverted."""
    inverse = [0] * 256
    for x in range(256):
        y = next((c for c in range(1, 256) if _gf_mul(x, c) == 1), 0)
        s = y
        for shift in range(1, 5):
            s ^= ((y << shift) | (y >> (8 - shift))) & 0xFF
        inverse[s ^ 0x63] = x
    return inverse


_INV_SBOX = _inverse_sbox()


def _block(lo, hi):
    return list(struct.pack("<QQ", lo, hi))


def _inverse_round(state, key):
    """Undo one x86 aesenc (ShiftRows, SubBytes, MixColumns, XOR key)."""
    state = [s ^ k for s, k in zip(state, key)]
    mixed = [0] * 16
    for c in range(4):
        a = state[4 * c: 4 * c + 4]
        for r, (m0, m1, m2, m3) in enumerate(((14, 11, 13, 9), (9, 14, 11, 13),
                                               (13, 9, 14, 11), (11, 13, 9, 14))):
            mixed[4 * c + r] = (_gf_mul(a[0], m0) ^ _gf_mul(a[1], m1)
                                ^ _gf_mul(a[2], m2) ^ _gf_mul(a[3], m3))
    out = [0] * 16
    for i in range(16):                      # byte i = row i % 4, column i / 4
        out[(i + 4 * (i % 4)) % 16] = _INV_SBOX[mixed[i]]
    return out


def _add32(block, n):
    return list(struct.pack("<IIII", *[(w + n) & 0xFFFFFFFF for w in struct.unpack("<IIII", bytes(block))]))


def _uuid_hitting_null_id(seed):
    words = _key_words(seed, 10)
    keys = [_block(words[2 * i], words[2 * i + 1]) for i in range(4)]
    state = _block(words[8], words[9])           # NULL_ID
    for key in (keys[1], keys[0], keys[3], keys[1]):   # combine's rounds, backwards
        state = _inverse_round(state, key)
    x = [a ^ c for a, c in zip(state, _add32(keys[2], 1))]
    h = bytes(x).hex()
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


def _group_by_in_process(seed, uuid):
    """Keys are drawn once per process, so each seed needs its own process."""
    import subprocess
    import textwrap

    code = textwrap.dedent(f"""
        import sys; sys.path.insert(0, {os.path.join(os.path.dirname(__file__), "../..")!r})
        import opteryx
        sql = ("SELECT u, COUNT(*) FROM (SELECT CASE WHEN x = 0 THEN NULL ELSE "
               "CAST('{uuid}' AS UUID) END AS u FROM UNNEST([1, 0]) AS x) AS t GROUP BY u")
        rows = []
        for m in opteryx.session().execute_to_morsels(sql):
            rows += [(None if u is None else str(u), c) for u, c in
                     zip(m.column("u").to_pylist(), m.column("COUNT(*)").to_pylist())]
        print(sorted(rows, key=lambda r: (r[0] is not None, r)))
    """)
    env = dict(os.environ, OPTERYX_KEY_SEED=str(seed))
    out = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True)
    return eval(out.stdout.strip().splitlines()[-1])


def test_null_id_is_per_process():
    """A value built to hit one process's NULL_ID is an ordinary value in another.

    Under the seed it was built for it DOES join the NULL group - that is the accepted
    2^-128 case, constructible only with the seed (and the check that the value really
    hits NULL_ID, so the second assertion cannot pass vacuously)."""
    uuid = _uuid_hitting_null_id(12345)
    assert _group_by_in_process(12345, uuid) == [(uuid, 2)]
    assert _group_by_in_process(777, uuid) == [(None, 1), (uuid, 1)]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
