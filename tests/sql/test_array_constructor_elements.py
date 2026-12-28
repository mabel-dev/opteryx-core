"""ARRAY[...] holds literals only; anything else is a SQL error, not a crash (CORE-103)."""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import UnsupportedSyntaxError


def _run(sql):
    return sum(m.num_rows for m in opteryx.session().execute_to_morsels(sql) if m is not None)


@pytest.mark.parametrize(
    "array",
    ["ARRAY[name, name]", "[name]", "ARRAY[1, id]", "ARRAY[1 + 1]", "ARRAY[UPPER(name)]",
     "ARRAY[NOT TRUE]", "ARRAY[CASE WHEN id = 1 THEN 1 ELSE 2 END]"],
)
def test_non_literal_elements_are_refused(array):
    with pytest.raises(UnsupportedSyntaxError, match="must be literal values"):
        _run(f"SELECT {array} AS v FROM $planets")


def test_literal_elements_still_work():
    assert _run("SELECT id FROM $planets WHERE id = ANY(ARRAY[1, 2, -1])") == 2


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
