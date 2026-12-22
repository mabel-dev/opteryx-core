"""A list factory must build from the list it was given, whatever its elements do."""

import pytest

from draken import draken_native


class Mutator:
    """Runs `action` when the factory casts it to a number."""

    def __init__(self, action):
        self.action = action

    def __index__(self):
        self.action()
        return 7

    def __float__(self):
        return float(self.__index__())


@pytest.mark.parametrize(
    "factory",
    [
        draken_native.vector_int64_from_sequence,
        draken_native.vector_int32_from_sequence,
        draken_native.vector_float64_from_sequence,
    ],
)
def test_values_and_nulls_come_from_the_same_list(factory):
    values = [1, None, 3]
    values.append(Mutator(lambda: values.__setitem__(slice(0, 2), [None, 2])))
    assert factory(values).to_pylist() == [1, None, 3, 7]


def test_a_list_that_shrinks_is_still_read_whole():
    values = [None, 5, 6]
    values.insert(1, Mutator(lambda: values.__delitem__(slice(2, None))))
    assert draken_native.vector_int64_from_sequence(values).to_pylist() == [None, 7, 5, 6]


def test_nvarchar_refuses_invalid_utf8():
    good = draken_native.vector_from_nvarchar_sequence(["é".encode(), None, b""])
    assert good.to_pylist() == ["é", None, ""]
    with pytest.raises(ValueError, match="UTF-8"):
        draken_native.vector_from_nvarchar_sequence([b"ok", b"\xff\xfe"])
