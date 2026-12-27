"""in_list rejects string vectors: it probes 64-bit hashes, which cannot identify a string."""

import pytest
import draken.draken_native as dn

# Two 12-byte strings with the same 64-bit hash seed.
COLLIDING = [b"nrttrpzcynnk", b"fhuarpzcajms"]


@pytest.mark.parametrize(
    "vector",
    [
        dn.vector_from_string_sequence([COLLIDING[0], b"other"]),
        dn.vector_from_string_dict_sequence([COLLIDING[0], b"other", COLLIDING[0]]),
        dn.vector_from_string_dict_sequence([COLLIDING[0], COLLIDING[0]]),
        dn.vector_from_nvarchar_sequence([COLLIDING[0], b"other"]),
        dn.vector_from_bytes_sequence([COLLIDING[0], b"other"]),
        dn.vector_from_string_sequence([None, None]),
        dn.vector_from_string_sequence([]),
    ],
    ids=["dense", "dict", "constant", "nvarchar", "varbinary", "all_null", "empty"],
)
@pytest.mark.parametrize("values", [[COLLIDING[1], b"zzz"], []], ids=["values", "no_values"])
def test_in_list_rejects_string_vectors(vector, values):
    with pytest.raises(ValueError, match="in_list: not supported for string vectors"):
        vector.in_list(values)
