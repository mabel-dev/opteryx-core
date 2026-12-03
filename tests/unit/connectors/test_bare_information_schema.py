"""information_schema named without a workspace is refused with the qualified form to use.

Before this, `information_schema` was taken for the workspace: locally that read as a
generic dataset-not-found, and on opteryx.app the catalog was asked for a property graph
in an empty collection and failed with a Firestore document-path error.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx.exceptions import DatasetNotFoundError


@pytest.mark.parametrize(
    "sql, relation",
    [
        ("SELECT * FROM information_schema.schemata", "information_schema.schemata"),
        ("SELECT p.name FROM $planets AS p, information_schema.tables AS t", "information_schema.tables"),
        ("CREATE TABLE information_schema.x (a INTEGER)", "information_schema.x"),
    ],
)
def test_bare_information_schema_names_the_workspace_form(sql, relation):
    with pytest.raises(DatasetNotFoundError) as err:
        list(opteryx.session().execute_to_morsels(sql))
    message = str(err.value)
    assert "does not name a workspace" in message
    assert f"SELECT * FROM <workspace>.{relation}" in message


def test_a_relation_merely_containing_the_word_is_not_refused():
    # Only the FIRST segment marks a bare information_schema reference.
    with pytest.raises(DatasetNotFoundError) as err:
        list(opteryx.session().execute_to_morsels("SELECT * FROM not_information_schema.schemata"))
    assert "does not name a workspace" not in str(err.value)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
