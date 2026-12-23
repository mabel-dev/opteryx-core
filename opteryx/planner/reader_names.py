# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Relation names as the reader wrote them.

The planner renames relations (`$union-c3D4`, `$view-a1B2`) and mints others
(`$subquery-x9Yz01`, `$shared-...`). `$planets` is the only `$` relation a reader may be
shown (architect ruling 2026-12-23).

Messages are translated where a planning phase ends, not where they are raised: raise
sites render names in many places, some compiled and without the PlanContext.
"""

import functools
import re
from typing import Optional

# A qualifier no reader wrote: a minted name (`$word-random`), an engine relation, or the
# name of a USING join's merged columns (`^a#^b#`). A bare `$name.` is not matched - it can
# be the reader's own text.
_GENERATED_QUALIFIER = re.compile(
    r"(?:\$[a-z_]+-\w+(?:-\w+)?|\$(?:derived|project|one_row|no_table)|(?:\^[^#\s]+#)+)\."
)


def written_name(relation: str) -> Optional[str]:
    """`relation` if a reader may be shown it, else None."""
    if relation.startswith("$") and relation.lower() != "$planets":
        return None
    return relation


def restore_written_names(text: str, plan_context) -> str:
    """`text` with each renamed relation under the name it was written with. One written
    without a name keeps the renamed one: dropping it could make two outputs collide."""
    if "$" in text:
        for renamed, written in plan_context.written_names.items():
            if written is not None:
                text = text.replace(renamed, written)
    return text


def message_for_reader(text: str, plan_context) -> str:
    """An error message with no generated relation name in it."""
    text = _GENERATED_QUALIFIER.sub("", restore_written_names(text, plan_context))
    for renamed in plan_context.written_names:
        text = text.replace(renamed, "subquery")
    return text


def reports_written_names(phase):
    """Decorate a planning phase, whose first argument is a plan, so that the errors it
    raises name relations as the reader wrote them. The error is otherwise unchanged."""

    @functools.wraps(phase)
    def _phase(plan, *args, **kwargs):
        try:
            return phase(plan, *args, **kwargs)
        except Exception as error:
            if error.args and type(error.args[0]) is str:
                message = message_for_reader(error.args[0], plan.plan_context)
                error.args = (message, *error.args[1:])
            raise

    return _phase
