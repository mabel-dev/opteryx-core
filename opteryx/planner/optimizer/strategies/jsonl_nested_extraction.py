# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - JSONL Nested Extraction

Type: Heuristic
Goal: Read `col ->> 'key'` / `col -> 'key'`, and chains of them, out of a READ_JSONL
      object column at SCAN time, instead of materialising the whole object and
      re-parsing it per row

Order:
    After:  the expression rewrites (the extraction nodes are in their final form).
    Before: PredicatePushdown (a comparison on the new column is column-vs-literal
            and pushes into rugo's inline filter) and ProjectionPushdown (the object
            column drops out of the read once no raw use of it remains).

Rewrite:
    SELECT commit ->> 'collection' FROM READ_JSONL('f.jsonl') WHERE commit ->> 'op' = 'create'
    ->
    SELECT "commit->>'collection'" FROM READ_JSONL('f.jsonl') WHERE "commit->>'op'" = 'create'
        -- both are columns rugo reads directly; `commit` itself is no longer read

``SELECT commit ->> 'collection' ... FROM READ_JSONL(...)`` read every record's whole
``commit`` object as VARIANT text, then parsed that text again (yyjson, once per
extraction) in execution. rugo can read into an object directly — the column named
``commit->>'collection'`` is the sub-value, found by the same marker walk that bounds
the container (rugo/src/jsonl/core/nested_column.hpp), and ``commit->'record'->>'text'``
is read the same way one object further in — and renders it
byte-identically to draken's ``->`` / ``->>`` (verified against them; see
tests/rugo/test_jsonl_nested_columns.py).

What this strategy does
-----------------------
Each eligible extraction becomes a column the scan emits, under the extraction's OWN
bound identity:

* the extraction node, wherever it appears in the plan, is replaced by an IDENTIFIER
  reading that identity (so nothing above the scan computes it any more);
* the READ_JSONL step gains the column — in its schema (which is what makes it the
  column's origin for predicate pushdown), its columns, and its physical-name map,
  as ``<physical>->>'<key>'`` / ``<physical>->'<key>'``.

Eligibility — the answer can never change
-----------------------------------------
* An `as_variant` column is the whole record: a path into it reads a top-level key
  (`data ->> 'kind'`), and on into that key's value (`data -> 'commit' ->> 'op'`).
* The operand is a READ_JSONL column bound VARIANT: rugo materialises exactly a
  JSON object (or array) for it, so walking into it is walking into the same value
  draken would parse. A VARCHAR column holding JSON TEXT is a string to rugo, and
  is left alone.
* CHAINS are taken: any number of `->` steps, the last of which may be `->>`.
  `(a ->> 'b') ->> 'c'` is not a chain - it parses the STRING `a ->> 'b'` yields,
  a different operation - and is left alone.
* Each step is ONE object-key token in draken's resolution (draken/ops/json_path.h):
  not empty, no ``$`` or ``/`` prefix, no ``.`` or ``[`` (each would split it into
  several tokens), and not an RFC 6901 array index (``0`` | ``[1-9][0-9]*``), which
  on an array container would select an element where rugo's object-only walk
  yields NULL. Anything else is simply not pushed — still evaluated as before.
* The extraction is bound (it carries its output schema column).
"""

from draken.draken_native import DrakenType

from opteryx.compiled.structures.expressions import expressions_with
from opteryx.compiled.structures.expressions import rewrite_children
from opteryx.expression import NodeType
from opteryx.expression import get_all_nodes_of_type
from opteryx.models import LogicalColumn
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner import PlanStep

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext

_OPERATORS = {"LongArrow": "->>", "Arrow": "->"}

# RFC 6901 array-index grammar, as draken's jsonptr_parse_index applies it.
_INDEX_MAX = 0xFFFFFFFF


def _is_array_index(token: str) -> bool:
    if not token or len(token) > 10 or any(c not in "0123456789" for c in token):
        return False
    if token[0] == "0":
        return len(token) == 1
    return int(token) < _INDEX_MAX


def _single_key(path):
    """The key, if draken resolves the path literal to exactly one object-key token;
    else None. VARCHAR literals are bound as UTF-8 bytes (draken resolves the same
    bytes — compiler._fuse_json_extractions encodes a str path the same way)."""
    if type(path) is bytes:
        text = path.decode("utf-8", "replace")
        if text.encode("utf-8") != path:
            return None  # not valid UTF-8: not a key rugo can be asked for by name
        path = text
    if type(path) is not str or not path:
        return None
    if path[0] in "$/" or "." in path or "[" in path:
        return None
    return None if _is_array_index(path) else path


def _is_count_distinct_star(aggregate) -> bool:
    """`COUNT(DISTINCT *)` — the binder's whole-row-dedup case (binder/aggregate.py)."""
    return (
        aggregate.value == "COUNT"
        and type(aggregate) in expressions_with("duplicate_treatment")
        and aggregate.duplicate_treatment == "Distinct"
        and bool(aggregate.parameters)
        and aggregate.parameters[0].node_type == NodeType.WILDCARD
    )


def _spec(physical: str, steps) -> str:
    """rugo's nested column name: `<physical>->>'<key>'` ('' escapes a quote), one
    `->'<key>'` per step of a chain."""
    return physical + "".join(
        operator + "'" + key.replace("'", "''") + "'" for operator, key in steps
    )


def _key_step(expression):
    """(`->` / `->>`, key) when `expression` extracts by ONE object key, else None."""
    if expression.node_type != NodeType.EXTRACTION_OPERATOR or expression.value not in _OPERATORS:
        return None
    path = expression.right
    if path is None or path.node_type != NodeType.LITERAL:
        return None
    key = _single_key(path.value)
    return None if key is None else (_OPERATORS[expression.value], key)


def _reads_source(operand, sources) -> bool:
    return (
        operand is not None
        and operand.node_type == NodeType.IDENTIFIER
        and operand.schema_column is not None
        and operand.schema_column.identity in sources
    )


class ScanExtractionStrategy(OptimizationStrategy):
    """The rewrite JsonlNestedExtractionStrategy and ParquetVariantExtractionStrategy
    share: an eligible extraction becomes a column its scan emits. Each says which
    columns can be read into (`_sources`), which extractions over them it takes
    (`_steps`), and where the scan step keeps the name it asks rugo for (`_record`)."""

    counter = ""

    def _sources(self, plan: LogicalPlan) -> dict:
        """{column identity: (step nid, physical name)}"""
        raise NotImplementedError

    def _steps(self, expression, sources):
        """(the source IDENTIFIER, [(operator, key), ...]) when `expression` is a chain
        of key steps over a source column - every step but the last a `->` - else None."""
        steps = []
        node = expression
        while True:
            step = _key_step(node)
            if step is None or (node is not expression and step[0] != "->"):
                return None
            steps.append(step)
            node = node.left
            if node is None or node.node_type != NodeType.EXTRACTION_OPERATOR:
                break
        if not _reads_source(node, sources):
            return None
        steps.reverse()
        return node, steps

    def _record(self, node: PlanStep, specs: dict) -> None:
        """Add {out identity: rugo name} to the scan step's physical-name map."""
        raise NotImplementedError

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        """All rewriting happens here, once the tree is settled (never from `visit`)."""
        sources = self._sources(plan)
        if not sources:
            return plan

        # out identity -> (step nid, rugo spec, bound schema column), one per identity:
        # the WHERE copy and the SELECT copy of one expression share it.
        pushed = {}
        rewritten = {}

        def _rewrite(expression):
            done = rewritten.get(id(expression))
            if done is not None:
                return done
            done = None
            out_column = expression.schema_column
            taken = None if out_column is None else self._steps(expression, sources)
            if taken is not None:
                operand, steps = taken
                nid, physical = sources[operand.schema_column.identity]
                pushed.setdefault(out_column.identity, (nid, _spec(physical, steps), out_column))
                done = LogicalColumn(
                    node_type=NodeType.IDENTIFIER,
                    source_column=out_column.name,
                    source=operand.source,
                    alias=expression.alias,
                    schema_column=out_column,
                    query_column=expression.query_column,
                    arena=expression.arena,
                )
            if done is None:
                done = rewrite_children(expression, _rewrite, share=True)
            rewritten[id(expression)] = done
            return done

        for _, node in plan.nodes(True):
            node.map_expressions(_rewrite)

        if not pushed:
            return plan

        # An aggregate's `columns` is bookkeeping DERIVED from its groups/aggregates
        # (binder/aggregate.py: the aggregates plus every IDENTIFIER they and the groups
        # reference) and projection pushdown reads demand from it. The rewrite changed
        # what the groups reference — the pushed column instead of the object — so it is
        # re-derived the binder's way, or the object stays "read" for nothing. The one
        # case the binder widens, `COUNT(DISTINCT *)` (every column in scope is part of
        # the dedup key), is left exactly as bound.
        pushed_identities = set(pushed)
        for _, node in plan.nodes(True):
            if node.node_type not in (
                LogicalPlanStepType.Aggregate,
                LogicalPlanStepType.AggregateAndGroup,
            ):
                continue
            fields = node.field_values()
            aggregates = list(fields.get("aggregates") or [])
            groups = list(fields.get("groups") or [])
            referenced = get_all_nodes_of_type(aggregates + groups, select_nodes=(NodeType.IDENTIFIER,))
            if not any(c.schema_column.identity in pushed_identities for c in referenced):
                continue
            if any(_is_count_distinct_star(aggregate) for aggregate in aggregates):
                continue
            node.columns = aggregates + referenced

        # The scan steps emit the pushed columns: schema (origin, for predicate
        # pushdown), columns, and the physical name rugo is asked for.
        by_step = {}
        for out_identity, (nid, spec, out_column) in pushed.items():
            by_step.setdefault(nid, []).append((out_identity, spec, out_column))
        for nid, additions in by_step.items():
            node = plan[nid]
            self._record(node, {out_identity: spec for out_identity, spec, _ in additions})
            node.schema = node.schema.with_columns(
                list(node.schema.columns) + [out_column for _, _, out_column in additions]
            )
            node.columns = list(node.columns or []) + [
                LogicalColumn(
                    node_type=NodeType.IDENTIFIER,
                    source_column=out_column.name,
                    schema_column=out_column,
                    arena=context.plan_context.expressions,
                )
                for _, _, out_column in additions
            ]
            plan[nid] = node
            self.telemetry.increase(self.counter, len(additions))

        return plan


class JsonlNestedExtractionStrategy(ScanExtractionStrategy):
    """Push `->` ... `->` / `->>` chains over READ_JSONL object columns into the scan."""

    counter = "optimization_jsonl_nested_extraction"

    def _sources(self, plan: LogicalPlan) -> dict:
        # identity -> (step nid, physical name) for every READ_JSONL VARIANT column.
        sources = {}
        for nid, node in plan.nodes(True):
            if node.node_type != LogicalPlanStepType.FunctionDataset or node.function != "READ_JSONL":
                continue
            physical = node.jsonl_physical_by_identity or {}
            for column in node.schema.columns:
                column_type = column.column_type
                # A name holding `->` could not be told from a path by the scan.
                if (
                    column_type is not None
                    and column_type.physical == DrakenType.VARIANT
                    and column.identity in physical
                    and "->" not in physical[column.identity]
                ):
                    sources[column.identity] = (nid, physical[column.identity])
        return sources

    def _record(self, node: PlanStep, specs: dict) -> None:
        physical = dict(node.jsonl_physical_by_identity or {})
        physical.update(specs)
        node.jsonl_physical_by_identity = physical

    def should_i_run(self, plan: LogicalPlan) -> bool:
        for _, node in plan.steps_of((LogicalPlanStepType.FunctionDataset,)):
            if node.function == "READ_JSONL":
                return True
        return False
