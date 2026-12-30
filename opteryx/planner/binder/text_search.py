# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""MATCH ... AGAINST over a text index: the search is `@>` / `@>>` on the list of words.

Plain and IN NATURAL LANGUAGE MODE match a row holding any of the words. IN BOOLEAN MODE
matches a row holding every `+word`, or any plain word when none has a `+`, and no `-word`.

BM25 is one `_BM25_TERM` a word, added up.
"""

from typing import Any, List, Tuple

from opteryx.compiled.nanobind.vectors import search_words
from opteryx.compiled.structures.expressions import (
    And,
    BinaryOperator,
    Comparison,
    Expression,
    Function,
    Literal,
    Not,
    Or,
)
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType
from opteryx.types.logical_type import ARRAY, NVARCHAR

_REFUSED_BOOLEAN_CHARACTERS = '"()<>~*'


def text_index_search(node: Expression, index_operand: Any, context: Any) -> Tuple[Expression, list]:
    """The expression a `_MATCH_AGAINST` over a text index is, unbound, and the words of its
    query that were cut, each with the terms searched for it. `index_operand()` makes a
    reference to the index column."""
    arena = context.plan_context.expressions

    def contains(operator: str, terms) -> Expression:
        return Comparison(
            operator,
            index_operand(),
            Literal(type=ARRAY(NVARCHAR), value=terms, arena=arena),
            arena=arena,
        )

    def contains_any(words: List[List[bytes]]) -> Expression:
        """A row holding any of `words`; a word of several terms needs all of them."""
        single = tuple(dict.fromkeys(terms[0] for terms in words if len(terms) == 1))
        several = [contains("ArrayContainsAll", tuple(t)) for t in words if len(t) > 1]
        found = several if several and not single else [contains("AtArrow", single), *several]
        search = found[0]
        for other in found[1:]:
            search = Or(left=search, right=other, arena=arena)
        return search

    query = node.parameters[1]
    if query.node_type != NodeType.LITERAL or type(query.value) is not bytes:
        raise UnsupportedSyntaxError(
            "MATCH over a text index takes the words to find as a string: "
            "`MATCH (column) AGAINST ('words')`."
        )
    text = query.text()
    boolean = len(node.parameters) > 2 and node.parameters[2].text() == "IN BOOLEAN MODE"
    found = {"+": [], "-": [], "": []}
    cut = []
    for part in text.split() if boolean else [text]:
        sign = part[0] if boolean and part[0] in "+-" else ""
        part = part[len(sign) :]
        if boolean and (
            not part or part[0] in "+-" or any(c in part for c in _REFUSED_BOOLEAN_CHARACTERS)
        ):
            raise UnsupportedSyntaxError(
                "MATCH `IN BOOLEAN MODE` takes words, `+word` (must be there) and `-word` "
                "(must not be). It does not support phrases, `*` prefixes, weights or brackets."
            )
        words = search_words(part.encode("utf-8"))
        cut += [(word, terms) for word, terms, was_cut in words if was_cut]
        if boolean:
            # One written word that splits into several (`don't`) needs all of them.
            together = [term for _, terms, _ in words for term in terms]
            words = [together] if together else []
        else:
            words = [terms for _, terms, _ in words]
        found[sign] += words

    if found["-"] and not found["+"] and not found[""]:
        raise UnsupportedSyntaxError(
            "MATCH `IN BOOLEAN MODE` needs a word to find, not only words to leave out."
        )
    if found["+"]:
        every = tuple(dict.fromkeys(term for terms in found["+"] for term in terms))
        search = contains("ArrayContainsAll", every)
    else:
        search = contains_any(found[""])
    if found["-"]:
        search = And(left=search, right=Not(contains_any(found["-"]), arena=arena), arena=arena)
    return search, cut


def text_index_score(index_operand: Any, count_operand: Any, terms: tuple, arena: Any) -> Expression:
    """The BM25 score of a row for `terms`, unbound. `count_operand(name)` makes a reference
    to one of the counts the Plan Rewriter joined on (strategies/text_ranking.py)."""
    score = None
    for i, term in enumerate(terms):
        weight = Function(
            value="_BM25_TERM",
            parameters=[
                index_operand(),
                Literal(type=NVARCHAR, value=term, arena=arena),
                count_operand(f"$rows_{i}"),
                count_operand("$rows"),
                count_operand("$words"),
            ],
            arena=arena,
        )
        score = weight if score is None else BinaryOperator("Plus", score, weight, arena=arena)
    return score
