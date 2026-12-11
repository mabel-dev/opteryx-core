# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Shared aggregate metadata and expression helpers used by active operators."""


AGGREGATORS: dict = {
    "APPROX_COUNT_DISTINCT": "approx_count_distinct",
    "APPROX_PERCENTILE": "approx_percentile",
    "ARRAY_AGG": "hash_list",
    "CIDR_AGG": "cidr_agg",
    "CORR": "corr",
    "COUNT": "count",
    "COUNT_DISTINCT": "count_distinct",
    "MAX": "max",
    "AVG": "mean",
    "MEDIAN": "median",
    "PERCENTILE_CONT": "percentile_cont",
    "MIN": "min",
    "ANY_VALUE": "any_value",
    "SUM": "sum",
    "STDDEV": "stddev",
    "STDDEV_POP": "stddev",   # pure alias — STDDEV is already population stddev
    "STDDEV_SAMP": "stddev_samp",
    "VAR_POP": "var_pop",
    "VAR_SAMP": "var_samp",
}

# One line per aggregate, keyed like AGGREGATORS. Two readers: SHOW FUNCTIONS
# (opteryx/managers/virtual_datasets/functions_data.py), which reports it at
# runtime, and reference/aggregate_catalog.py, which exports it to
# aggregates.json. It lives here, not in reference/, because reference/ is not
# part of the installed package.
AGGREGATE_SUMMARIES: dict = {
    "ANY_VALUE": "Returns one non-null value from the input set.",
    "APPROX_COUNT_DISTINCT": "Estimates the number of distinct input values.",
    "APPROX_PERCENTILE": "Estimates a percentile using sketch-based aggregation.",
    "ARRAY_AGG": "Collects input values into an array.",
    "CIDR_AGG": "Collects IPv4 addresses into the smallest list of CIDR blocks that covers exactly those addresses.",
    "AVG": "Computes the arithmetic mean of the input values.",
    "CORR": "Computes the Pearson correlation coefficient between two numeric columns.",
    "COUNT": "Counts rows or non-null input values.",
    "COUNT_DISTINCT": "Counts distinct non-null input values.",
    "MAX": "Returns the largest non-null input value.",
    "MEDIAN": "Computes the exact median (middle value) of the input values.",
    "MIN": "Returns the smallest non-null input value.",
    "PERCENTILE_CONT": "Computes the exact percentile of the input values, interpolating between neighbours.",
    "SUM": "Sums the input values.",
    "STDDEV": "Computes the population standard deviation of the input values.",
    "STDDEV_POP": "Computes the population standard deviation of the input values.",
    "STDDEV_SAMP": "Computes the sample standard deviation of the input values.",
    "VAR_POP": "Computes the population variance of the input values.",
    "VAR_SAMP": "Computes the sample variance of the input values.",
}

# Aggregate SPELLINGS that are not aggregates in their own right: the builder
# rewrites each to a base aggregate carrying duplicate_treatment="Distinct"
# (see logical_planner_builders), so `COUNT_DISTINCT(x)` and `COUNT(DISTINCT x)`
# are the same node by the time anything downstream sees them. The map lives here,
# with the registry it rewrites INTO, because two readers need it: the builder that
# performs the rewrite, and reference/window_catalog.py, which has to answer the
# window-support question for the name the USER writes, not the rewritten one.
DISTINCT_SPELLINGS: dict = {
    "COUNT_DISTINCT": "COUNT",
}

# Ordered-set aggregates: `AGG(fraction) WITHIN GROUP (ORDER BY expr)`, the values
# arriving through WITHIN GROUP rather than the argument list. Two readers, like
# DISTINCT_SPELLINGS: the builder that lowers the syntax (and refuses OVER on it),
# and reference/window_catalog.py, which must not claim a window form for them.
ORDERED_SET_AGGREGATES = frozenset({"PERCENTILE_CONT"})


def is_aggregator(name: str) -> bool:
    return name in AGGREGATORS


def aggregator_names() -> list:
    return list(AGGREGATORS.keys())

