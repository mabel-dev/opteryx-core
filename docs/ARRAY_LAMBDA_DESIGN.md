# Array lambdas — TRANSFORM, FILTER, ANY_MATCH, ALL_MATCH

**Status:** APPROVED for build (2026-12-15). D1–D4 ruled (§9). Phases 1 (TRANSFORM) and 2 (FILTER, ANY_MATCH, ALL_MATCH) built 2026-12-16; how they differ from this note is in §12. Phases 3–4 not built.
**Covers:** four higher-order array functions that take a single-parameter lambda.
**Builds on:** `DRAKEN_ARRAY` (offsets + `child_owner`, D.13 in `draken/draken_native.cpp`),
the c-native bytecode VM (`docs/zero_python_expression_engine.md`),
`BC_C_NATIVE_CHILD` / `BC_C_NATIVE_ARRAY`, and the compiler's `_hoist_array_operands`
(`opteryx/managers/execution/compiler.py`).

---

## 1. Motivation

The only way today to change the elements of an array is to explode it and put it back together:

```sql
SELECT id, ARRAY_AGG(LOWER(t))
FROM events CROSS JOIN UNNEST(tags) AS t
WHERE t LIKE 'x%'
GROUP BY id
```

This approach costs a lot and gets the semantics wrong:

- It runs a hash aggregation just to restore the row identity that UNNEST threw away.
- Rows with no matching element disappear. They should give `[]`.
- Rows whose array is NULL disappear. They should give NULL.

With this design the same query is:

```sql
SELECT id, TRANSFORM(FILTER(tags, LAMBDA t : t LIKE 'x%'), LAMBDA t : LOWER(t))
FROM events
```

That is one pass, no aggregation, and every row is kept.

What arrays can do today (`reference/signatures.py`, `reference/expressions.json`):

- functions: `SORT`, `GREATEST`/`LEAST` over an array, `LENGTH`, `UNNEST`;
- access: `arr[i]`;
- membership: `@>`, `@>>`, `= ANY(arr)`, `IN UNNEST(...)`.

The comparison forms of `expr op ALL(array)` plan but do not run (`QUANTIFIED_ALL` notes).
`ALL_MATCH` covers what those forms are for. Replacing their lowering is outside the scope of this note.

How much users actually need this is not measured here. That is the architect's call.

## 2. Scope

| Function | Signature | Returns |
|---|---|---|
| `TRANSFORM(arr, LAMBDA x : body)` | `ARRAY<T>`, `T → U` | `ARRAY<U>` |
| `FILTER(arr, LAMBDA x : pred)` | `ARRAY<T>`, `T → BOOLEAN` | `ARRAY<T>` |
| `ANY_MATCH(arr, LAMBDA x : pred)` | `ARRAY<T>`, `T → BOOLEAN` | `BOOLEAN` |
| `ALL_MATCH(arr, LAMBDA x : pred)` | `ARRAY<T>`, `T → BOOLEAN` | `BOOLEAN` |

A lambda has exactly one parameter. Its body is any scalar expression that compiles to c-native bytecode.
The body may refer to columns of the enclosing row; this note calls these **captures**.

The following are out of scope. Each is rejected at bind time with a message that names it:

- `REDUCE`/fold, which is sequential and rarely needed;
- lambdas with several parameters (element + index, zipping two arrays);
- lambdas as values, or stored anywhere;
- sorting with a comparator;
- `NONE_MATCH`, because under Kleene logic it is exactly `NOT ANY_MATCH`;
- `VECTOR` (fp16) operands;
- STRUCT, which is a separate decision.

## 3. Semantics

| Input | TRANSFORM | FILTER | ANY_MATCH | ALL_MATCH |
|---|---|---|---|---|
| array row is NULL | NULL | NULL | NULL | NULL |
| `[]` | `[]` | `[]` | FALSE | TRUE |
| body NULL on an element | NULL element | element dropped | Kleene | Kleene |

- **FILTER** keeps an element only when the body is TRUE. This is the same rule as `WHERE`.
- **ANY_MATCH:**
  - TRUE if any element gives TRUE;
  - otherwise NULL if any element gives NULL;
  - otherwise FALSE.
- **ALL_MATCH:**
  - FALSE if any element gives FALSE;
  - otherwise NULL if any element gives NULL;
  - otherwise TRUE.
- **Order and NULLs:** element order is preserved, and NULL elements of the input array are passed to the body like any other element.
- **Errors in the body:** the body runs over every element of every row in the morsel. A body error (division by zero, a CAST failure) fails the query. This is the same behaviour a scalar function in a projection has today: no silent NULLs.

Trino and Spark use the same semantics.

## 4. Syntax — `LAMBDA x : body` (D1) — RULED 2026-12-15

`x -> body` cannot be used, because `->` is already Opteryx's JSON operator.

sqlparser 0.63 enables lambdas through `Dialect::supports_lambda_functions()`. With that flag on:

- `parse_prefix` turns *any* identifier followed by `Arrow` into an `Expr::Lambda` (`sqlparser-0.63.0/src/parser/mod.rs:1692`);
- so `payload -> 'a'` would stop being a JSON access everywhere.

Leave that flag `false`.

**Proposal.** Handle the `LAMBDA` keyword in `OpteryxDialect::parse_prefix` (`src/opteryx_dialect.rs:983`):

- When `LAMBDA` is followed by an identifier and then `:`, parse the parameter and body with the parser's public API, and return `Expr::Lambda { syntax: LambdaSyntax::LambdaKeyword }`.
- DuckDB's current syntax is the same (`LAMBDA x : x + 1`).
- sqlparser already has the AST node for it; only its built-in entry point (`mod.rs:1638`) is behind the flag we are leaving off.
- The lookahead keeps a column called `lambda` parsing as an identifier.

**To verify while building:**

- that `:` inside the body does not collide with any colon syntax the dialect accepts;
- a regression test that `col -> 'k'` and `col ->> 'k'` still parse as JSON access in every position.

Alternatives considered:

- `(x) -> body`: rejected, because `(payload) -> 'a'` is valid JSON access today;
- renaming the JSON operator: rejected, because it breaks existing queries.

## 5. Names (D2) — RULED 2026-12-15

**Ruling:** `ANY_MATCH` / `ALL_MATCH`, the Trino names.
- ClickHouse's `arrayExists` / `arrayAll` were rejected.
- Overloading `ANY(arr, LAMBDA …)` / `ALL(arr, LAMBDA …)` was considered and rejected. In that form `x op ANY/ALL(arr)` would have been sugar for the two-argument call. One more strike against it: a leading `SELECT ALL(…)` parses as the `SELECT ALL` modifier.
- `TRANSFORM` / `FILTER` are unchanged; the `FILTER` parse risk below still applies.


The proposal is `TRANSFORM`, `FILTER`, `ANY_MATCH`, `ALL_MATCH`:

- Trino uses these exact names; Snowflake and Databricks/Spark use `TRANSFORM`/`FILTER`.
- Existing array functions use plain names (`SORT`), not an `ARRAY_` prefix.

**Risk:** `FILTER` is a keyword, used by the aggregate `FILTER (WHERE …)` clause (`supports_filter_during_aggregation`). Phase 1 must show that `FILTER(arr, LAMBDA …)` parses as a function call in the select list, in `WHERE`, and nested. If it doesn't, the name becomes `ARRAY_FILTER`, and `ARRAY_TRANSFORM` follows for symmetry.

## 6. Planning (Python)

### 6.1 Logical plan

`Expr::Lambda` becomes a `LAMBDA` node carrying `params` and `body`. A LAMBDA is legal only as the second argument of the four functions above. Anywhere else, binding fails with:

> LAMBDA is only allowed as the second argument of TRANSFORM, FILTER, ANY_MATCH or ALL_MATCH.

### 6.2 Binder

1. **Bind the array argument.** It must be `ARRAY`; its element type comes from `column_type.element` (§14).
2. **Open a lambda scope.** The parameter name maps to a synthetic column of the element type, with a fresh identity.
   - Name lookup tries the lambda parameter first, so it shadows an outer column with the same name, as in Trino and Spark.
   - A qualified name (`t.x`) always resolves in the outer scope.
3. **Bind the body.** Reject, with explicit errors:
   - aggregates;
   - window functions;
   - subqueries, correlated or not;
   - a LAMBDA in any position other than a higher-order call.

   Nested higher-order calls are allowed (§7.5).
4. **Type the result.**
   - `TRANSFORM` returns `ARRAY<type(body)>`.
   - `FILTER`, `ANY_MATCH` and `ALL_MATCH` require a BOOLEAN body; an untyped NULL literal is accepted.
5. **Record the captures.** The node keeps the set of outer columns that the body references.
   - Captures count as references for column pruning.
   - The parameter's identity never reaches projection pushdown or scan pruning. `merge_desugar.py:506` already treats `Lambda` as its own scope; the binder needs the same rule.

### 6.3 Optimizer

- **Constant folding** runs `execute_bytecode` over a one-row morsel (the zero-Python decision). `TRANSFORM([1,2], LAMBDA x : x + 1)` should fold without special-casing. The test plan covers this.
- **Audit list.** Every strategy that walks or rewrites expression trees must treat a LAMBDA body as its own scope. A body column must never be pushed into, deduplicated with, or substituted from the outer plan. This covers:
  - predicate pushdown;
  - common-subexpression and identity hashing;
  - project fusion;
  - `expression_traits`.

  Phase 1 enumerates the strategies by grepping for tree walkers and adds a test for each one that touches lambdas.
- **Scan pushdown:** `ANY_MATCH` in `WHERE` is an ordinary predicate and is not pushed into the scan.

### 6.4 Compiler

**Hoisting array operands.** Add the four functions to `_ARRAY_CONSUMING_FNS`.

- This makes the array argument a column. A computed array is turned into its own projected column by `_hoist_array_operands`, exactly as `SORT(SPLIT(...))` is today; that query runs on the current build.
- So chaining works with no new mechanism. For example, in `TRANSFORM(FILTER(tags, …), …)` the inner FILTER becomes a column, then TRANSFORM consumes it.
- It also keeps the standing rule that an ARRAY is only ever a program's *final* result: there is a single `out_child` (evaluation.pyx:1999/2072).

**A new opcode, `BC_ARRAY_LAMBDA`.**

- It consumes the array operand from the stack, using the existing `BC_C_NATIVE_CHILD` resolution to reach the elements.
- `op_code` is one of `{TRANSFORM, FILTER, ANY, ALL}`.
- `TRANSFORM` and `FILTER` also carry `BC_C_NATIVE_ARRAY`.
- `ctx_ptr` points at a plan-time struct holding:
  - the body program(s);
  - the capture column indices in the outer layout;
  - the type of the body result.

**Compiling the body.** The body compiles to its own `CompiledBytecode` against an *element layout*:

- slot 0 is the parameter;
- slots 1..k are the captures, in a fixed order.

The body must be `is_all_c_native`, the same rule every expression follows; if it isn't, planning fails. There is no fallback.

**Nested program, not inline region (D3 — RULED 2026-12-15).** The body runs over a different row domain: m elements, not n rows. An inline region in the style of `BC_LAZY` would put two row domains on one stack. A nested program keeps the VM's invariant that every stack slot has the morsel's length, and lets the VM run the body by calling itself, unchanged.

## 7. Execution (native, nogil)

For each `BC_ARRAY_LAMBDA`, per morsel.

**Inputs:**

- `P`: the parent array, n rows. It is always dense with identity selection (D.13 layout comment).
- `o[0..n]`: P's int32 offsets.
- `C`: P's child vector.

### 7.1 Element domain

The elements to process are `[o[0], o[n])`, so `m = o[n] − o[0]`. Every element in that range belongs to a row of this morsel.

`parent_row[j]` (uint32, length m) is filled in one pass over the offsets. It costs 4m bytes.

### 7.2 Element morsel E (length m)

**Column 0, the parameter.** A view of C over the element range:

- same `data`;
- `selection + o[0]`, which is correct for identity and dict selections alike;
- if `o[0] ≠ 0` and C has a validity bitmap, the bitmap is shifted into a new m-bit buffer, because DrakenVector has no bit offset.

**Captures.** For an outer vector V of length n:

- Non-constant V gets a view with:
  - selection `sel'[j] = V.selection[parent_row[j]]`;
  - `data` borrowed through `VectorOwner::data_source`;
  - validity gathered per element, because validity is per logical row.
- Constant V stays constant, with its length set to m; no gather.

A non-constant capture is the only per-element copy: 4m bytes of codes plus m bits of validity.

**Shape (§11).** The capture view has `data_length = V.data_length` and `length = m`, so the canonical predicates classify it correctly. `flags = 0`, meaning "don't know"; `DRAKEN_SEL_IDENTITY` is never set. No shape dispatch is introduced; every kernel sees the uniform `data[selection[i]]` access.

### 7.3 Body

The body runs through the same nogil span the engine uses for any expression (`_dv_eval_span_cxx`), with E as its morsel. Its result `R` has length m.

### 7.4 Fold

- **TRANSFORM.**
  - Output offsets are P's offsets rebased to 0 (n+1 int32).
  - Output validity is P's validity.
  - The child is R.
  - Nothing is done per element beyond the body itself.
- **FILTER.**
  - Keep the elements where R is TRUE; NULL counts as not kept.
  - New offsets come from a prefix count over the segments.
  - The child is a selection view of C over the kept indices (`mask_indices`), so the data is not copied.
- **ANY_MATCH / ALL_MATCH.**
  - Kleene reduction per row over the segment `[o[i]−o[0], o[i+1]−o[0])` of R.
  - A row stops early once its value is decided.
  - A NULL array row gives NULL.
  - Output is a BOOL vector of length n.

**Ownership.** Buffers the result references must be adopted into the result's `child_owner` through the existing `BC_C_NATIVE_ARRAY` / `VecResult.child` path:

- R, for TRANSFORM;
- C's data and the kept codes, for FILTER.

Everything else is released at the end of the instruction: E, `parent_row`, and the capture views.

### 7.5 Nested lambdas

`TRANSFORM(arr_of_arr, LAMBDA a : TRANSFORM(a, LAMBDA b : b + 1))` needs no new code:

- the inner array operand is column 0 of E, an ARRAY view whose child the inner instruction reaches through the same resolution;
- an inner body that captures the outer parameter is capturing a column of E.

This depends on E's columns being backed by VectorOwners rather than bare DrakenVectors, which has to be verified in Phase 1. If they aren't, nested lambdas are rejected at bind time until they are.

### 7.6 Cost and memory

**Cost.** The body does O(m) vectorised work with the same kernels a top-level expression uses. The overhead on top is:

- the row map, 4m bytes;
- 4m bytes plus m bits per non-constant capture;
- one O(n + m) fold pass.

There is no per-element interpretation, no Python, and the GIL is never taken.

**Memory.** m can be much larger than n: 64K rows × 1K elements is 64M elements, and 256 MB for `parent_row` alone.

**Default (not a decision, per the perf-trade-off rule):** split the element domain into contiguous row ranges, each holding at most one morsel's worth of elements:

- run the body on each range;
- concatenate the results; rows are independent, so the answer doesn't change;
- the bound is the engine's morsel row target;
- a single row with more elements than the bound runs as its own range.

Measure the effect once it is built.

## 8. Arrays computed inside the body (D4) — RULED 2026-12-15: B

Hoisting (§6.4) works on the *outer* program. A body like `LAMBDA s : LENGTH(SPLIT(s, ' '))` has the same problem inside the element domain: SPLIT would produce an ARRAY that isn't the body's final result, which breaks the single-`out_child` rule.

- **A. Reject in v1.** A body may not consume an array it computes itself. Binding fails with a message that names the expression. The array *parameter* (nested lambdas) and ARRAY-typed captures are still fine, because both are columns of E.
- **B. Hoist inside the body.** Compile the body as an ordered list of programs: each hoisted sub-array becomes a new column appended to E, and the last program produces R. This is the outer mechanism applied to E, with `_hoist_array_in_tree` run against the element layout.

**Recommendation: B.** It is the same mechanism and adds no new concept. A, by contrast, rejects `LAMBDA s : LENGTH(SPLIT(s, ' '))`, a body users will naturally write.

## 9. Decisions for the architect

| # | Decision | Recommendation |
|---|---|---|
| D1 | Lambda syntax | **RULED:** `LAMBDA x : body` (keyword case-insensitive, so `lambda x: x` too), parsed in the dialect's `parse_prefix`; `supports_lambda_functions` stays off (§4) |
| D2 | Function names | **RULED:** `ANY_MATCH` / `ALL_MATCH`. `TRANSFORM` / `FILTER` stand, with `ARRAY_` prefix only if `FILTER` won't parse (§5) |
| D3 | Body representation | **RULED:** separate program run by the VM calling itself, not an inline region (§6.4) |
| D4 | Arrays computed inside the body | **RULED:** B, hoist inside the body (§8) |

## 10. Phases

Each phase leaves `make q` green. Sign-off needs `make slt` and `make ci`.

1. **Parse, bind, TRANSFORM.**
   - Dialect `LAMBDA` prefix and the `LAMBDA` node.
   - Binder scope, types and rejections.
   - Audit of the optimizer strategies.
   - Compiler opcode with the array operand hoisted.
   - VM: element morsel, capture views, element-domain chunking, and the TRANSFORM fold.
   - JSON `->`/`->>` regression tests.
2. **FILTER, ANY_MATCH, ALL_MATCH.** Their folds and the Kleene tables.
3. **Arrays computed inside the body** (D4-B).
4. **Reference catalog.** Signatures and examples go in through the generators in `dev/`, never by hand-editing `reference/`. The docs for array functions get updated at the same time.

## 11. Tests

**Semantics:**

- every cell of the §3 table, for all four functions;
- NULL elements inside the input array;
- arrays that are all NULL, all TRUE, all FALSE, and mixed.

**Captures:**

- a dense outer column;
- a dictionary-encoded outer column;
- a constant outer column (`WHERE k = 5` makes it constant);
- a NULL outer value;
- a capture of the same column the array comes from.

**Scoping:**

- the parameter shadows a column of the same name;
- a qualified `t.x` reaches the outer column;
- a column called `lambda`.

**Composition:**

- `TRANSFORM(FILTER(...))`;
- `FILTER(SPLIT(...))`;
- `SORT(TRANSFORM(...))`;
- nested lambdas over `ARRAY<ARRAY<T>>`;
- `ANY_MATCH` in `WHERE`, `HAVING` and `CASE`.

**Folding:** a lambda over a literal array is folded at plan time.

**Rejections, each with an exact message:**

- a LAMBDA outside a higher-order call;
- an aggregate, window function or subquery in the body;
- a non-BOOLEAN predicate;
- a non-ARRAY operand;
- a second parameter.

**Scale:**

- a morsel whose element count crosses the chunk bound;
- a single row larger than the bound;
- `o[0] ≠ 0` with a validity bitmap present.

**Regression:** `->` and `->>` everywhere they parse today.

**sqllogictest:** a group for array lambdas.

## 12. As built

### Phase 1 — 2026-12-16

TRANSFORM runs end to end. Where the build differs from §6–§7:

- **Opcode.** No new `BC_ARRAY_LAMBDA` opcode. TRANSFORM compiles to a `BC_FUNCTION` with `BC_INSTR_C_NATIVE | BC_C_NATIVE_CHILD`, whose kernel (`_array_transform_kernel`, evaluation.pyx) carries the body program in its plan-time context (`ArrayLambdaBody`). Arguments: the array, the captures, then the child.
- **Element views (§7.2).** Every column of E, the parameter included, gets its own gathered selection codes (and validity, when the source has one); `selection + o[0]` is not used. Element views therefore never depend on P being dense with identity selection, which a narrowed CASE/AND branch breaks. A constant source with no validity stays constant.
- **Fold (§7.4).** TRANSFORM's child is copied out of the body's arena by concatenation (R can be a view of its own inputs, as in `LAMBDA x : x`), not adopted.
- **Chunking (§7.6).** Built. Chunks are row ranges of at most 65,536 elements; a larger row is a chunk of its own. Each chunk runs in its own frame arena; the results are joined with draken's `concat_owners`, which moved out of `draken_native.cpp` into the Python-free `morsels/cxx_morsel_ops.cpp` for this. The bound is a constant; it has not been measured.
- **Body refusals** are made when the logical plan is built (`logical_planner_builders.lambda_function`): aggregates, window functions, subqueries. A body whose result is ARRAY or NULL, an array computed inside the body (Phase 3), and nested lambdas are refused with an explicit message.
- **Folding.** A lambda over a literal array is not folded at plan time: no ARRAY result folds today.
- **Catalog.** `reference/expression_catalog.py` has a `LAMBDA` entry; its exhaustiveness check requires one for every builder.

### Phase 2 — 2026-12-16

FILTER, ANY_MATCH and ALL_MATCH run end to end, on the same kernel as TRANSFORM (`ArrayLambdaCtx.op` picks the fold) and the same chunk driver (`run_chunks`, element_domain.cpp). Where the build differs from §6–§7:

- **FILTER's child (§7.4)** is a copy of the kept elements (`draken_lz_narrow`), not a selection view of C: a view would borrow C's buffers past the instruction, and VecResult has no way to keep them alive. So FILTER over ARRAY, VECTOR or NULL elements is refused, as TRANSFORM's body results are.
- **Memory.** FILTER and the matches release each chunk's arena once the chunk is folded; only TRANSFORM keeps them until its concat.
- **Predicates as filters.** ANY_MATCH / ALL_MATCH carry `BC_RESULT_WRAP_AS_BOOL` (their result is a dense n-row BOOL), so they are accepted as WHERE / HAVING predicates.
- **HAVING** skips a lambda's parameter in its grouped-column check (`lambda_parameter_references`, opteryx.expression).
- **The `FILTER` name** parses as a function call in the select list, WHERE and nested (§5's risk); the aggregate `FILTER (WHERE …)` clause still reaches its own refusal.
- **Body type.** A non-BOOLEAN predicate is refused at bind time; an untyped NULL body is accepted (every element NULL).

### Additions — 2026-12-16

- **Grouping checks.** Both checks over the SELECT list / ORDER BY above a grouping (`_check_projection_grouped`'s walk and `_rebase_over_aggregate`) skip a lambda's parameter, as HAVING does, so `FILTER(ARRAY_AGG(name), LAMBDA x : …)` binds.
- **Arrays computed inside a body** (`LENGTH(SPLIT(x, ' '))`) are refused at bind time (`higher_order._refuse_inner_arrays`), naming the sub-expression, instead of failing at execution. Phase 3 lifts this.
- **Row values in a body reuse the row's columns (architect ruling 2026-12-16).** A body sub-expression that reads no lambda parameter, and holds no lambda of its own, is a row value: it binds to the row scope's column for the same expression, kept aside by `open_lambda_scope` in `lambda_outer_schemas` and consulted only by `inner_binder`'s reuse step, never by name lookup. Over a GROUP BY that is the only way to read a group-key expression, whose operands the grouping dropped (`LAMBDA x : x || CAST(LENGTH(name) AS VARCHAR)` under `GROUP BY LENGTH(name)`); the compiler then loads it as a captured column. The §6 rule is unchanged for anything that reads a parameter: `x + 1` in a body never reuses an outer `x + 1`, including when the parameter shadows a column of the same name. A nested lambda keeps the outermost row scope, never its parent's per-element `$derived`.

