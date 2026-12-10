# TIME type: plan to make it a working type (2026-12-09)

Status: every decision RULED (A, B 2026-12-09; C, D, E 2026-12-10); P0-P4 and the C/E follow-ups BUILT
(uncommitted). Nothing open.

Note: the 2026-10-26 ruling ("parquet is canon") had made TIME an INT64 vector + TIME descriptor in every
scan. The architect overrode that part on 2026-12-09: the values stay parquet's (microseconds since
midnight), the tag is TIME64, as DATE and TIMESTAMP carry DATE32 and TIMESTAMP64.

## 1. Where TIME stands (probed on main, 2026-12-09)

Works:
- `CAST('17:30:00' AS TIME)`, `'09:30'::TIME`, fractional seconds, `CURRENT_TIME`.
- `CAST(time AS VARCHAR)` → `'17:30:00.000000'`; `CAST(time AS INTEGER|FLOAT64)` → microseconds.
- Parquet TIME columns of every unit (time32 s/ms, time64 us/ns) scan, ORDER BY, MAX.
- ORDER BY, GROUP BY, DISTINCT, MIN/MAX, UNION, window ORDER BY over a TIME column.

Refused at bind time (no rule exists):
- every comparison: `=`, `<>`, `<`, `<=`, `>`, `>=`, BETWEEN, IN, a join `ON a.t = b.t`
  (`operator_map.py` has no TIME rows at all), though `reference/types.json` says TIME is comparable
  with TIME;
- `TIME - TIME`, `TIME ± INTERVAL`, `DATE + TIME`;
- EXTRACT, DATEDIFF, TIMEDIFF, FORMAT_TIMESTAMP (deliberately: `tests/sql/test_calendar_functions_refuse_time.py`);
- GREATEST/LEAST, HASH.

Defects (wrong or crashing, not refusals):
- D-a `COALESCE(NULL, time)` and `CASE ... THEN time ... END` → `ValueError: vector_attach_logical_type:
  TIME descriptor requires a TIME32/TIME64 vector`.
- D-b `CAST(timestamp AS TIME)`: `NotSupportedError` on a column, but on a literal
  `SqlError: Cannot parse 1767288600000000 as time` — two different answers, the second a misleading one.
- D-c `CAST('17:30:00.123456789' AS TIME)` silently drops the nanoseconds (→ .123456) where the other
  over-precise inputs are refused.
- D-d The same TIME value reaches Python in two forms: a `CAST` column gives `datetime.time`, a parquet
  column or a constant gives the integer `63000000000`.

## 2. The root cause: TIME has no single physical form

Three producers disagree:

| producer | vector type | declared ColumnType |
|---|---|---|
| `CAST(varchar AS TIME)` | `DRAKEN_TIME64` (us) | `TIME()` → TIME64 |
| parquet / every format folded into it | `DRAKEN_INT64` (us) + LogicalKind TIME | TIME (canonical us) |
| a folded constant | INT64 | TIME |

and `logical_type.TIME(unit)` declares `TIME32` for s/ms units, which no producer makes. CLAUDE.md §14
says `ColumnType.physical` IS the native type; for TIME it is not. D-a and D-d come straight from this, and
every kernel added for TIME would otherwise need to accept both TIME64 and INT64.

**Fixing this first is the prerequisite for everything else.**

## 3. Phases

Each phase is shippable on its own and ends with `make q` + `make slt`.

**P0 — one physical form (prerequisite). BUILT 2026-12-09.**
TIME is `DRAKEN_TIME64`, int64 microseconds since midnight, everywhere: parquet/avro/orc scan, folded
constants, the cast kernels. Delete the TIME32 branch and the unit parameter from `logical_type.TIME()`.
Drop the INT64 acceptance in `draken_cast_time_to_string`. TIME64 shares the int64 kernels where that is
already the pattern (hash.h D.9 aliases, sort.hpp). Fixes D-a and D-d. Touches: rugo scan tagging,
`_rugo_schema.py`, constant materialisation in `compiled_expression.pyx`, `logical_type.py`, `cast_temporal.cpp`.

As built: the parquet scan (`native_parquet_scan_source.hpp`) emits TIME64 rescaled to us; the avro/ORC
builder (`native_avro_scan_source.hpp`) stops converting TIME64 to INT64; the typed-NULL fill takes the
declared TIME64; a folded int constant tagged TIME64 materialises as TIME64; `logical_type.TIME()` has no
unit and `TIME[s|ms|ns]` no longer parse (only `TIME[us]`); `column_type_from_vector` refuses a TIME vector
that is not TIME64 us; `draken_cast_time_to_string` takes TIME64 only; the writer's TIME32 builder is gone.
Every producer (parquet us/ms, avro, ORC, CAST, CURRENT_TIME, typed NULL, COALESCE, CASE) is TIME64 and
reaches Python as `datetime.time` (tests/unit/connectors/test_time_across_formats.py). Draken keeps its
TIME32 type as a library type; engine lists that still name TIME32 alongside TIME64 mirror C++ support sets
and were left. Found, not fixed at P0 (fixed in P2): `CAST(time AS INTEGER)` worked only on a folded constant,
and `READ_PARQUET(...) UNION SELECT <constant>` raises `KeyError: ()` for any type, not only TIME.

**P1 — comparison. BUILT 2026-12-09.**
TIME×TIME rows for Eq/NotEq/Lt/LtEq/Gt/GtEq/InList/NotInList in `operator_map.py`; the compare kernels
take TIME64 as int64 (same unit on both sides after P0, so no `draken_temporal_cmp` routing). Joins,
BETWEEN, IN follow. TIME vs DATE/TIMESTAMP stays refused (types.json already says so). Add TIME to
GREATEST/LEAST. Parquet predicate pushdown and statistics pruning on TIME columns are a separate
follow-up: check `parquet_io/predicates.py` does not prune on TIME until it is taught to.

As built: eight TIME rows in `operator_map.py` (TIME×TIME Eq/NotEq/Lt/LtEq/Gt/GtEq, TIME×ARRAY
InList/NotInList); `draken_compare_dv` takes TIME64 in its int64 group; `draken_in_list` reads TIME64 as
int64; GREATEST/LEAST over ARRAY<TIME> (`function_array_json.cpp`, result TIME[us], NULLs skipped).
BETWEEN, joins, CASE conditions and HAVING follow with no further change. Checked: TIME predicates do NOT
prune parquet row groups today (every row group of an ms/us/ns file is decoded), so answers are right for
every stored unit; teaching pruning to rescale a file's TIME statistics is a follow-up. TIME against
DATE/TIMESTAMP/INTEGER/VARCHAR stays refused. Tests: tests/unit/connectors/test_time_comparisons.py.
Found, not fixed: GREATEST/LEAST/SORT over ARRAY<DATE> are refused by the kernel (element type 30).

**P2 — casts. BUILT 2026-12-09.**
`CAST(timestamp AS TIME)` = time of day (microseconds since midnight of the timestamp, after any offset —
see decision E). `CAST(time AS TIMESTAMP)` stays refused (no date). Literal and column paths give the same
answer (D-b). Refuse more than 6 fractional digits instead of truncating (D-c), or document truncation.

As built: new kernels `draken_cast_timestamp_to_time64` (time of day in UTC from any source unit, floor so
pre-epoch lands in 0..24h, ns drops sub-us) and `draken_cast_time64_to_int64` (us since midnight), both in
`cast_temporal.cpp` and on `_c_native_cast`. The literal fold (`_cast_literal_value`) now has a TIME
branch that answers exactly as the column does: a pair with no kernel raises the column's
`CAST X → Y is not supported`; TIMESTAMP→TIME, TIME→TIME, TIME→INTEGER fold to the kernel's value.
`_parse_time` mirrors the kernel's `parse_iso_time` (HH:MM[:SS[.f{1,6}]], 1-2 digits per field, no
surrounding space; >6 fractional digits refused, not truncated). A TIMESTAMP carrying a non-zero offset is
refused (decision E open). Behaviour change: `CAST(<time literal> AS FLOAT64|BOOLEAN|DATE)` used to fold to
a value and is now refused, as the column always was. Tests: tests/unit/connectors/test_time_casts.py.
Found, not fixed (TIMESTAMP, not TIME): `CAST(ts AS FLOAT64)` and `CAST(ts AS BOOLEAN)` fold on a literal
but are refused on a column; a TIMESTAMP string with >6 fractional digits is truncated (by design, per
value_parsing's comment) while TIME now refuses.

**P3 — functions. BUILT 2026-12-09.**
- `EXTRACT(HOUR|MINUTE|SECOND|MILLISECOND|MICROSECOND FROM time)`; YEAR/MONTH/DAY… refused at bind.
- `TIMEDIFF(time, time)` → whole hours, truncated toward zero (designed earlier this week: second
  overload, `time` type family, kernel gather branch). Whether DATEDIFF also takes TIME is decision C.
- `DATE_TRUNC('hour'|'minute'|'second', time)` → TIME.
- FORMAT_TIMESTAMP over TIME with time-only tokens (%H %M %S %f); date tokens refused at bind.

As built: every kernel reads a TIME64 as the TIMESTAMP (us) on 1970-01-01, so no new kernel. Each function
has a TIME overload (new `time` type family in catalog.pyx): `EXTRACT_time` (domain hour, minute, second,
millisecond, microsecond), `TIMEDIFF_time` (TIME, TIME), `TRUNC_time` (domain hour/minute/second, returns
TIME), `FORMAT_TIMESTAMP_time`. A wrong part/unit is refused at plan time by the overload's domain.
Choices made (say if wrong): MILLISECOND/MICROSECOND are the fraction of the second as a field (BigQuery:
0-999 / 0-999999), matching SECOND being 0-59 — Postgres/DuckDB would include the seconds; they are on the
TIME overload only, TIMESTAMP's EXTRACT domain is unchanged. `%f` (6-digit microseconds, Python's
spelling) is new in the shared formatter, so TIMESTAMP gets it too. A date token over a TIME is refused
when the expression runs (folding, for a literal) by the kernel, the same point an unknown token is refused
for TIMESTAMP, not at bind — one token list, in temporal_format.h, rather than a second copy in Python.
DATEDIFF, TIME_BUCKET, UNIXTIME still refuse TIME (decision C open). Fixed on the way: the TRUNC range
rewrite (predicate_rewriter.py) read a TIME literal's microseconds as epoch seconds; it now leaves TIME
comparisons as written. Tests: tests/unit/connectors/test_time_functions.py; test_calendar_functions_refuse_time.py
keeps TIME refusals only for the three functions without a TIME overload.

**P4 — arithmetic. BUILT 2026-12-09 (decision A: wrap).**
- `TIME - TIME` → INTERVAL.
- `TIME ± INTERVAL` → TIME, wrapping round midnight (Postgres) — or refused for a day/month part.
- `DATE + TIME` → TIMESTAMP.

As built: six rows in `operator_map.py` (TIME−TIME → INTERVAL; TIME±INTERVAL, INTERVAL+TIME → TIME;
DATE+TIME and TIME+DATE → TIMESTAMP — the reverse order added for symmetry with INTERVAL+TIMESTAMP), a TIME
arm in `draken_binop` (binop_dispatch.cpp) and `_c_native_binop`. Kernels in `interval_ops.h`: TIME−TIME
reuses `temporal_minus_temporal` (no wrap: 01:00−23:00 = −22h); `time_plus_interval` reuses
`interval_apply_to_temporal` on 1970-01-01 then reduces modulo 24h, so a day or month part (whole days)
leaves the time unchanged; `date_plus_time` is new. Fixed on the way: `reorder_interval_calc`
(predicate_rewriter.py) rewrites `end - start > iv` to `end > start + iv`, which is wrong once `+` wraps
(`t - u > INTERVAL '1' HOUR` kept a −22h row); for TIME it now anchors both sides on 1970-01-01
(`DATE '1970-01-01' + t`), which is the TIMESTAMP rewrite exactly. Tests:
tests/unit/connectors/test_time_arithmetic.py.

## 4. Decisions for the architect

A. **Midnight. RULED 2026-12-09: as recommended.** TIME ± INTERVAL wraps modulo 24 h (Postgres, SQL standard) — 23:00 + 2 h = 01:00. A
   *difference* (TIME - TIME, TIMEDIFF) does not wrap: 23:00 → 01:00 is −22 h. Recommend both as stated.
B. **One physical form (P0).** TIME64 microseconds everywhere (recommended; matches DATE32/TIMESTAMP64
   having their own tags), or INT64 + TIME descriptor everywhere (what parquet does today) and retire the
   TIME64 tag. Nanosecond TIME (parquet time64[ns]) is already cut to microseconds on read; this keeps it so.
C. **DATEDIFF over TIME. RULED 2026-12-10: accept TIME.** Built: `DATEDIFF_time` (two TIMEs, parts hour down to
   microsecond, DATEDIFF's floor — 23:00→01:30 is −22 hours where TIMEDIFF says −21) and `TIME_BUCKET_time`
   (second/minute/hour from midnight, returns TIME; `draken_time_bucket` takes TIME64). UNIXTIME still refuses a
   TIME: a TIME has no epoch seconds. Was: Allow `DATEDIFF('minute', t1, t2)` for parts up to HOUR, or keep TIME to
   TIMEDIFF alone. DATEDIFF still floors for sub-day parts (asymmetric, like TIMEDIFF was); whether that
   changes is its own decision.
D. **`24:00:00`. RULED 2026-12-10: refused** (as it already was; tests/unit/connectors/test_time_casts.py). Was: Refused today; Postgres accepts it as end of day. Recommend keep refusing.
E. **TIMESTAMP → TIME with an offset. RULED 2026-12-10: agree with EXTRACT.** EXTRACT(HOUR) reads the
   stored UTC instant (draken_date_part has no offset input), so the cast gives the UTC time of day; the refusal
   is gone on both paths. Checked on a skene column at +05:00: displayed 22:30, EXTRACT 17, CAST 17:30. Was: Take the wall-clock time in the stored offset, or UTC.
F. **Order.** P0 → P1 → P2 → P3 → P4, each its own change. P1 alone makes TIME usable in WHERE and joins.

## 5. Size

P0 is the largest and riskiest (it touches scan output for every TIME column). P1–P3 are each small: table
rows, kernel aliases, one function overload at a time. Each phase needs SLT cases (both parquet-sourced and
CAST-sourced TIME, since those are the two producers today) and docs/examples updates via `make reference`.
