# Our own Iceberg REST catalog client

Status: D1–D3 RULED 2026-12-26 (§9). Steps 1 and 2 (§11) built 2026-12-26, uncommitted; step 3 measured on the LAN x86 box, EC2 not run. Tracked in Jira: epic CORE-18, steps CORE-19, CORE-20 and CORE-21.
Repo changed: `opteryx-iceberg`. No engine change.
Spec: Iceberg REST catalog OpenAPI, and the table spec's "Table Metadata" JSON.

## 1. Why

`opteryx-iceberg` already reads and writes every manifest, manifest list and data file itself.
`pyiceberg` remains only as the catalog client, but importing it is most of an Iceberg server's
start-up.

Process start to end of imports, medians, ms (core 26.12.4074, `opteryx-iceberg` 0.2.4,
2026-12-26, rounds interleaved):

| Imported | Linux, cached | Linux, files evicted | Mac, cached |
|---|---|---|---|
| `opteryx` + `session()` | 157 | 227 | 78 |
| + `opteryx_iceberg` today | 788 | 949 | 264 |
| + the same without `pyiceberg` | 343 | 470 | 154 |
| + also without `opteryx_catalog.iops.gcs` | 276 | 373 | 131 |

- Removing `pyiceberg` saves **445 / 479 ms** on Linux and 110 ms on the Mac. The new client's own
  import cost is not in these figures.
- "Evicted" clears file contents, not directory metadata. Not measured on EC2.
- The `gcs` row is a separate change in `opteryx-catalog` (import `google.auth` on use). It is not
  part of this design. Built 2026-12-26 as CORE-22, uncommitted: first row 458 → 387 ms cached,
  670 → 572 ms evicted.
- Removing `requests` as well saves nothing: `opteryx_catalog` already imports it. We keep it.

Table loads get cheaper too. Parsing table metadata (105 columns, Mac): 1,000 snapshots 2.7 ms in
`pyiceberg`, 0.85 ms in `json.loads`; 5,000 snapshots 13.4 and 4.2 ms. Our model adds a little to the
second figure.

## 2. Scope

In: a REST client covering exactly the calls `metastore.py`, `dataset.py` and `writes.py` make
today, and `pyiceberg` gone from the REST path altogether.

Out, unchanged from today: views, rename, register, server-side scan planning, vended storage
credentials, writing v1/v3 or partitioned tables, merge-on-read deletes.

"Done" means `import opteryx_iceberg`, then a REST read and a REST write, load neither `pyiceberg`
nor `pydantic`.

## 3. Shape

| Module | Holds | Approx. lines (judgement) |
|---|---|---|
| `errors.py` | The catalog exceptions, each carrying `.status_code` | 60 |
| `metadata.py` | `Table`, `Metadata`, `Schema`, `Field`, types, `Snapshot`, parsed from JSON | 250 |
| `rest.py` | `RestCatalog`: session, sign-in, config, the calls in §4 | 350 |
| `sigv4.py` | The AWS request signer (D2), imported on use | 150 |
| `pyiceberg_catalog.py` | Adapter for SQL / Hive / Glue; the only module importing `pyiceberg` | 200 |

`RestCatalog` and the adapter offer the same methods, so nothing above them knows which it has:

`load_table`, `table_exists`, `list_tables`, `list_namespaces`, `namespace_exists`,
`create_table(stage=)`, `drop_table`, `create_namespace`, `drop_namespace`,
`commit(table, requirements, updates)`, and `endpoints` (what the service offers, or `None`).

Updates and requirements are plain dicts in the REST protocol's JSON form.

## 4. REST calls

Paths are under `{uri}/v1/{prefix}/`; `config` and the default token path have no prefix.

| Method | Request | Specific statuses |
|---|---|---|
| start-up | `GET config?warehouse=` | |
| `list_namespaces` | `GET namespaces`, paged | 404 no namespace |
| `namespace_exists` | `HEAD namespaces/{ns}`; `GET` if `HEAD` is not offered | 404 false |
| `create_namespace` | `POST namespaces` | 409 exists |
| `drop_namespace` | `DELETE namespaces/{ns}` | 404 missing, 409 not empty |
| `list_tables` | `GET namespaces/{ns}/tables`, paged | 404 no namespace |
| `load_table` | `GET namespaces/{ns}/tables/{t}` | 404 no table |
| `table_exists` | `HEAD` the same; `GET` if not offered | 404 false |
| `create_table` | `POST namespaces/{ns}/tables`, with `stage-create` for CTAS | 404 no namespace, 409 exists |
| `drop_table` | `DELETE …/{t}?purgeRequested=false` | 404 no table |
| `commit` | `POST namespaces/{ns}/tables/{t}` | 409 conflict |

Rules carried over:

- **Config** merges as `defaults` < ours < `overrides`. The guard that refuses a server changing
  `uri`, `auth`, `token`, `header.*` and the rest moves in unchanged.
- **Endpoints**: use the list the service publishes, else the spec's default set. A call not offered
  is refused before it is sent. `access.py` keeps its check, against strings instead of
  `pyiceberg.Capability`.
- **Paths**: each namespace level is percent-encoded and joined with the configured
  `namespace-separator`, default `%1F`.
- **Paging** follows `next-page-token` until it is absent or empty.
- **Storage properties** for a table are, lowest priority first: catalog properties, table
  properties, the served `config`, then the longest-prefix match in `storage-credentials`. They
  feed the identity check in `fileio.py`, so a vended credential is still refused, not ignored.
- **Headers**: `X-Iceberg-Access-Delegation` keeps today's default, and `header.*` properties apply.
- **Other properties** honoured as today: `ssl` (CA bundle, client certificate; operator only),
  `rest-page-size` and `snapshot-loading-mode`.

### 4.1 Network safety

`egress.harden(session)` is unchanged and stays on `requests`. A tenant's client hardens its one
session **before** the token request, which is the first thing sent.

### 4.2 Sign-in

| Properties | Behaviour |
|---|---|
| `token` | Sent as a bearer token |
| `credential` | OAuth2 client credentials, posted to `oauth2-server-uri` or `{uri}/v1/oauth/tokens`, with `scope` (default `catalog`), `audience`, `resource` |
| `auth={"type":"google"}` | `google.auth.default`, imported on use |
| `rest.sigv4-enabled` | Operator only; see D2 |
| none | No `Authorization` header |

On 401 or 419 with a `credential`, fetch a new token and retry once. This is safe for a commit: the
service rejected the request without applying it. The refresh takes a lock, so concurrent queries
fetch one token. Nothing else is retried.

`auth` types that import a class by name, and basic and Entra sign-in, are not reimplemented. Only
an operator could reach them; they raise an error naming the type.

### 4.3 Errors

Each exception carries `.status_code` (the name `control.opteryx` reads), replacing the walk through `__cause__.response`. `is_final` keeps
its meaning: 501, and any 4xx except 408, is final. A 5xx, a timeout or a dropped connection is not,
so `_publish` still asks the catalog whether the commit landed and deletes nothing if unsure.

An error body that is not Iceberg's JSON error is reported by status and reason only. Today its
text is quoted back to the tenant.

## 5. Table metadata

Parsed once from the JSON served inline; there is no separate `metadata.json` read for REST.

- Format versions 1, 2 and 3 are read. Anything else is refused, naming the version.
- Version 1 is brought to version 2's shape: `schema` → `schemas`, `partition-spec` →
  `partition-specs`, missing sequence numbers are 0.
- `current-snapshot-id: -1` means none. A missing `main` ref is taken from the current snapshot.
- A `current-schema-id` that is not in `schemas` is an error.
- Types are small frozen dataclasses parsed from the spec's strings (`long`, `decimal(9, 2)`,
  `fixed[16]`) and nested objects. A type we do not map (`timestamp_ns`, `variant`, `geometry`, …)
  parses to an `Unsupported` type holding its name, so only using that column's table raises, with
  the message it gives today.
- `Metadata` keeps the original schema and partition-spec JSON, and manifests are written from that,
  so attributes we do not model survive.

## 6. Commits

`writes.py` keeps its logic; the `pyiceberg` update classes become dicts:

```json
{"requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 4}],
 "updates": [{"action": "add-snapshot", "snapshot": {"...": "..."}},
             {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 5}]}
```

`snapshot-id` is sent as an explicit `null` when the branch must not exist yet.

`CREATE TABLE AS` stages the create, writes its files, then sends one commit with `assert-create` and:
`assign-uuid`, `upgrade-format-version`, `add-schema`, `set-current-schema` (-1), `add-spec`,
`set-default-spec` (-1), `add-sort-order`, `set-default-sort-order` (-1), `set-location`,
`set-properties`, then the snapshot updates above. This is the sequence sent today.

## 7. SQL, Hive and Glue

These are operator-only (`UnrestrictedIcebergMetastore`), and our tests and local Iceberg benchmark
use SQL. The adapter wraps `pyiceberg`'s catalog:

- **Load**: `metadata.model_dump(mode="json", by_alias=True, exclude_none=True)` into our `Metadata`.
  (`model_dump_json` refuses version 3; `model_dump` does not. Checked.)
- **Commit**: our dicts are validated into `pyiceberg`'s update classes. (Checked for the update
  types in §6 that carry structure, and both requirements.)
- **Errors**: translated to ours.
- The `pyiceberg` `FileIO` classes in `fileio.py` move here.

So every SQL-catalog test also exercises our metadata parser and commit JSON. The cost is a second
conversion per table load on those catalogs, which will show slightly in the local Iceberg benchmark.

## 8. Behaviour that changes

1. `pip install opteryx-iceberg` no longer installs `pyiceberg`. SQL, Hive and Glue need
   `opteryx-iceberg[pyiceberg]`; without it, opening one raises an error saying so.
2. `User-Agent` is `opteryx-iceberg`, not PyIceberg. `X-Client-Version` is not sent.
3. With no credential we send no `Authorization` header; today `Bearer None` is sent.
4. Start-up makes one token request instead of two.
5. Google tokens are refreshed when no longer valid, not on every request.
6. Requests time out (D3).
7. Unparseable error bodies are not quoted (§4.3).
8. A signed (SigV4) request is not retried; `pyiceberg` retried up to 10 times and
   `rest.sigv4.max-retries` is no longer read.
9. A password for the catalog's host in the process's `~/.netrc` is never used.

## 9. Rulings (2026-12-26)

| # | Question | Ruling |
|---|---|---|
| D1 | SQL, Hive and Glue catalogs | **Keep `pyiceberg` for these rare cases**, through the adapter, as an optional install. |
| D2 | AWS request signing, used only by our AIStor benchmarks | **`botocore`'s signer** in a small `requests` adapter. It already comes with the `[s3]` extra. *Replaced 2026-12-31: our own signer, standard library only (`HOSTED_AWS_ICEBERG_READS_DESIGN.md`, D7).* |
| D3 | Timeouts; `pyiceberg` sets none, so an unresponsive catalog hangs the query | **10 s**, applied to connecting and to each wait for data. A commit that times out is treated as unknown, as in §4.3. |

## 10. Testing

- **Against `pyiceberg`**: parse the same metadata with both and compare schemas, snapshots, refs and
  properties, for v1, v2, v3 and every type. Compare our commit JSON with `pyiceberg`'s.
- **Local REST server**: `test_write_refusals.py` already runs one over a SQL catalog. Extend it for
  successful commits, paging, token expiry, dropped replies and timeouts.
- **Security tests**: the egress, catalog-property and tenant-location tests are rewritten against
  `RestCatalog` with every case kept. They currently construct the `pyiceberg` subclasses directly.
- **Lakekeeper**: the existing suite, unchanged, in CI.
- **Import guard**: a subprocess does a REST read and write and asserts `pyiceberg` and `pydantic`
  were never imported.
- **Live, by hand before release**: Polaris (OAuth2, scope) and BigLake (Google sign-in). CI covers
  neither, and both need your credentials.

## 11. Steps

1. **`errors.py`, `metadata.py` and the adapter**, with every catalog, REST included, going through
   the adapter. No intended behaviour change and no speed gain; the existing suite must pass.
   **Built 2026-12-26.** Suite: 541 passed, 5 skipped (Lakekeeper, needs its server). Type names in
   refusal messages are now the spec's ("decimal(9, 2)"), not `pyiceberg`'s class names. Until step 2
   every table load reads its metadata twice (+0.25 ms at 10 snapshots, +3.5 ms at 1,000, +18 ms at
   5,000, Mac).
2. **`rest.py`, reads and writes together.** REST moves off the adapter, the dependency becomes
   optional and the import guard goes in. The whole start-up gain arrives here.
   **Built 2026-12-26.** Suite: 586 passed, 5 skipped (Lakekeeper). Each request was compared with the
   one `pyiceberg` sends, and a SigV4 signature with its signature. Process start to `opteryx_iceberg`
   imported with its REST client, Mac, cached, 12 interleaved rounds, median: 367 → 201 ms, including
   interpreter exit. `make slt` and
   `make ci` pass. Not
   run: Lakekeeper, live Polaris / BigLake / AIStor.
3. **Measure**: repeat §1, then the Iceberg ClickBench entry at the next approved EC2 run.
   **x86 box done 2026-12-26; EC2 not run.** Same box, wheel and environment as §1, 11 shuffled rounds,
   medians, ms from process start. "First row" adds registering a REST workspace on a loopback catalog and
   `SELECT SUM(id)` over a one-file table on local disk.

   | | Cached | Files evicted |
   |---|---|---|
   | Imports, before (0.2.4) | 787 | 951 |
   | Imports, after | 366 | 487 |
   | First row, before | 876 | 1,132 |
   | First row, after | 457 | 671 |
   | First row, after, `gcs` stubbed out | 385 | 576 |

   The saving is 422 / 462 ms to the first row. The client's own import costs about 20 ms (§1 left it out).
   It also sends both requests on one connection where `pyiceberg` opened two.

Reads and writes ship together because a writable catalog would otherwise need both clients open,
each with its own token. The write calls are few and their JSON is fixed by §6.

## 12. Risks

| Risk | Handling |
|---|---|
| Catalogs differ in what they tolerate (sign-in, encoding, optional fields) | Match today's requests except where §8 says otherwise; live checks before release |
| A commit whose outcome is unknown | Existing `_publish` logic and its tests, plus dropped-reply and timeout cases over real HTTP |
| Losing a security check in the move | Every existing security test case is kept |
| We now follow spec changes ourselves | Unknown types and versions are refused by name, never guessed |
