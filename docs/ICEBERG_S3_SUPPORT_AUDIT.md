# Iceberg and S3 support audit

1 January 2027. An audit, not a fix: no code, tests or pages were changed.

## Summary

**S3 file reads work and are well tested.** Parquet, CSV, JSON Lines, Avro, ORC and Vortex read from public S3 buckets. The first two, JSON Lines and Vortex are also tested with a stored secret. The weak points are what happens when something goes wrong: a file changed during a read, a misconfigured credential, a slow large file, a broken listing. Opteryx has no general S3 writer.

**Iceberg reads are broad, but three cases give wrong answers with no error.** Versions 1 to 3, partitioned tables, time travel, position deletes and v3 deletion vectors work. Writes work on plain, unpartitioned tables and refuse other tables clearly. 1,045 offline Iceberg tests passed.

**Where they meet is the biggest gap.** Self-hosted, Glue and S3 Tables have been read live. Hosted support for them is built but not released, and no hosted check reads an Iceberg table whose files are in S3.

**The docs mostly undersell.** Most wrong statements say a working feature doesn't work. The ones that oversell matter more: partitioned tables and schema evolution carry no caveats, and the hosted guide overstates isolation.

### Most serious findings

| | Finding | Affects | Evidence |
|---|---|---|---|
| **I1** | A partition column that isn't stored in the data files reads as NULL. Filters on it return nothing. | Hosted and self-hosted; usually tables migrated from Hive | Reproduced |
| **I2** | The hosted guide says Opteryx "can see nothing else" than the bucket you grant. Every customer's Google storage is read with one shared identity. | Hosted | Code only |
| **I3** | Rows holding NaN go missing from filters such as `f > 5`. | Hosted and self-hosted | Reproduced |
| **S1** | A Parquet file overwritten during a query gives a mix of old and new data, and the mix can stay cached. | Hosted and self-hosted, file reads by path | Reproduced |
| **S2** | If the configured AWS credential fails, Opteryx silently tries the next one and can read as another identity. | Self-hosted | Reproduced |
| **S3** | CSV, JSON Lines, Avro and ORC files that take over 30 seconds to download fail, even while data is arriving. | Hosted and self-hosted | Reproduced with a shorter limit |
| **I4** | In older releases, a renamed column loses its old rows, and a reused name returns the wrong column's values. | Anyone on opteryx-iceberg 0.2.11 or older | Fixed in the working tree, tested |

Decisions are in [section 7](#7-decisions-for-you).

## 1. How to read this

**Evidence labels**

| Label | Meaning |
|---|---|
| **Test** | An existing test proves it, and it passed in this audit |
| **Probe** | I ran a small local script during this audit |
| **Live** | A run against the real service proved it on the date given. Not rerun here |
| **Code** | I read it in the code and did not run it |
| **Untested** | No evidence either way |

**Statuses:** Works, Refused (a clear error), Wrong (a wrong answer or a bad failure), Not built, Untested.

**Versions**

| | opteryx-core | opteryx-iceberg |
|---|---|---|
| Newest on PyPI | 26.12.4123 (31 December) | 0.2.12 (1 January) |
| Audited working tree | 26.12.4123 | 0.2.12, **with later changes** |
| worker, jobs, odata, upload pins | 26.12.4123 | 0.2.12 |
| control, flight pins | 26.12.4108 | 0.2.9 |

- Pins come from each service's `pyproject.toml`. **What is deployed was not checked.**
- "Released" means the published 0.2.12 README describes it. I did not open the published packages.
- "Built, not released" covers the customer AWS key, catalog-supplied S3 keys on hosted, and built-in AWS request signing. They are in the tree's README but not PyPI's.
- Tests and probes ran on the working tree. Unless stated, I don't know whether a fault is in the published package.

**What was run:** the opteryx-iceberg suite without embedding tests (1,045 passed, 5 skipped because the Lakekeeper stack was absent); 290 S3 tests; probes on local files and a local S3 stand-in. Nothing ran against AWS, GCS, AIStor or opteryx.app.

## 2. S3 support

Applies to self-hosted and hosted unless the row says otherwise.

### Reading

| Item | Status | Evidence |
|---|---|---|
| Parquet, CSV, JSON Lines, Vortex by path, public | Works | Probe |
| The same with a stored secret | Works | Test: `test_s3_hadro`, `test_read_credentials`, `test_read_vortex_s3_hadro` |
| Avro and ORC by path, public | Works | Test, on a local stand-in |
| Avro and ORC with a stored secret | Untested: I found no S3 test that reads rows this way | Code accepts it |
| `.gz` and `.zst` CSV and JSON Lines | Works | Probe |
| Tab-separated files | Works only through `READ_CSV` with `separator`; without it you get one column and no error | Probe |
| Skene files in S3 | Not built | Code |
| `FROM 's3://…'` | Refused, but the error says "cannot be found" and doesn't mention `READ_PARQUET` | Probe |
| Folders with `*`, over 1,000 files | Works. Public listings stop with an error over 10,000 objects | Probe; Code for the limit |
| File names containing `[`, `*` or `?` | Wrong: can't be named, reported as not found | Probe |
| Parquet range reads | Works; a server that ignores ranges or sends short data fails loudly | Probe |
| File changed during a read | **Wrong (S1)** | Probe |
| S3 folder registered as a workspace | **Wrong after an overwrite (S4)**. Self-hosted, and only if you wire it yourself | Probe |

### Access and connection

| Item | Status | Evidence |
|---|---|---|
| Signed GET, HEAD and listing, with session tokens | Works | Test, on a server that checks signatures |
| Reading by path never uses Opteryx's own credentials | Works | Test: `test_read_functions_never_use_system_credentials` |
| Cached data refused to a caller the store refuses | Works | Test |
| Keys from environment, web identity, shared file, container, instance | Works | Test |
| AWS SSO, `role_arn`, `credential_process` | **Not built, and silently skipped (S2)** | Probe |
| Regions | One per process, except for stored secrets and workspaces | Code |
| Public bucket in another region | Wrong: bare "HTTP 301", no way to give the region | Probe |
| S3-compatible stores | Works through `AWS_S3_ENDPOINT`. `AWS_ENDPOINT_URL` is ignored | Test; Probe |
| China regions | Wrong: wrong domain | Probe (address only) |
| Access point ARNs | Refused | Probe |
| S3 Express | Untested; I expect it to fail | Probe (address only) |
| Requester-pays, customer-supplied encryption keys (SSE-C) | Not built | Code |
| KMS-encrypted objects (SSE-KMS) | Untested | None |
| Retries | GET retries twice, within about 0.05 seconds. A single HEAD never retries | Probe |
| A long query outliving temporary keys | Untested. Keys are fixed when the query is planned | Code |

### Writing

| Item | Status | Evidence |
|---|---|---|
| `COPY` to S3, `INSERT` into an S3 path | Not built, refused | Probe |
| Iceberg writes to S3, self-hosted | Works on AIStor. Untested on AWS | Live, 31 December 2026 |
| Writes to a customer's S3, hosted | Refused by design | Code |
| Interrupted large uploads | Aborted. If the abort fails, parts remain until a bucket rule removes them | Code |

### Permissions and cost

- Reading needs `s3:GetObject`, plus `s3:ListBucket` for `*`. KMS-encrypted files should also need `kms:Decrypt`.
- **`READ_PARQUET` downloads the whole first file to read its schema,** then reads the ranges it needs (Probe, `opteryx/planner/binder/dataset.py:1427`). That is slow, and on AWS the bucket owner pays for it. It contradicts "Opteryx fetches only what the query needs".
- Hosted runs in Google Cloud, so AWS charges the bucket owner for data sent out. The website says so.

## 3. Iceberg support

### Catalogs

| Catalog | Self-hosted | Hosted |
|---|---|---|
| Apache Polaris | Works. Live writes, 27 December 2026 | Works, files in Google Cloud Storage. The worker's release check reads two tables |
| Google BigLake | Works. Live, per README and notes | Read with Opteryx's Google identity. See I2 |
| MinIO AIStor | Works. Live create, insert, delete, optimize and drop, 31 December 2026 | Refused: AIStor sends a `client.region` setting, which hosted doesn't allow (Code) |
| AWS Glue (REST) | Reads work. Live, 30 December 2026. Writes untested | **Built, not released.** Read-only |
| Amazon S3 Tables | Reads work. Live, 30 December 2026. Writes not built | **Built, not released.** Read-only |
| Lakekeeper | Untested in this audit (5 tests skipped) | Untested |
| Generic REST: token, OAuth2 or Google sign-in | Works. Test | Works. Test |
| SQL | Works. Test and Probe | Refused |
| Hive, and Glue through PyIceberg | Untested | Refused |

- The released self-hosted pair has not been run live against AWS. The 30 December run used the working tree.
- Flight has no Iceberg support in its code, so hosted Iceberg workspaces can't be queried over it (Code).
- One 429 or 5xx from a REST catalog fails the query. Only an expired token is retried (Code, `rest.py:91,179-182`).

### Where table files can be

| Files in | Self-hosted | Hosted |
|---|---|---|
| Google Cloud Storage | Works | Works |
| Google Cloud Storage, with a token from the catalog | Reads work, with renewal. Writes refused. Test: `test_vended_gcs_token.py` | Same |
| S3, with Opteryx's own configured key | Works. Live | **Ruled out in the tree.** The published 0.2.12 would use any AWS key the worker has; I don't know if it has one |
| S3, with keys from the catalog | **Refused**, though Opteryx asks the catalog for them by default | **Built, not released.** Test |
| S3-compatible stores | Works | Refused |
| Azure | Not built, refused | Refused |
| Local disk | Works | Refused |

### Reading tables

These use the same code on hosted and self-hosted. They were tested self-hosted only.

| Item | Status | Evidence |
|---|---|---|
| Format versions 1, 2, 3 | Works. Very early version 1 files and version 4 are refused | Test, Probe, Code |
| Parquet, Avro, ORC data files | Works | Test |
| Basic types, UUID, time, binary | Works | Test |
| Struct and map as JSON text, lists as arrays | Works | Test |
| `fixed` in Parquet | Refused | Probe |
| Nanosecond timestamps, variant, geometry, maps with non-text keys, lists of lists of scalars | Refused. **One such column makes the whole table unreadable** | Test, Code |
| Add, drop, rename a column | Works in the working tree. See I4 for older releases | Test: `test_alter_sql.py:88` |
| Widen int to long, float to double | Works | Probe |
| Widen a decimal | Refused on older files, with an unclear error | Probe |
| Column with a default for old rows | Refused | Code: `dataset.py:134` |
| Partitioned tables, including changed partitioning | Works when files hold the partition columns. **Wrong when they don't (I1)** | Probe |
| Time travel by snapshot, timestamp, tag | Works | Test, Probe |
| Branches | Refused, but the error says "No tag dev" | Probe |
| Skipping files by column statistics | Works, except **NaN (I3)**. Partition values themselves aren't used | Test, Probe |
| Position deletes, Parquet data files | Works | Test, on files written by Spark, DuckDB and Athena (`test_third_party_deletes.py`) |
| Position deletes on S3 Tables | Untested live. The 30 December run expected a refusal | None |
| v3 deletion vectors, Parquet data files | Works | Test |
| Position deletes or vectors on Avro or ORC data files | Refused | Test, Code |
| Equality deletes | Refused | Test: `test_equality_delete_is_refused` |
| Iceberg views | Not built | Code |
| `information_schema.columns` for a workspace | Wrong: fails entirely if one table has an unsupported type | Probe |

### Writing and maintaining tables

Off by default. All rows are released in 0.2.12 according to its README. Hosted rows depend on that version being deployed, which I didn't check.

| Item | Self-hosted | Hosted |
|---|---|---|
| `CREATE`, `INSERT`, `CREATE TABLE AS`, `TRUNCATE`, `DROP` | Works. Test, Live | Files in Google Cloud Storage only. Untested in this audit |
| `UPDATE`, `DELETE`, `MERGE` | Works on REST catalogs. Test, Live. **Permanently upgrades a version 2 table to version 3** | Same |
| `ALTER`, `RENAME`, `CLUSTER BY` | Works. Test | Untested live |
| `OPTIMIZE` | Works. Test, Live on AIStor | Untested live |
| Snapshot expiry | Works. Test. Off by default | Untested live |
| Two writers at once | Works: the loser fails and changes nothing. `INSERT` isn't retried | Same code |
| Partitioned, nested, encrypted or version 1 tables | Refused. Probe, Test | Refused |
| Any table on Glue or S3 Tables | S3 Tables not built; Glue untested | Refused |
| Other engines reading our output | Spark works (8 of 8 round trips, 30 December 2026). **Trino and Athena never tried** | Same files |

Athena can't read version 3 tables, according to the earlier interoperability notes. One Opteryx `DELETE` on a Glue table would therefore stop Athena reading it. Hosted doesn't allow this; self-hosted does.

## 4. Findings

### Iceberg

#### I1. Partition columns missing from data files read as NULL. Critical

Iceberg allows a data file to leave out a column that the table is partitioned by. The value is kept in the table's metadata. Tables migrated from Hive, for example with Spark's `migrate` or `add_files`, are usually like this.

Opteryx ignores the metadata value and returns NULL:

| Query | Correct | Opteryx |
|---|---|---|
| `SELECT region` | us, us, eu | NULL, NULL, NULL |
| `WHERE region = 'us'` | 2 rows | **0 rows** |
| `WHERE yr >= 2024` | rows | **0 rows** |
| `GROUP BY region` | us 2, eu 1 | NULL 3 |
| `SUM(yr)`, and `MAX(yr)` | both set | NULL, and 2025 |

`CREATE TABLE AS` copies the NULLs for good.

- **Evidence:** Probe, rerun today, compared with PyIceberg.
- **Cause:** a column missing from a file is filled with NULL. Partition values are read only when the table has delete files (`opteryx_iceberg/manifests.py:563,590`).
- **Related:** the code already refuses columns with a default value, because reading them as NULL "would be a wrong answer" (`dataset.py:131-138`). This case has no such check.
- **Smallest test:** a partitioned table whose files leave out the partition column, compared with PyIceberg.

#### I2. The hosted guide overstates isolation on Google Cloud. High

`connecting-an-iceberg-catalog.md:216` says "Opteryx can see nothing else" than the bucket you grant. But Opteryx uses one Google identity for every customer. The opteryx-iceberg README (line 46) says a customer bucket granted to it "stays reachable from any tenant's catalog". A customer would read the guide as a promise of separation.

- **Evidence:** Code only. Not tried live.
- Files in S3 don't have this problem in the unreleased code, which never opens a customer's S3 files as Opteryx.
- This repository is public, so further detail is in the private session notes, as P1.

#### I3. Rows with NaN go missing. High

For a file holding 1.0, NaN and 4.0, `f > 5.0`, `f >= 5.0`, `NOT (f < 5.0)` and `f = NaN` return nothing. Opteryx ranks NaN above every number, so each should return the NaN row. The same data read with `READ_PARQUET` does.

- **Evidence:** Probe, rerun today.
- **Cause:** Iceberg's minimum and maximum leave out NaN and count it separately in `nan_value_counts`. Opteryx skips the file using the maximum and never reads the count.
- **Smallest test:** the table above, compared with the same table written without statistics.

#### I4. Renamed columns in older releases. High for anyone not upgraded

Before 0.2.12, Parquet columns were matched by name. After a rename, old rows read as NULL. If a new column took the old name, it returned the old column's values.

- **Evidence:** the fix is tested in the tree (`test_alter_sql.py:88`, `src/cpp/engine/parquet_field_names.hpp`). The published README describes it. I didn't run the published package.
- control and flight still pin 0.2.9, but don't read tables with it.

#### I5. `MIN` and `MAX` trust limits that may not be exact. Low

Iceberg only promises that a file's upper limit is no lower than its largest value. Opteryx returns it as the answer for whole-number columns. With a limit edited from 3 to 9, `MAX(id)` gave 9 alone and 3 alongside `SUM(v)`.

- **Evidence:** Probe, on an edited file. The writers tested give exact values, so this is unlikely in practice.

#### I6. Smaller Iceberg problems

| Problem | Evidence |
|---|---|
| A snapshot whose schema is missing is read with today's schema, with no warning | Code: `dataset.py:471-496` |
| Files with no column ids and no name mapping are matched by name, with no warning | Probe |
| Self-hosted asks for catalog-supplied S3 keys, then refuses the table because it got them. Setting the delegation header to empty avoids it | Code: `rest.py:372`, `fileio.py:205` |
| Self-hosted writes to S3 keep the first temporary key and fail when it expires, until restart | Code: `fileio.py:445` |
| The tree and PyPI are both 0.2.12 with different contents | Tree and PyPI READMEs compared |
| control's Glue and S3 Tables form is in the tree, but the services pin readers that refuse it. Releasing the form first would let customers save catalogs that can't be read | Code: `catalog_kinds.py:138` |

### S3

#### S1. A file overwritten during a query gives a mixed answer. High

A Parquet file replaced partway through gave a `SUM` that matched neither version, with no error. After the original file was put back, the next query **still** returned the wrong number, from the cache.

- **Evidence:** Probe, run twice.
- **Cause:** Opteryx records the file's version (ETag) but never asks S3 to check it, and nothing compares it (`opteryx/planner/binder/dataset.py:1475`).
- **Limits:** needs an in-place overwrite, with a compatible layout, during a query. Iceberg and Opteryx's own files are never overwritten.
- **Smallest test:** replace the file between two reads and expect an error.

#### S2. A failed credential falls through to another identity. High, self-hosted

With an instance role available, these all read as the instance role: a profile using `role_arn`, SSO or `credential_process`, and a misspelt profile name. A key ID with no secret, or a refused web identity, used the shared file's default key.

- **Evidence:** Probe, run twice.
- **Cause:** "not set" and "set but failed" look the same (`opteryx/connectors/io_systems/s3_filesystem.py:245-489`).
- **Smallest test:** each case must fail, naming the setting.

#### S3. Whole-file reads stop at 30 seconds. High

CSV, JSON Lines, Avro and ORC files are fetched in one request with a 30-second limit, however well it is going. At 100 MB a second that is about 3 GB. It also covers the first-file download in `READ_PARQUET`.

- **Evidence:** Probe with a 1.5-second limit. The 30-second default and the missing setting are Code (`src/cpp/http_client.cpp:145`).
- `SET http_ceiling_ms` doesn't appear to reach these reads; only an environment variable does.

#### S4. An S3 folder registered as a workspace serves old data. High where used

After an overwrite, the same query returned the old `SUM` and the old row count. Only self-hosted users who connect the S3 file system themselves are affected. The Google Cloud version looks the same (Code).

#### S5. A bad listing reads as an empty or partial bucket. Medium

A success response holding an error, an empty body or an unfamiliar format reads as no files. A listing marked incomplete but with no continuation token returns only the first part, silently. I know of no store that does this.

- **Evidence:** Probe. `opteryx/connectors/io_systems/object_listing.py:154-217`.

#### S6. Errors that mislead. Medium

| Case | What the user sees |
|---|---|
| Expired token, or any signed 400 | "The bucket may be in another region" |
| Access denied, bad signature or wrong clock | The same message, without S3's own reason |
| Public bucket in another region | "HTTP 301" |
| One brief 503 on a file check | "The query could not be planned" |
| `AWS_S3_ENDPOINT` without `https://` | Requests go to an invalid address |
| `AWS_ENDPOINT_URL_S3` set | Ignored; requests go to AWS |
| `s3a://` path | A bare `ValueError` |

All Probe.

## 5. Claims compared with what we found

The published text matches the local files. Full inventory of 331 claims: `audit-claims-inventory.md` in the session notes.

Page names: **Hosted guide** is `connecting-an-iceberg-catalog.md`, **Iceberg guide** is `querying-iceberg.md`.

### Overstated: fix first

| Claim | Where | Problem |
|---|---|---|
| "Opteryx can see nothing else" | Hosted guide:216 | I2 |
| Partitioned tables work, with no caveat | Iceberg guide:242, home page, Iceberg page | I1 |
| Schema evolution works, with no caveat | Iceberg guide:245 | Widened decimals and columns with defaults are refused |
| "Any catalog that implements the Iceberg REST catalog specification" | `iceberg-in-power-bi-and-excel.md:180` | Hosted doesn't support Glue, S3 Tables or AIStor |
| The hosted guide doesn't say files must be in Google Cloud Storage | Hosted guide:39, 233 | The website says it plainly |
| "The usual AWS credential chain" | Iceberg guide:76 | S2: no SSO or roles, and it falls through silently |
| "Any catalog PyIceberg can load works", settings passed "unchanged" | Iceberg guide:10, 97 | REST catalogs use our own client, which takes fewer sign-in types |
| "Opteryx fetches only what the query needs" | `connect-your-bucket.md:35` | It downloads the whole first Parquet file, and all of a CSV or JSON Lines file |
| Opteryx never rewrites external tables | `alter-workspace.md:202`, `federator.md:24` | `OPTIMIZE` and snapshot expiry do, when the owner allows them |

### Understated: features that work but are called unsupported

| Claim | Where | Now |
|---|---|---|
| Position deletes are refused | Iceberg guide:241, 248, 310; `connectors.md:264`; home page; Iceberg page; MotherDuck and ClickHouse pages | Read for Parquet files since 0.2.11 |
| Hosted can't read tables that "have delete files" | `compare/clickhouse-cloud:257` | Also contradicts line 151 of the same page |
| `ALTER TABLE` doesn't work | Hosted guide:28, 144; Iceberg guide:239 | Released in 0.2.12 |
| Materialized views and triggers don't work | Hosted guide:30, 144 | Released in 0.2.12, where the table also has an Opteryx catalog entry |
| Google tokens from the catalog are refused | Iceberg guide:59, 93, 243, 304 | Used for reading |
| `OPTIMIZE` and snapshot expiry aren't mentioned | Both guides | Released in 0.2.12 |

Before changing the hosted rows, check that the hosted service runs 0.2.12.

### Out of date or contradictory

- **Signing:** the Iceberg guide (65) says every request uses a presigned URL, and the hosted guide (229) gives that as the reason S3 Tables doesn't work. Opteryx now signs each request. Hosted S3 Tables still isn't supported, for other reasons.
- **opteryx-iceberg README:** calls itself "Read-only" (line 3) and lists "Any write path" as missing (133), then documents writes. The PyPI summary is also old.
- **Iceberg Redux blog post** (17 October): says read-only, no nested types and no deletes. The guide links to it, and it has no update note.
- **`llms.txt`** on the website calls Opteryx a "read-only analytical query engine".
- **`compatibility.md:65`** says `gs://` file reads are always anonymous. Stored secrets work.
- **S3 is missing** from the storage lists in `when-to-use.md:7`, `rugo.md:47` and `rugo-cli.md:233`.
- **`connect-your-bucket.md:23`** lists three formats; the home page lists six.
- **Studio** already holds AWS catalog messages while every page says hosted can't connect. Whether customers can see the form wasn't checked.

### Claims that hold up

- The Python package reads Glue and S3 Tables (`use/query-iceberg-without-spark:153`): right for the code run live on 30 December. The published pair hasn't been run live.
- Hosted can't read Glue, S3 Tables or files in S3: right for the released version.
- Writes to partitioned tables don't work; branches are refused; equality deletes are refused; the version 3 upgrade is permanent.
- AWS transfer charges fall on the bucket owner.

### The unpublished AWS drafts

`docs.opteryx/drafts/2026-12-iceberg-aws-tables/` would fix the position delete, signing, PyIceberg and Google token statements. Before publishing:

- They still say `ALTER TABLE` and materialized views don't work.
- They don't address I1 or I2.
- The draft hosted guide needs the unreleased opteryx-iceberg code.
- Their AWS permission lists haven't been tried exactly as printed.
- The self-hosted draft still calls the credential chain "usual".

## 6. Coverage gaps

### Local tests, smallest that would close each

| Gap | Test |
|---|---|
| I1 | Partition column left out of the files; compare with PyIceberg |
| I3 | NaN in a file with statistics; compare with one without |
| I5 | Upper limit edited above the real maximum |
| S1 | Replace the file between two range reads; expect an error |
| S2 | One case per failed credential source; expect an error naming it |
| S3 | A body that outlasts the limit but keeps arriving |
| First-file download | Assert `READ_PARQUET` never requests a whole file |
| S4 | Query a registered S3 folder, overwrite, query again |
| S5 | Error, empty and unfamiliar listing bodies; each must fail |
| S6 | Assert S3's own error code appears; one 503 on HEAD succeeds |
| Decimal widening | A column widened from `decimal(9,2)` to `decimal(18,2)` with an old file |
| `information_schema.columns` | One unsupported table beside a supported one |
| Key expiry | Temporary keys that expire during a scan |

### Live checks I'd want. None was run

| Check | Answers |
|---|---|
| Versions deployed in each hosted service | Which released features customers have |
| Whether the worker has an AWS key | If it has, 0.2.12 would use it for any customer's S3 table |
| The check described in private note P1 | I2 |
| `scripts/aws_interop.py read`, with published packages | That released self-hosted reads Glue and S3 Tables, now including position deletes |
| A Hive table migrated into Glue | I1 on a real migration |
| Polaris with files in S3 and temporary keys | The unreleased hosted path |
| Hosted Glue and S3 Tables, after release | The draft claims |
| Hosted `ALTER`, `OPTIMIZE` and expiry on a test catalog | The hosted write rows |
| Trino and Athena reading our output | Interoperability, including version 3 |
| A KMS-encrypted S3 file | SSE-KMS |
| The Lakekeeper tests | The docs' "regression tested" claim |

The worker's release check reads Polaris tables in Google Cloud Storage and private JSON Lines files in both clouds. It covers no Iceberg files in S3, partitioned tables, deletes or writes.

## 7. Decisions for you

| | Decision | Recommendation |
|---|---|---|
| **D1** | I1: fill in the partition value, or refuse these tables until that is built? | Fill it in. If that can't ship soon, refuse first: an error is better than a wrong answer |
| **D2** | I2: agree to the live check in private note P1, and correct the hosted guide now? | Both, before promoting hosted Google catalogs further |
| **D3** | I3: keep files that may hold NaN when filtering? | Yes. Where the count is missing, assume NaN is possible |
| **D4** | S1: fail a query if its file changes underneath it? | Yes |
| **D5** | S2: fail when a configured credential can't be used, instead of trying the next? | Yes. Some self-hosted setups that work by accident would stop |
| **D6** | S3: replace the 30-second total with a limit on stalled downloads? | Yes. The stall limit already exists |
| **D7** | Release order for hosted AWS: new opteryx-iceberg number, then the readers, then control's form? | Yes, in that order |
| **D8** | Fix the live docs now, or with the AWS release? | Fix the overstated claims now. Fix the understated hosted ones once the deployed version is confirmed |
| **D9** | Tell users on opteryx-iceberg 0.2.11 or older to upgrade because of I4? | Yes, in the release notes |
| **D10** | I5: stop answering `MIN` and `MAX` from Iceberg limits? | Leave it until a writer with loose limits turns up; it costs speed on every such query |
