# Hosted service: bulk download, and leaving

Status, 2026-12-30: steps 1 and 1b are **built**. OData, control, Studio and the guide are live; jobs and
the worker are reported deployed. A large single-file download worked live; free leaving has not been tried on a real
account. Steps 2 to 4 are proposals. Section 11 lists what was built.

**Rulings, 2026-12-30:**

- We do not charge a customer to switch provider.
- This is in good faith. Opteryx is not in the EU, so the EU Data Act does not apply to it.
- Go ahead with the recommendations: steps 1 and 1b.
- There is no lock-in. The home page claim stands, and does not wait for step 2.

Sections 1 to 4 describe the position before that work.

## 1. Summary

The home page says "Open formats in, open formats out. No lock-in."
([index.html:236](../../web.opteryx/static/index.html)). For small tables that is true. For large ones it is not:
there is no practical way to take a large table out, and Studio's download buttons save only the first 25,000 rows
of a bigger result without saying so.

Most of what is needed already exists. Every query result, whatever its size, is already written to our results
bucket as ordinary Parquet files and kept for 10 days. Nobody can fetch those files.

**Recommendation:** give the person who ran the query short-lived links to those files. The engine has already
applied deleted rows, schema changes, access rules and a single snapshot, so the files are right as they stand.

| Step | What it adds | What we could then say |
|---|---|---|
| **1. Result files** | Links to a finished query's Parquet files, in the API and in Studio | Download any query result, in full, as Parquet |
| **1b. Free leaving** | A "leaving" state in which export queries are free and nothing about billing blocks them | It costs nothing to leave |
| **2. Workspace export** | An open-source command that takes every table, plus definitions, grants and fieldnotes | Take your whole workspace with you in one step |
| **3. Your own Iceberg catalog** | Copying hosted tables into a connected Iceberg catalog, which is refused today | Move straight to your own lakehouse |
| **4. Stored files** | Links to a table's own files, for tables too big for step 1 | Only if a customer needs it |

### How sure each fact is

| Tag | Meaning |
|---|---|
| **CODE** | Read in the source on 2026-12-30. Shows what the code does, not which version is deployed |
| **RUN** | Tried locally on 2026-12-30, without the hosted service |
| **DOCS** | From our published docs, not traced in code |
| **NOV** | Read live in November by [INFRA-01](../../opteryx-infrastructure/docs/infra-01/assessment.md). May have changed |
| **NOTE** | Recorded in project memory, not re-checked |
| **WEB** | From the outside sources in section 10, read 2026-12-30 |
| **INFERRED** | My reasoning. Not tested |

No hosted query, export or benchmark was run, and no live setting was read.

## 2. What works today

All of this is CODE unless tagged.

| Route | Formats | Limits | Charge |
|---|---|---|---|
| **Studio buttons** | CSV, JSON, Parquet | First 25,000 rows, with no warning | None beyond the query |
| **Jobs API, `/results`** | JSON | 10,000 rows a page; pages to the end | As above |
| **Jobs API, `/download`** (deprecated) | CSV, JSON, Parquet | 10,000 rows a call | As above |
| **OData, a finished job** | CSV, JSON, Parquet | 25,000 rows a call, then `$skip` | As above |
| **OData, a dataset** | CSV, JSON, Parquet | 25,000 rows a call; refused if the planned read is over 32 GB | Each page is billed as a query |
| **Arrow Flight SQL** | Arrow | No row limit; the whole result is held in memory | Billed as a query |
| **MCP** | JSON | 200 rows and about 60 KB | Not an export route |
| **SQL `COPY`, `EXPORT DATA`, `UNLOAD`** | None | Refused as unsupported (RUN) | |
| **Write to a connected Iceberg catalog** | Parquet and Iceberg | Copying a hosted table is refused (RUN, section 5C) | Billed as a query |

Where to find it:

- **Studio:** [sql_ide.js:15634-15658](../../web.opteryx/static/js/sql_ide.js) asks OData for the job with no `$top`.
  OData answers with its maximum and marks the cut only in the `X-Truncated` and `Link` headers
  ([interface.py:2560, 2689](../../odata.opteryx/app/routes/v4/interface.py)). Studio never reads them.
- **Jobs API:** [interface.py:3442, 3934](../../jobs.opteryx/app/routes/v1/interface.py).
- **OData:** row maximum at [interface.py:799](../../odata.opteryx/app/routes/v4/interface.py) (`ODATA_MAX_TOP`; the
  live value was not checked), 32 GB read limit at line 1054, job results in
  [jobs.py](../../odata.opteryx/app/routes/v4/jobs.py).
- **Flight:** [query.py:319-330](../../flight.opteryx/app/flight/query.py).
- **MCP:** [odata_client.py:28](../../agent.opteryx/app/utils/odata_client.py),
  [mcp_server.py:825](../../agent.opteryx/app/mcp_server.py).

### How a result is stored

- The worker calls [`query_to_parquet`](../opteryx/query_session.py) (line 896), which is native. It writes zstd
  Parquet in parts of up to 256 MiB, measured before compression.
- Files go to `gs://<results bucket>/<job id>/data/part-NNNN.parquet`, with a `manifest.json` that lists each part's
  path, rows and approximate size
  ([job_results.py](../../opteryx-shared-services/opteryx_shared_services/job_results.py)).
- Only the person who submitted the job can read it (`decide`, line 203). Anyone else gets a 404.

### The published limits

| Limit | Finding |
|---|---|
| **20 minutes** | Partly true. After 20 minutes the API *reports* the job as failed ([interface.py:1440](../../jobs.opteryx/app/routes/v1/interface.py), [job_results.py:109](../../opteryx-shared-services/opteryx_shared_services/job_results.py)). I found nothing that stops it. It keeps the worker, and if it later finishes, its results become readable. A job still *queued* after 20 minutes is also reported as failed, until it starts |
| **10 days** | True ([job_results.py:106](../../opteryx-shared-services/opteryx_shared_services/job_results.py)). The API answers 410 afterwards |
| **£0.004/GB** | True, for *uncompressed* bytes of the columns used, worked out before the query runs, with a 10 MB minimum per dataset ([data_processed.py](../opteryx/planner/data_processed.py)). Skipping whole files lowers the charge; filtering rows inside a file does not |
| **1,073,741,824 rows a result** | True ([variables.py:464](../opteryx/variables.py)). A larger result is refused, not cut short |

We charge nothing for downloads, and there is no limit on downloading the same result repeatedly.

## 3. Where a large table breaks each route

All INFERRED from the limits above.

| Route | What stops it |
|---|---|
| **Studio** | 25,000 rows. The user gets a file that looks complete |
| **Jobs API** | Not refused, just impractical. A 14-billion-row table is 1.4 million JSON pages, inside 10 days |
| **OData, a job** | Same: about 570,000 calls, with every page passing through one small service |
| **OData, a dataset** | `SELECT *` over 32 GB uncompressed is refused outright. Below that, every page is billed again |
| **Flight** | The result must fit in the service's memory. No resume: a failure starts again |
| **The query itself** | 20 minutes, 1.07 billion rows, and a worker that runs one statement at a time |

**How big a table can one query write out?** Not measured. One worker reads storage at about 270 MB/s (NOTE), so 20
minutes can read at most about 320 GB of compressed data. Writing Parquet as well will bring that down. Row count may
bind first: `pypi_large` is only 53.8 GB stored but has 14.4 billion rows, so it needs at least 14 queries.

**Exports hold up other people.** The fleet was one spot machine in November (NOV), running
[one statement at a time](../../worker.opteryx/app/fleet/loop.py). A 15-minute export makes everyone else wait 15
minutes. If the machine is reclaimed, a read-only query starts again, up to three attempts.

**Some customers cannot leave at all:**

- The free plan holds 5 GB but allows 1 GB of queries a day, and refuses a query expected to go over
  ([allowance.py:214](../../opteryx-shared-services/opteryx_shared_services/billing/allowance.py)). So a full free account needs at least 5 days
  to leave, and cannot read a table over 1 GB in one query.
- An account suspended for an unpaid bill, or at its spending cap, cannot run queries
  ([block.py](../../opteryx-shared-services/opteryx_shared_services/billing/block.py)). It can still read results it already has.

## 4. What a customer who leaves can take

| Item | Today | Format |
|---|---|---|
| **Table data** | Small tables, yes. Large ones, not in practice | CSV, JSON, Parquet, Arrow |
| **Old versions** | The rows of any version still kept, one query each with `VERSION AS OF`. `SHOW SNAPSHOTS FOR` lists them. History cannot be moved *as* history | As above |
| **Tags** | Names and the versions they point to, from `SHOW SNAPSHOTS FOR` | Query result |
| **Table and view definitions**, also materialized views, tasks, triggers and property graphs | Yes, one at a time, with `SHOW CREATE …` | Opteryx SQL |
| **Fieldnotes** | Yes, one at a time: "Download JSON" in the [designer](../../fieldnotes.opteryx/web/runtime/designer.js), or the [API](../../control.opteryx/app/routes/v1/fieldnotes.py), including their history | JSON. Needs an OData service to run against |
| **Saved queries** | I found no such feature. Query history can be read; Studio keeps only the last query, in the browser | Query result |
| **Access grants** | Owners only, with `SHOW GRANTS ON WORKSPACE` | Query result |
| **Stored secrets** | No, deliberately | |
| **Everything at once** | No | |

### How tables are stored, and whether the open-source engine can read them

- **Data files** are ordinary zstd Parquet
  ([fileio.py:249](../../opteryx-catalog/opteryx_catalog/iops/fileio.py)). The open-source engine reads them, and so
  should other Parquet tools. VARIANT columns use Parquet's newer VARIANT layout, which some tools may not read
  (INFERRED).
- **The catalog is not an open format.** It is ours, held in Firestore, modelled on Iceberg but not compatible with
  it. Its code is open source (Apache 2.0).
- **A table's files are not the table.** This matters for option B:
  - Deleted rows stay in the data files. Their positions are in a private side file
    ([deletes.py](../../opteryx-catalog/opteryx_catalog/catalog/deletes.py)). Someone reading only the data files
    **gets the deleted rows back**.
  - `ADD COLUMN` can leave old files without the new column
    ([dataset.py:2096](../../opteryx-catalog/opteryx_catalog/catalog/dataset.py)).
  - A forked table lists files that belong to another table, possibly in another workspace.

## 5. Options

| | A. Links to result files | B. Links to stored files | C. Write to the customer's bucket | D. Paging or streaming |
|---|---|---|---|---|
| **Work** | Small | Medium | Medium via Iceberg, large for a plain bucket | Small |
| **Compute** | One query | None | One query | One query, plus our web service for every byte |
| **Very large tables** | Split into several queries | Best | Split | Poor |
| **Resuming** | Per file, with range requests | Per file | Start that table again | Per page |
| **Deleted rows** | Correct | **Come back**, unless blocked | Correct | Correct |
| **Schema changes** | Correct | Old files lack new columns | Correct | Correct |
| **One snapshot** | Yes; several queries need a tag | Yes, needs a tag to hold the files | Yes | Yes |
| **Access rules** | Applied by the engine | Bypassed | Applied by the engine | Applied by the engine |
| **Customer credentials** | None | None | We hold a way to write to their bucket | None |
| **We earn** | The query fee | Nothing, unless we add a charge | The query fee | The query fee |
| **We pay** | Compute, internet transfer, 10 days' storage | Internet transfer | Compute, internet transfer | Compute, internet transfer, web service time |

**A. Links to result files.** Reuses the storage, access check and expiry that exist. Its limits are the query's own:
20 minutes, 1.07 billion rows and a shared worker.

**B. Links to stored files.** The cheapest for very large tables, and the most dangerous. A link skips the engine, so
it skips every rule the engine applies. It would have to be owners only, and refused for tables with deleted rows,
borrowed files or mixed schemas until they are rewritten. It must never cover `platform.*`, where row rules keep
customers apart ([visibility.py](../../opteryx-access/opteryx_access/visibility.py)).

**C. Write to the customer's own bucket.** Nearly exists. The hosted service can already write to a customer's Iceberg
catalog when the workspace owner turns writes on. But copying a hosted table there is refused whatever the egress
setting (RUN). [`egress_verdict`](../opteryx/connectors/opteryx_connector.py) (line 2133) asks the *destination's*
catalog about egress protection. An Iceberg catalog has no answer, so the error blames an old `opteryx-catalog`.

Other limits of C: it needs a public Iceberg REST catalog, does not support AWS Glue or S3 Tables, and refuses nested
columns. That suits a customer with a lakehouse, not most people leaving. Writing plain Parquet to any bucket would be
new work and would mean holding customers' write credentials.

**D. Paging or streaming.** Paging exists and is too slow. Streaming whole files through OData avoids signed links,
but every download would occupy a service that ran as at most one instance (NOV).

## 6. Recommendation: A first

### Smallest useful version

**1. A file list on OData.** The jobs routes already live there and results are read only from there.

- `GET /api/v4/job/{id}/files` returns the total rows and bytes, when the result expires and, for each file, its name,
  rows, exact bytes and checksums.
- `GET /api/v4/job/{id}/files/{name}` returns a link to one file that works for 15 minutes.

The first version of this design put every link in the list. Separate links mean a large download never outlives them,
and carrying on after a failure uses up only the files it needs.

**2. Studio.** Parquet offers every file. CSV and JSON stay at 25,000 rows, but say "first 25,000 of N rows" and point
to Parquet. No download is ever cut short silently.

**3. A docs page** with a short script that downloads every file, checks it and carries on after a failure.

That is all. No new job type, no new storage, no SQL changes.

### How it behaves

- **Who:** only the person who ran the query, checked on every request, as now.
- **After access is removed:** today a person keeps their results for up to 10 days. Every read now
  checks the statement again against their *current* access, as submitting it would. It does not use the recorded
  `scanned_relations`: those name the tables under a view, which a reader of the view may have no grant on. A link
  already issued still works for up to 15 minutes.
- **Links:** anyone holding one can use it until it expires (WEB). So: 15 minutes, one file each, never logged, and
  each issue recorded with who asked, in the request audit that already exists. New links are available until day 10.
- **Resuming:** ask for links only to the files that are missing. Files never change, so range requests work.
- **Egress protection** stops automatic copies into another workspace, not a reader taking rows out. This does not
  change that.

### Tables too big for one query

1. Tag the current version. A tag stops its files expiring.
2. Run several queries `VERSION AS OF` that version, each covering a range of the column the table is clustered on.
3. Download each result, check the row counts add up to the table's, then drop the tag.

Ranges must follow the clustering. Each query pays for every file it touches, so splitting on a column the files are
not ordered by could charge for the whole table each time. Only two queries can be queued per user
([interface.py:1530](../../jobs.opteryx/app/routes/v1/interface.py)), so they go in one after another. If a second one
waits over 20 minutes behind a long one, it shows as failed until it starts.

The customer does this by hand after step 1. Step 2 does it for them.

### What step 1 needs first

- **A cloud permission change**, which only you can make. Signing needs OData's service account to be allowed to sign
  as itself. This failed with a 403 in October for lack of that grant (NOTE). It also needs read access to the results
  bucket, which it should already have.
- **One measurement**, with your approval: how fast a worker writes a large `SELECT *`. Until then we cannot publish a
  size limit.

## 7. Later steps

### Step 1b: free leaving

A leaver pays today in two ways: £0.004/GB to read their own tables, and by being refused. The daily allowance, the
spending cap and a suspension each stop the queries they need (section 3). We must remove both, not only the price.

**How it works.** An owner of the billing account marks it as leaving. For 30 days:

- **Whole-table exports are free and never refused** by the allowance, the cap or a suspension. An export reads one of
  the account's own tables, all columns, with no join or aggregation. It may name a version and a range, so big tables
  can still be split.
- **The transfer is free,** with no download limit. We watch the volume and get in touch if it looks wrong.
- **Everything else is charged as normal,** including storage and other queries. Otherwise "leaving" would mean a month
  of free queries.
- **Leaving can be cancelled.** Using it again within a year needs a person to approve it, so it cannot be used as a
  free export every month. That approval must not become a way to refuse a real leaver.

**Where it goes.** Control writes `leaving_since` on the account. The rule itself is in one place,
[leaving.py](../../jobs.opteryx/app/leaving.py): a job that qualifies skips the suspension, cap and allowance checks and
carries `leaving_export`. The worker reads that one workspace free, and OData lifts the download limit. The engine and
the shared billing code do not change. A view does not count as a table: it could wrap any query and run it free.

**What it costs us** (INFERRED). `pypi_large`, an extreme case, would be £19.76 of query fees not charged and about
£4.60 of transfer paid. A full free account costs well under £1. It is too small to be a reason to delay.

**Until it is released,** do it by hand: credit the export queries of anyone who says they are leaving, and lift a
suspension for 30 days if they ask.

### The other steps

**Step 2: workspace export.** An open-source command-line tool that:

- writes each table as a folder of Parquet, all as of one time per table;
- writes definitions, tags, grants and fieldnotes as SQL and JSON;
- writes a list of files with checksums and row counts, and carries on where it stopped;
- says plainly what it could not take: secrets, history as history, and nested or VARIANT columns other tools may
  not read.

Done means the open-source engine opens the folder and every row count matches. It uses only step 1 and existing
statements, so it needs no new hosted service.

**Step 3: fix copying to Iceberg.** The egress question should go to the *source* workspace's settings. The
protection stays; only the wrong refusal goes. Small, and separate from the rest.

**Step 4: stored files.** Only if someone has a table that step 2 cannot handle in reasonable time.

**Keeping exports out of the way.** The worker already supports a background pool and a "small node" that takes long
background work ([claim.py](../../worker.opteryx/app/fleet/claim.py)). Exports could go there, but it needs a second
machine: about $50 a month for a spot one (NOV, from a list price for another region). Step 1 can go out without it; step 2 should not.

### What each download costs us

Google charges about $0.12/GiB to send data to the internet, and nothing within the same region (WEB). That is roughly
£0.085 per compressed GB (exchange rate assumed). We earn £0.004 per *uncompressed* GB. So **the query fee covers the
transfer only if the data compresses about 20 times or better**.

| Example (INFERRED) | Query fee | Transfer cost |
|---|---|---|
| 100 GB uncompressed, 5 times compression | £0.40 | about £1.70 |
| `pypi_large`: 4.94 TB uncompressed, 53.8 GB stored | £19.76 | about £4.60 |

The amounts are small, but repeated downloads of one result are free to the customer and not to us. So count bytes
issued per job from the start, and limit each job to a few full downloads, except for a customer who is leaving. A link can be used more than once while it
lasts, so the limit is approximate.

## 8. Decisions for the architect

| # | Decision | Recommendation |
|---|---|---|
| 1 | Build step 1? | **Ruled: yes** |
| 2 | Who can download files? | **Ruled:** whoever ran the query. They can already read every row |
| 3 | Check current access when issuing links? | **Ruled: yes**, on all result reads, not only files |
| 4 | How long do links last? | **Ruled:** 15 minutes |
| 5 | Who pays for the transfer? | **Ruled: we do.** Ordinary downloads are limited to 3 links per file; leaving has no limit |
| 6 | Is leaving free? | **Ruled: yes**, whole-table exports for 30 days, as in step 1b |
| 7 | Can suspended accounts export? | **Ruled: yes**, for the same 30 days. An unpaid bill is still owed, but does not hold the data |
| 8 | Allow OData to sign links? | **Yours to do:** on its own service account only |
| 9 | A second machine for exports? | Before step 2, not before step 1 |
| 10 | Order after step 1? | Step 1b with step 1 or straight after, then 2, then 3. Leave 4 until someone asks |
| 11 | The home page until then? | **Ruled:** there is no lock-in, so the claim stays |

**The EU Data Act** does not apply to Opteryx, which is not in the EU (ruled). We follow its aim, no charge for
switching, by choice. Nothing here depends on its dates or its notice periods.

## 9. Problems found, not fixed

1. **Studio cut downloads to 25,000 rows silently.** Fixed on 2026-12-30 by other work: it now says so. The home page says "Export any result set straight from the
   grid" ([index.html:897](../../web.opteryx/static/index.html)), which is untrue above that for CSV and JSON,
   and true for Parquet now that step 1 is live.
2. **Copying a hosted table to an Iceberg catalog is refused with a misleading error** (section 5C).
3. **Results stayed readable for up to 10 days after access to the table was removed.** Fixed in step 1 (section 6).
4. **The 20-minute limit is reported, not enforced**, so a runaway query keeps the only worker.
5. **The docs disagree about `GRANT` and `REVOKE`.** The known-limits page says they are not implemented; the statement
   pages describe them.

### Not checked

- Which versions are deployed, and live settings: `ODATA_MAX_TOP`, service memory, fleet size today.
- Whether OData's service account can read and sign for the results bucket.
- How fast a worker writes Parquet, and so the largest table one query can export.
- Whether other tools read our VARIANT columns.

## 10. Outside sources

- [Google Cloud Storage pricing](https://cloud.google.com/storage/pricing)
- [Google signed URLs](https://docs.cloud.google.com/storage/docs/access-control/signed-urls): 7 days at most; anyone
  holding one can use it
- [Cloud Run limits](https://docs.cloud.google.com/run/quotas): 60 minutes a request; 32 MiB a response unless streamed
- [Google's exit programme](https://cloud.google.com/exit-cloud): free transfer only when *Google's* customer leaves
  Google, so it does not help when ours leaves us
- [EU Data Act, unofficial copy](https://www.eu-data-act.com/): articles 1, 25, 29, 30 and 31

## 11. What was built

| Where | What |
|---|---|
| [odata: result_files.py](../../odata.opteryx/app/result_files.py), [jobs.py](../../odata.opteryx/app/routes/v4/jobs.py) | The file list, the links, and the check of current access |
| [web: sql_ide.js](../../web.opteryx/static/js/sql_ide.js) | "Download as Parquet" takes every file of a result over 25,000 rows |
| [jobs: leaving.py](../../jobs.opteryx/app/leaving.py), [interface.py](../../jobs.opteryx/app/routes/v1/interface.py), [check.py](../../jobs.opteryx/app/routes/v1/check.py) | Free exports for a leaving account, an estimate of zero for them, and the check of current access |
| [worker: worker.py](../../worker.opteryx/app/worker.py) | Reads the exported workspace free |
| [control: accounts.py](../../control.opteryx/app/routes/v1/accounts.py) | `POST` and `DELETE /v1/accounts/{id}/leaving` |
| [docs: Downloading Large Results](../../docs.opteryx/docs-site/content/docs/guides/downloading-large-results.md) | The guide and the download script |

**Approved by the owner, 2026-12-30:** these two routes, now in OData's
[frozen route list](../../odata.opteryx/tests/test_route_inventory.py):

- `GET /api/v4/job/{job_id}/files`
- `GET /api/v4/job/{job_id}/files/{name}`

**Before release, in this order:**

1. Let OData's service account sign as itself (`iam.serviceAccounts.signBlob`), read and list the results bucket, and
   update documents in the jobs database. Without the last, links still work but are not counted.
2. Release the worker before jobs. The other way round, an export would be admitted as free and still be billed.
3. Release OData before Studio and the docs page, which both use the new endpoints.
4. Try one real export of more than 25,000 rows. **Signing has only been tested with Google's reply faked.**
5. Regenerate the API reference pages from each service. **Done 2026-12-30.**

**Left out:** a button for leaving on the billing page. It is an API call for now.
