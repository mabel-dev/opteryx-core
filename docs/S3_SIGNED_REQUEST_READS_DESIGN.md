# S3 reads signed per request (so that Amazon S3 Tables can be read)

Status: R1-R4 ACCEPTED as recommended and BUILT 2026-12-30. All 8 AWS tables answer as expected, S3 Tables included.
All six checks pass. Speed, 16 interleaved rounds against a local S3 server, median before and after: 200 small files 0.584
and 0.557 s, scattered columns 0.499 and 0.492 s, a few large reads 3.189 and 3.128 s. Not measured over a network to AWS.

Found while building: libcurl resolves `../` in a URL before it signs, so a key such as `exports/../private/a` would have
passed a stored secret's scope check and fetched another object. Signed requests send the path as given (`CURLOPT_PATH_AS_IS`).

## Problem

Amazon S3 Tables answers every file read with HTTP 403, "S3 Tables does not support presigned URLs"
(measured against AWS, 2026-12-30). Opteryx reads every private `s3://` file through a presigned URL
(`s3_filesystem.py`), so no S3 Tables table can be read. AWS accepts the same signature in an
`Authorization` header, from the same user, on the same file.

`s3_filesystem.py` says presigning "is the only mechanism", because one header cannot authenticate two
objects. That is true of a header made at planning time. It is not true if each request is signed as it is sent.

## Proposal

The native HTTP client signs each S3 request when it sends it, with libcurl's own signer
(`CURLOPT_AWS_SIGV4`). It is already compiled into the libcurl we vendor (8.6.0). No new dependency and no
signing code of ours.

1. `src/cpp/http_client.hpp`: a small value type, `RequestAuth`: none, a bearer header (GCS today), or AWS keys
   with their region and optional session token. `get`, `get_many`, `head` and `head_many` take one per call.
   For AWS keys the client sets the signing options on each request; retries are new requests, so they are signed again.
2. The `auth_header` string that already runs from the filesystem to every native reader becomes a `RequestAuth`:
   the Parquet pipeline and footer fetch (`io_pipeline.hpp`, `filesystem.hpp`, `pool_reader.pyx`), Avro, ORC and
   Vortex. The rule stays: a filesystem either signs URLs or supplies one credential, never both or neither.
3. JSONL has no slot for a credential today. It gets the same one.
4. `OpteryxS3FileSystem` supplies the credential and plain object URLs. Its Python reads (listing, HEAD, metadata
   files, ranges) pass the same credential to the same client.

One credential serves a whole scan, including one whose files sit in several buckets.

## What was measured (probe linked to the vendored libcurl, no engine change)

| Check | Result |
|---|---|
| S3 Tables, whole file and two byte ranges | 200, 206, 206 |
| Ordinary S3 bucket (Glue's), byte range | 206 |
| hadro, which verifies signatures: names with `=`, spaces, `+`, `%`, `ü`, quotes | All 200 |
| hadro, wrong secret | 403 |
| Signing cost, 4,000 requests to a local server, 3 rounds each way | -4 to +19 microseconds a request: within the noise |

Not measured: a scan with many concurrent requests over HTTP/2, session tokens, and AWS under load.

## Behaviour that changes

- **Long scans.** A presigned URL expires an hour after planning, or when a temporary key does. Request signing removes the
  first limit. A temporary key is still fixed at planning, so a scan that outlives its key fails, as it does now.
- **Redirects.** A signed request must not follow one: the session token would go to whatever host it names. S3 redirects a
  request for a bucket in another region; the client reports that status instead of following it. Bearer requests are unchanged.
- **Secrets.** Today only signatures reach native code; the secret key would now. `RequestAuth` therefore has no text
  form, and must not appear in errors, telemetry, `EXPLAIN` or a serialised plan. A test holds each of those.
- **READ_* functions.** The rule stands: they never use this process's own keys. A stored secret's scope check still runs on every path.

## Decisions

**R1. Which reads change?** Recommend: every private S3 read, and delete presigning once nothing uses it.
One mechanism, and it fixes the one-hour limit everywhere. It touches every S3 user, so it needs the A/B check below.
Alternative: only buckets whose names end in `--table-s3`, AWS's reserved suffix for S3 Tables. Smaller risk now, but two
mechanisms to keep and a rule keyed on a name.

**R2. Who signs?** Recommend: libcurl. Alternatives: our own C++ signer (more code to get wrong), or a header per file
made in Python (needs a list beside every URL list, and AWS limits a signed header's age, so long scans would fail).

**R3. Region.** Recommend: leave it at one region per process, as now. S3 Tables in another region stays unreadable, with a
clear error. A region per catalog belongs with the hosted sign-in design.

**R4. Glue's `Content-Type` default** (`opteryx-iceberg/rest.py`). Glue's `/v1/config` serves a default for this header and the
guard refuses it, so users must repeat the value in their binding. Recommend: ignore that one served default. Glue answered
config and table loads without it. Every other served header is still refused.

## Not included

- Writes to S3 Tables. They also need changes to staged creates and drops, and write work is in flight elsewhere.
- Hosted sign-in to AWS. This removes one obstacle to it: a tenant's temporary keys fit in `RequestAuth`.

## Build order and checks

1. `RequestAuth` in the client, with GCS moved onto it. No behaviour change; `make q`.
2. S3 through it, in every reader, tested through hadro. The test server must REFUSE presigned URLs, or a reader left behind
   would pass unnoticed. hadro accepts both today, so it needs an option for this (a sibling repository).
3. Awkward object names, wrong key, session token, redirect refused, and the secret absent from errors, telemetry and plans.
4. A/B of the same S3 scan, before and after: many small ranges and a few large ones. Slower means it does not ship.
5. `make slt`, `make ci`, the opteryx-iceberg suite.
6. `opteryx-iceberg/scripts/aws_interop.py read` against the AWS tables: all 8 as expected.

`io_pipeline.hpp` also holds the uncommitted string `IN` list fix, so this starts after that is signed off.
