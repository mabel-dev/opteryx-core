# Reading customers' Iceberg tables on AWS from the hosted service

Status: D1-D11 ACCEPTED as recommended 2026-12-31. D7 (the signer) was first sent back for more thought, then ruled: our own.
Built so far, not released: steps 1 to 3 of the release order. That is several keys with session tokens (`hadro`), the
per-workspace S3 filesystem (`opteryx-core`), and the signer, `aws` settings, vended S3 keys and write refusals
(`opteryx-iceberg`, `tests/test_workspace_aws.py`). Of step 5, the copy fix is in
the worker, jobs and odata; their new versions wait for steps 1 to 3 to be published. Step 6: control stores, tests and
lists these catalogs. Its failed tests return a code (`files_refused`, `wrong_region`, `no_file_credential`), which the website
shows as section 7's messages. Step 7, the form: control describes the Glue and S3 Tables fields (`ICEBERG_PROVIDERS`) and the website
draws them, for an access key only; docs and the public claim wait for the live test. Written from reading the code and AWS's documentation; nothing has been sent to AWS.

## Recommendation

Build reads for all three cases in two stages, on one shared base:

- **Stage 1: a stored access key**, for AWS Glue and Amazon S3 Tables; and **the catalog's own temporary S3 credentials**
  ("vended" credentials) for any other REST catalog, such as Polaris.
- **Stage 2: a role in the customer's account that Opteryx assumes.** No AWS secret is stored. It becomes the default in the
  form, and it also covers REST catalogs that do not vend credentials.

The role is the better grant: it is temporary, the customer can revoke it alone, and AWS recommends it over access keys [1].
The key goes first because it needs no new Google identity and almost no change to the resolvers. None of it is thrown away:
the signer, the per-workspace S3 reader, the region rules and the form are the same for both.

Reads only. Writes to AWS-bound workspaces are refused by name.

## Decisions

| # | Question | Ruling |
|---|---|---|
| D1 | How does a customer grant access? | **Both, in stages**: access key first, role second and then the default. |
| D2 | When does the website claim it? | **After stage 1 passes the live test**, saying "with an access key". Some customers will not hand over a long-lived key, so claim "no stored key" only after stage 2. |
| D3 | REST catalogs with files in private S3? | **Vended credentials** (stage 1). For catalogs that do not vend, **the role** (stage 2). No second stored secret per workspace. |
| D4 | Where may a signed request go? | **Only AWS's own Glue and S3 Tables addresses**, commercial regions only, one region per workspace. No custom S3 endpoints. |
| D5 | How is the role protected against another customer naming it? | **An ID that Opteryx generates per workspace** and the role must check. Opteryx tests the check and **refuses a role that does not make it**. |
| D6 | Which identity does Opteryx present to AWS? | **One new Google service account**, used for nothing else. No Opteryx-owned AWS account or AWS key. |
| D7 | Which signer signs catalog requests? | **Our own, about 30 lines of standard-library Python in `opteryx-iceberg`**, replacing `botocore` for self-hosted signing too. No new dependency anywhere. This replaces the 2026-12-26 ruling (D2 of the REST client design). See section 2. |
| D8 | Which key encrypts the stored access key? | **The one that already encrypts every binding** (`CATALOG_KMS_KEY`). The alternative is the billing account's own key, as for `CREATE SECRET`; if wanted, move all bindings together, separately. |
| D9 | Writes? | **Not now.** |
| D10 | Do we warn about AWS's transfer charge? | **Yes**, one line in the form and in the docs. |
| D11 | May a live test use your AWS account? | **Yes**, for under an hour, with the existing test script extended. What it needs is under Testing. |

## What is true today

"Code" means read in the source. "Tested" means someone ran it.

| Claim | Basis |
|---|---|
| Self-hosted reads Glue and S3 Tables. | Tested on AWS 2026-12-30: all 8 tables behaved as expected. |
| Hosted refuses both. `check_tenant_properties` (`opteryx_iceberg/metastore.py`) allows only `uri`, `warehouse`, `token`, `credential`, `scope`, `oauth2-server-uri`, `auth` and two headers, so no signing setting can be stored. | Code |
| **Hosted cannot read Iceberg files in S3, whatever the catalog.** See below. | Code, not tested |
| The worker has no AWS identity. | Code, with one gap: see below |
| Hosted reads private S3 files with `READ_*(..., credentials => 'ws.secret')`. | Tested: the release canary does it |
| Flight does not open workspace bindings; it registers only the native catalog. | Code |

**Files in S3.** `opteryx_iceberg/fileio.py` keeps one S3 filesystem per process, which signs with the process's own AWS
credentials. With none, the read stops at "No AWS credentials found". If the catalog vends an S3 key, `_check_identity`
refuses it because it differs from the process's key. Public buckets fail the same way, since nothing falls back to an
unsigned read. Vended credentials work today for Google Cloud Storage only (`VendedGcsFileSystem`).

**The worker's identity.** The fleet runs as a Google service account, and no `AWS_` setting appears in the worker repository.
Two sources could not be seen: the instance template's `worker-env` and `worker-secrets`, and the Firestore configuration
document, whose values are copied into the environment at start. **Check both before building**: an AWS key there would today be
used for any tenant's `s3://` table.

## 1. How a customer grants access

**Stage 1, access key.** The customer makes an IAM user that can only read, and gives Opteryx its key. They rotate it by saving
a new one. It works until they delete it, which is its weakness.

**Stage 2, role.** Google is a built-in identity provider in AWS, so the customer creates no provider [2], and the call that
exchanges a Google token for a role session needs no AWS credentials [3]. That is why no Opteryx AWS account is needed.

1. Opteryx generates a random ID for the workspace and shows it in the form with a ready-made trust policy.
2. The customer creates the role and pastes its ARN back.
3. For a read, the service asks Google for a token for the dedicated service account, with that ID as its audience, and sends it
   to AWS's `AssumeRoleWithWebIdentity`.

```json
{"Effect": "Allow", "Action": "sts:AssumeRoleWithWebIdentity",
 "Principal": {"Federated": "accounts.google.com"},
 "Condition": {"StringEquals": {
   "accounts.google.com:sub":  "<numeric ID of Opteryx's service account>",
   "accounts.google.com:oaud": "<this workspace's ID>"}}}
```

This call has no `ExternalId` parameter [3]; the audience does that job. `oaud` is the right key because, when a token has an
`azp` claim, AWS matches `aud` against `azp` instead [4]. Google documents `azp` for instance tokens [5]; the live test must
confirm the claims of the token we send.

*Another customer names your role.* They learn the ARN, which AWS does not treat as secret [6], and put it in their own
workspace. Opteryx asks with **their** ID, and your role refuses it. This only works if the role checks the ID, and AWS does not
force that for Google [7]. So on save, and on each listing refresh, Opteryx also tries the role with a wrong ID. If AWS accepts
it, the binding is refused with the missing line shown.

*Why not an AWS account of our own that assumes the role with an `ExternalId`?* It is the more familiar form, but it adds an AWS
account to run, and chained roles are capped at one hour [8].

**Session length.** One hour, AWS's default [3]. Renew when under 30 minutes remain. Keys are fixed when a query is planned, so
a scan that outlives its session fails with a clear message; it is never retried under another identity. I did not find a hosted
limit on query run time to compare this with.

**Less than the role allows.** The request carries a session policy listing only read actions, so an over-generous role still
gives Opteryx reads only. A stored key cannot be narrowed this way.

**What the customer allows** (from the policy the live test used):
- Glue: `glue:GetCatalog`, `GetDatabase(s)`, `GetTable(s)`, and `s3:GetObject` on the table files.
- S3 Tables: `s3tables:GetTableBucket`, `GetNamespace`, `ListNamespaces`, `ListTables`, `GetTable`,
  `GetTableMetadataLocation`, `GetTableData`.
- Buckets encrypted with the customer's KMS key also need `kms:Decrypt`. Tables governed by Lake Formation need its grants too
  [9]. Neither has been tested.

## 2. Where the credential lives and how it travels

One secret per binding is enough, because an access key ID, a region and a role ARN are not secrets:

| Case | `config.aws` | The one secret |
|---|---|---|
| Glue or S3 Tables, key | `region`, `access-key-id` | secret access key, `inject-as: aws.secret-access-key` |
| Glue or S3 Tables, role | `region`, `role-arn` | none |
| Other catalog, vends | absent | catalog token, as today |
| Other catalog, does not vend | `region`, `role-arn` | catalog token, as today |

The resolvers already place a secret at a dotted path. One fix is needed: they copy `config` shallowly, so the nested secret
would also be written into the binding object, which jobs keeps for 60 seconds. They must copy the `aws` block.

The workspace ID is stored on `$properties`, **outside** the binding, and is never read from `config`: a customer who could
write it could claim someone else's. The resolver passes it as a separate argument, as `access` is passed now. A recreated
workspace gets a new ID.

From there, one object per metastore supplies the current key to:
- **the catalog signer** (D7), which signs and then sends through the existing pinned adapter. The operator's signer *replaces* that
  adapter for the catalog's address, so reusing it as it is would remove the protection against private addresses;
- **the file reader**, a new `opteryx-core` S3 filesystem that `IcebergFileIO.data_filesystem` returns, as for Google. The engine
  already accepts a filesystem per table and signs each request with the keys it is given.

**The signer (D7).** File reads need nothing new: the engine signs those with the libcurl it vendors. Only catalog requests, a few
small ones while a query is planned, need a signer. They are sent by `opteryx-iceberg`, not by the engine.

| Option | Finding |
|---|---|
| The engine's libcurl | **Does not work as it stands.** For every service but S3, AWS signs the path encoded a second time. The vendored libcurl 8.6.0 signs it as sent. S3 Tables puts an encoded ARN in the path (`arn%3Aaws...`), so its signature would be wrong. It would need a patched or newer libcurl, and the engine's client would have to return error bodies, which it drops. |
| `botocore` | Correct, but a large package in every hosted image for one calculation. It also looks for ambient credentials by itself, which hosted must never do. |
| **Our own** | Uses `hashlib` and `hmac`, takes a key and never looks for one. |

A 26-line trial gave the same signature as `botocore` 1.43.62 in 12 of 12 cases: Glue and S3 Tables, GET and POST, encoded ARNs and
namespaces, paging, with and without a session token. It has not been sent to AWS; the live test does that. `botocore` stays as the
reference in the tests, where it is already installed, so a difference fails CI.

Self-hosted signing uses it too, so there is one signer. Without a key in its settings, self-hosted uses the engine's
existing credential search. `client.profile-name` goes; `AWS_PROFILE` does the same job. `boto3` remains only for self-hosted
writes to S3.

## 3. Isolation

| Rule | How it holds |
|---|---|
| No fallback to Opteryx's identity | The new filesystem requires a credential and a region. Today's `OpteryxS3FileSystem` treats a missing one as "use the process's", so the constructor must refuse it. An `s3://` table with neither a binding credential nor a vended one is refused. |
| One workspace's credential is never used for another | It lives on that workspace's metastore. There is no process-wide AWS credential or session cache to look up wrongly. |
| Concurrent queries do not mix | The key is passed with each request. Connections are shared but carry no identity. |
| A changed binding takes effect | The connector cache checks the binding's version, which never repeats, even for a recreated workspace. |
| Cached file bytes do not cross workspaces | The filesystem sets `object_versions`, so a cached file is served only after S3 has shown it to this credential. **Without it the cache is keyed by path alone**, and one workspace could be served another's data. |
| Cached manifests do not cross | Their key includes `read_as`. Set it to workspace *and* credential identity, so that a rebind to a narrower key does not see older entries. |
| Signed requests go only to AWS | Signing is on only if `uri` is exactly the Glue or S3 Tables address built from the binding's region. A signature never contains the secret key. |
| A catalog cannot redirect the credential | The `aws` block joins the settings a served `/v1/config` may not change. Files are read only from AWS's S3 host for the region. A served `s3.endpoint` is refused. |
| A vended key is the catalog's | It is taken only from the load-table reply's `storage-credentials` or `config`, never from table properties, which any table writer can set. |

**Proof** is a test, not an argument: two workspaces with different keys and the same object path, run at the same time against a
server that checks signatures, asserting which key signed every request. Then swapped, rebound, and with no key at all.

**What remains.** A binding's encrypted secret is not tied to its workspace, so someone able to write the production catalog
database could move it to another. That is true of every binding today (D8).

## 4. Regions, addresses and vended credentials

- Addresses: `https://glue.<region>.amazonaws.com/iceberg` [10] and `https://s3tables.<region>.amazonaws.com/iceberg` [11]. The
  form builds them from the region, so the customer never types one. The region becomes part of a host name, so it is checked
  against a strict pattern. China and GovCloud are out.
- One region per binding. S3 answers for a bucket elsewhere with a redirect, which is not followed; the error names the region.
- Vended credentials are the simplest route for case (c). The client already asks for them on every request, the Iceberg
  specification defines the keys [12], and Polaris vends temporary S3 credentials [13]. The region comes from the served
  `client.region`; without one the read is refused.
- They are renewed by loading the table again, as for Google. The expiry key Polaris uses is
  `s3.session-token-expires-at-ms` [13]; the specification does not name one.
- They are not needed for Glue or S3 Tables, where the customer's credential reads the files. AWS's pages do not say whether Glue
  vends to signed requests. If a reply does carry credentials, use them.

## 5. Writes, left out

They do not come free. They need: uploads, deletes and commits signed per workspace (today all use Opteryx's one identity, through
`boto3`, which hosted does not install); S3 Tables writes, which are not built even for self-hosted; wider customer policies; and
handling for a session that ends during a commit.

So INSERT, UPDATE, DELETE, MERGE, CREATE, OPTIMIZE and snapshot expiry must refuse with "Opteryx reads this catalog but does not
write to it", even where the workspace's `writes` is on.

## 6. Repositories and release order

| Order | Repository | Stage 1 | Stage 2 |
|---|---|---|---|
| 1 | hadro | several keys, each with its own buckets; session tokens | a stand-in for AWS's token exchange |
| 2 | opteryx-core | the per-workspace S3 filesystem | token exchange for a given role; today's version reads process settings |
| 3 | opteryx-iceberg | `aws` settings, the signer, vended S3, write refusals | role support |
| 4 | opteryx-catalog | none | the workspace ID |
| 5 | worker, jobs, odata | new versions, the copy fix | fetch the Google token, pass the ID |
| 6 | control | allow, test and list these catalogs | same, plus the wrong-ID check |
| 7 | web, then docs and website | form | role becomes the default |

Control goes after the three readers, so that no binding can be saved before they can read it. A reader that is behind refuses the
`aws` block by name; it does not misread it. Upload only writes, so it needs the new version only for the clearer message. Flight
needs nothing.

**Existing bindings** are unchanged: no stored field moves and none is rewritten. The one visible difference is a workspace whose
catalog vends S3 credentials, which starts working.

Stage 2 also needs you to create the Google service account and let the worker, jobs, odata and control accounts request tokens
as it.

## 7. Studio form, test and messages

"Apache Iceberg" gains a first question: **AWS Glue**, **Amazon S3 Tables**, or **another REST catalog**.

- Glue: region, account ID, key or role. S3 Tables: table bucket ARN, which already contains the region, then key or role.
- Role: shows the ID, the trust policy and the read policy, with copy buttons.
- Transfer line: "AWS charges you for data that leaves AWS."

Today's test only lists namespaces, so a key that cannot read files passes it. For these catalogs it should also load one table
and read the start of one file. If the catalog is empty it says that file access was not tested. As now, AWS's own text is never
shown.

| Failure | Message |
|---|---|
| Key refused | AWS rejected the access key. Check the key and that it is active. |
| Role refused | AWS did not let Opteryx use this role. Check the ARN and the trust policy. |
| Role does not check the ID | This role would accept any Opteryx workspace. Add the condition shown. |
| Catalog works, files refused | Connected, but the credential cannot read the table's files. Allow `s3:GetObject` (or `s3tables:GetTableData`). |
| Wrong region | The table's files are not in `<region>`. |
| No credential for S3 files | This catalog did not supply credentials for its S3 files. Add a role. (Stage 1: "This is not supported yet.") |

## 8. Testing

**Offline, in CI, with hadro.** It already checks S3 signatures. It needs the additions in section 6, and a small signed REST
catalog in front of it. Cover the isolation proof, a refused presigned URL, expiry and renewal, a wrong region, a hostile catalog
(changed endpoint, unknown bucket, `aws` settings served back), and every write refusal.

**Live, once per stage, before any public claim.** Extend `opteryx-iceberg/scripts/aws_interop.py`, which makes, reads and removes
Glue and S3 Tables fixtures in us-east-1. It needs from you:

- a yes to creating those resources, and an AWS admin profile for the setup step (Claude does not need to see the keys);
- a workspace on hosted for each of Glue and S3 Tables, and you to enter the reader's key in the form;
- for case (c), a Polaris catalog that stores to S3. The current fixture stores to Google Cloud Storage;
- for stage 2, the Google service account, and one role with the ID check and one without.

Pass means: every table gives the same rows as self-hosted; the role without the check is refused; a second workspace using the
first one's role is refused; and AWS's own log shows only the expected identity.

After that, one small Glue table in the worker's release canary would keep it true. It would also mean AWS being down blocks a
release, as the existing S3 check already does.

## 9. Cost to the customer

- **Data leaving AWS**: the first 100 GB a month is free across the account [14], then $0.09/GB from US East. The price is from
  the task brief; AWS's page did not show it to the tool I used, so check it before publishing. Reading 1 TB (1,000 GB) in a month
  is about **$81**. Other regions have other prices.
- **How much leaves**: only the columns and row groups a query needs, compressed. Cached files are not fetched again, but each
  worker has its own cache.
- **Requests** are small: S3 GETs are about $0.0004 per 1,000 [15], and Glue's first million requests a month are free [16].
- Customers who scan whole tables often are better served by self-hosting inside AWS. The docs should say so.

## Sources

Read 2026-12-31.
[1] docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html
[2] docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_create_for-idp_oidc.html
[3] docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRoleWithWebIdentity.html
[4] docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html
[5] docs.cloud.google.com/compute/docs/instances/verifying-instance-identity
[6] docs.aws.amazon.com/IAM/latest/UserGuide/confused-deputy.html
[7] docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_oidc_secure-by-default.html (Google is not in its list)
[8] docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
[9] docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-glue-endpoint.html
[10] docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html
[11] docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html
[12] raw.githubusercontent.com/apache/iceberg/main/open-api/rest-catalog-open-api.yaml
[13] polaris.apache.org/releases/1.10.0/vended-credentials/ (read as a summary, not word for word)
[14] aws.amazon.com/ec2/pricing/on-demand/
[15] aws.amazon.com/s3/pricing/
[16] aws.amazon.com/glue/pricing/
