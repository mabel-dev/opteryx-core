# Hosted service: backup and durability

Status, 2026-12-30: step 1 is under way; steps 2 and 3 are proposals.

- **On:** daily catalog backups kept 28 days (running since 22 November), and deleted files on `opteryx_data`
  kept 35 days (raised from 7 on 30 December). The full 28-day window is reached on **27 January 2027**.
- **Live:** the maintenance pause and the daily check (08:00 UTC).
- **Drilled on 30 December:** a dropped table and a dropped workspace both came back identical from point-in-time
  recovery, and the workspace again from that day's daily backup. Recovering the catalog took 9 to 10 minutes each
  way, the restores 10 to 18 seconds, on very small tables
  ([results](../../opteryx-catalog/docs/RESTORE_RUNBOOK.md)).
- **Not done:** a drill on a large table, and one from a backup more than a few hours old.

Sections 1 to 4 describe the position before that change, except where they say otherwise.
The decisions for the architect are in section 7.

## 1. Summary

Customer data today is protected by one thing: Google keeps deleted files and old catalog
versions for 7 days, in the same project and region as the originals. That covers a mistake noticed
within a week. It does not cover a mistake noticed later, an administrator or stolen credential acting
on purpose, or loss of the region or project. No restore has been rehearsed, and the one restore script
cannot run at the moment.

The proposal has three steps:

| Step | What it adds | Running cost | What we could then say |
|---|---|---|---|
| **1. Longer window, tested** | Daily catalog backups kept 28 days, deleted files kept 35 days, a restore tool that works, a drill | about $10–30 a month | We can recover from mistakes for 28 days |
| **2. Separate copy** | A daily copy of files and catalog in another project and region, which production credentials cannot touch | about $25–65 a month more | We keep a separate backup, at most a day old |
| **3. Rehearsed rebuild** | A practised way to run the service in another region | mostly work, not cost | A recovery time for loss of the region |

Recommendation: do step 1 now and step 2 straight after. Leave step 3 until a customer needs it.
Do not use the word "backup" in public until step 2 has passed a drill.

### How sure each fact is

| Tag | Meaning |
|---|---|
| **CODE** | Read in the source on 2026-12-30. Shows what the code does, not which version is deployed |
| **NOV** | Read live on 2026-11-19 by [INFRA-01](../../opteryx-infrastructure/docs/infra-01/assessment.md) or [SEC-01](../../opteryx-infrastructure/docs/sec-01/inventory.md). May have changed |
| **NOTE** | Recorded in project memory, not re-checked |
| **GOOGLE** | Google Cloud documentation, read 2026-12-30 |
| **UNCHECKED** | Not established. Section 8 lists how to check it |

**No live check was possible.** The Google account in the `opteryx-core` `.env`, `github-actions@mabeldev`,
was disabled on 2026-12-28 on your instruction because its key may have leaked (NOTE). That is why it
reports "account not found". Every cloud setting below is therefore about six weeks old.

## 2. What the service holds

Everything is in Google project `mabeldev`, and in region us-east1 unless stated.

| Data | Where it is | Who or what can delete it |
|---|---|---|
| Table data files, delete files, manifests | Bucket `opteryx_data`, one bucket for all customers, 702 GB (NOV) | Snapshot expiration; the daily orphan sweep; `DROP WORKSPACE`; any identity with object admin: the worker, and the default compute account that most services run as (NOV) |
| Catalog: table records, schemas, snapshots, tags, views, materialized views, tasks, triggers, property graphs | Firestore database `catalogs`, 926 MB (NOV) | `DROP` statements by an owner; services with Firestore write access |
| Workspace properties, grants and policies | `catalogs`, under `$properties` and `$policies/access` (CODE) | As above. `DROP WORKSPACE` removes them all |
| Fieldnotes and up to 50 earlier versions of each | `catalogs`, under `$fieldnotes/items` (CODE) | Editors. Deleting a fieldnote deletes its history |
| Customer secrets, encrypted | `catalogs`, under `$secrets/items` (CODE) | `DROP SECRET`, `DROP WORKSPACE` |
| Keys that open those secrets | Cloud KMS in us-east1: ring `customer-secrets`, one key per billing account, and `opteryx-catalog-secrets/workspace-bindings` | Project owner. Who else is UNCHECKED |
| Users, service accounts, credential hashes, billing accounts, members, issued invoices | Firestore database `clients`, 0.9 MB (NOV) | Services; `remove_user` erases a person's details at once (CODE) |
| Job records | Firestore database `jobs`, 2.1 GB (NOV) | Expire after 10 days, by design (CODE) |
| Query results | Bucket `opteryx-results-us-east1` | Expire after 10 days. No soft delete (NOV) |
| Usage and charges | Tables under `platform.billing`, in `opteryx_data`. Raw source in bucket `mabel_logs`, which refuses deletion for 60 days, though that rule can be lifted (NOV) | As table data |
| Payment details | Stripe | Outside our control |
| Platform configuration | Firestore databases `config` and `opteryx-platform` | Services |
| Platform secrets, signing keys | Secret Manager, nearly all replicated globally (NOV) | Project owner; identities with secret admin |
| Audit log | Tables under `opteryx.ops`, in `opteryx_data` | As table data, so an incident that destroys data can destroy its own evidence |

Not ours to back up: tables in a customer's own catalog, database or bucket. We hold only the connection,
which is in `catalogs`.

A separate Firestore database, `(default)` in europe-west2, is what remains of the pre-November store. Its account
and job records are gone (read 2026-12-30). Daily backups
that expire by early January may still hold them, as may a 7 December export, deleted 2026-12-30 and recoverable
until 2027-01-06. None of it counts as a backup.

## 3. What protects it today

### 3.1 Files

- **Files are never changed in place** (NOTE, architect's ruling). Every write makes a new file, so damage
  means a wrong reference or a deletion, and any copy of a file is a correct copy.
- **Soft delete keeps deleted objects for 7 days** on `opteryx_data` and `mabel_logs` (NOV). Versioning is
  off. This is what made the August 2026 recovery possible.
- **Expiration is cautious.** A file must be found unreferenced twice, at least a day apart, before it is deleted
  (CODE, `orphan_quarantine.py`). The snapshot record is kept 7 more days as a restore pointer.
- **The orphan sweep is cautious.** It needs a sighting at least 20 hours old, objects over 24 hours old, and a
  live table list that has not shrunk by more than 10%; it handles 50 folders a run (CODE). Even so, it
  deleted a live table's manifest on 2026-12-21 (NOTE).
- **`DROP WORKSPACE` skips both.** It deletes the files itself, immediately (CODE, `drop_workspace`).
  Soft delete is the only thing left behind it.

### 3.2 Table history

By default a table keeps the current version, the version before it, and usually the last change a person
made (CODE, `expiration.py`). Anything older is removed at the next maintenance run unless it is tagged or the
table has a longer retention setting. A busy table can therefore lose its last good version within a day or
so. After that, only soft delete can bring it back.

### 3.3 Catalog

- Read live on 2026-12-30: `catalogs`, `clients`, `config` and `opteryx-platform` have 7 days of point-in-time
  recovery, deletion protection, a daily backup kept 28 days and a Sunday backup kept 98 days. The oldest
  backups are from 22 November. `jobs` has deletion protection but no point-in-time recovery and no backups.
- There is no copy outside us-east1. The one-off export of `catalogs` from 2026-11-14 was deleted on 2026-12-30,
  recoverable until 2027-01-06.

### 3.4 Drops

- `DROP TABLE` needs the owner role. It removes the table's catalog record at once. The files stay until the
  sweep takes them, normally one or two days later, and then sit in soft delete.
- `DROP WORKSPACE` is refused while `deletion_protection` is on, and it is on unless someone turns it off
  (CODE). That setting does not protect the tables inside. A lock on a table or collection does block a drop.
- There is no `UNDROP`. Public documentation says a drop cannot be undone, which is right for a customer.

### 3.5 Restoring

`opteryx-catalog/scripts/restore_snapshot.py` rebuilds an expired snapshot as a new table. It has three
gaps (CODE):

1. **It cannot run today.** It insists on the key file named in `opteryx-core/.env`, which belongs to the
   disabled account.
2. **It cannot restore a dropped table or workspace.** It stops if the table is missing from the catalog.
3. It works on one table at a time.

No restore drill is on record (NOV). The August recovery was real and succeeded, but it was done by hand and
not timed.

### 3.6 The rule that ties files and catalog together

A catalog is only useful if the files it names still exist. If deleted files are kept for *N* days, every file
the catalog named at any moment in the last *N* days is either still live or still recoverable. Go back
further than *N* days and the restored catalog names files that are gone.

So:

> **Deleted files must be kept at least as long as catalog backups.** Adding 28-day catalog backups while
> files stay at 7 days would look like a 28-day backup and be a 7-day one.

INFRA-01 proposed 28-day catalog backups without this. This design corrects that.

Two more consequences:

- **Pause maintenance before any restore.** Files written after the restore point look unreferenced to
  the restored catalog, and expiration and the sweep would delete them.
- **Take the catalog copy first, then copy the files.** Every file the catalog names must exist when the
  file copy starts. A restore point is valid only once the file copy that began after it has finished.

## 4. What happens when something goes wrong

"Today" times are estimates, because none has been measured.

| Failure | Lost today | How it is recovered today | Time today | After steps 1 and 2 |
|---|---|---|---|---|
| **Owner drops a table** | Nothing if we act within 7 days; everything after | Read the old catalog records with point-in-time recovery, restore the files, write the records back. By hand; no tool | Hours | 28 days, with a tool |
| **Owner drops a workspace** | Same, plus grants, fieldnotes and secrets | Same, for every table | Hours to a day | 28 days, with a tool |
| **Maintenance bug deletes live files** | Nothing within 7 days of the deletion, as in August; everything after. A quiet bug can pass 7 days | Pause maintenance, restore the files, repair manifests | Hours; August was done the same day | 35 days |
| **Engine bug writes wrong data** | The table, once good versions have expired and soft delete has passed: roughly 8–9 days on a busy table | `ROLLBACK TO VERSION` if a good version remains, otherwise the restore script | Minutes, or hours | About 36 days. **Damage found later than that is not recoverable** |
| **Careless administrator** | Up to everything, if not noticed in 7 days | Soft delete and point-in-time recovery | Hours to days | Restored from the separate copy |
| **Hostile administrator or stolen credential** | **Everything.** Whoever can change the bucket can switch soft delete off and then delete, and nothing deleted after that is kept (GOOGLE). The same goes for the databases | None | — | At most a day, provided the attacker lacks the backup project's credentials |
| **Encryption key destroyed** | Every stored customer secret under that key. Table data is unaffected | Cancel the destruction. Google's default wait is 30 days (GOOGLE); after that, none | Minutes, or never | The same; see section 5.5 |
| **Loss of a zone** | Nothing. Buckets and databases span zones | Automatic for data. The query machine is one VM, so queries may stop | Unknown for queries (NOV) | The same |
| **Loss of the region for a while** | Nothing, but the whole service is down | Wait for Google | Google's | The same until step 3 |
| **Loss of the region for good** | **Everything**, and the keys, which cannot leave the region (GOOGLE) | None | — | At most a day of data. Customers re-enter secrets. Days to rebuild until step 3 |
| **Project deleted** | Google allows 30 days to undo, but storage may go after 7 (GOOGLE) | Undo the deletion quickly | Hours | Restored from the separate copy |
| **Google account or billing suspended** | Everything, including any copy under the same account | Appeal to Google | Unknown | Not covered unless the copy is under a separate billing account |

## 5. Proposed design

### 5.1 Targets

A recovery point is how much recent work can be lost. A recovery time is how long until it is usable
again. The times are goals: **publish none until a drill has measured it.**

| Data | Mistake noticed within 7 days | Mistake noticed in 7–28 days | Region or project lost (step 2) | Recovery time goal |
|---|---|---|---|---|
| Table files | None lost | None lost, back to a daily catalog point | 24 hours | One table: 4 hours. All: 2 days |
| Catalog, grants, views, tasks, fieldnotes | 1 minute | 24 hours | 24 hours | 4 hours |
| Accounts and invoices | 1 minute | 24 hours | 24 hours | 4 hours |
| Usage records | None lost | 24 hours | 24 hours | 2 days |
| Customer secrets | 1 minute | 24 hours | **Lost; customers re-enter them** | — |
| Jobs and results | Not backed up for 28 days: they expire at 10 | — | Lost, by design | — |

### 5.2 Step 1: a longer window that has been tested

1. **Daily Firestore backups, kept 28 days**, on `catalogs`, `clients`, `config` and `opteryx-platform`. Leave
   `jobs` out, since its records expire at 10 days. The weekly backups kept for 14 weeks, found on
   2026-12-30, outlive the files and lengthen every deletion promise; remove them or change section 5.7.
2. **Raise soft delete on `opteryx_data` from 7 to 35 days.** That is 28 plus a week's margin, and Google allows
   up to 90. Turn it on for `tarchia`, which had none in November. The longer period applies only to files
   deleted after the change, so the 28-day promise becomes true **28 days after both settings are on**.
3. **Fix the restore tool.** Run it under your own Google login rather than a key file; let it take the table
   records from a restored copy of the catalog, so it works after a drop; let it do a whole workspace.
4. **Start the runbook by pausing maintenance.** The existing `platform_mode` switch does this: `read_only` refuses
   every scheduled maintenance run that writes (CODE). It also stops customers writing. Restoring one table
   should not need that, so also allow maintenance alone to be paused.
5. **Alert** when a daily backup is missing, or when the soft-delete setting on `opteryx_data` changes.
6. **Run the drill** in section 5.6.

This step does **not** protect against a hostile administrator or loss of the region.

### 5.3 Step 2: a separate copy

A new Google project, `opteryx-backup`, in us-central1.

**Files.** A daily Storage Transfer job, owned by the backup project, makes a backup bucket match
`opteryx_data`, including deletions. The backup bucket has 35 days of soft delete. A file deleted from
production therefore stays recoverable in the copy for 35 more days, then goes. No custom code is needed, and
the same setting handles customer deletions. If production is wiped, the copy follows within a day but is
still recoverable for 35 days.

**Catalog.** A daily export of the four databases, all at the same minute, taken before the file copy
starts. It goes to a second bucket with a locked 35-day retention rule, which nobody can shorten, including
the project owner (GOOGLE). A lifecycle rule deletes each export after that.

**Audit log.** Send audit entries to the locked bucket as well. After restoring an older catalog, the drops
and user removals since then must be applied again, and the log is the list of them.

**Isolation:**

- No production service, build pipeline or everyday login has any role in the backup project.
- The backup project gets read-only access to `opteryx_data`. Production gets permission only to add exports to the
  locked bucket.
- The backup project is owned by a separate administrator account with its own hardware key, not used day to day.
- **Remaining gap:** the file bucket relies on soft delete, which that one administrator could turn off. The
  locked rule cannot be used there, because it would block the daily deletions of newer files.

**Storage class: Nearline.** Its 30-day minimum charge is already covered by the 35-day hold. Coldline is cheaper to
hold but charges for at least 90 days, which punishes files that compaction replaces.

**Leave out** the `opteryx` public samples bucket (371 GB) if it can be downloaded again.

This replaces INFRA-01's proposal to make `opteryx_data` dual-region. A dual-region bucket is still one
bucket, so a deletion applies in both places. It protects against losing the region but not against a
mistake or an attacker.

### 5.4 Step 3: rebuild in another region

This is INFRA-01's Stage 2: container images, scheduled jobs, networking and configuration that can be brought up in
us-central1, rehearsed yearly. Steps 1 and 2 save the data. Without step 3, bringing the service back
means building it by hand, and no recovery time should be published for loss of the region.

### 5.5 Encryption keys

The keys cannot be exported or moved (GOOGLE), so they cannot be backed up.

- **Recommended:** accept it, and say so. A customer's secret is a credential for a system they control, so
  they can issue a new one. Losing a key loses no table data.
- **Later, if needed:** seal each secret under a second key in another region as well.
- **Either way:** check who can destroy a key, and restrict it to the owner. Do not disable or destroy old key
  versions, because the job that would move secrets onto the newest version is not built (secrets design, SEC-10).

### 5.6 The restore drill

Quarterly, and after any change to expiration, compaction or the sweep. It uses a drill workspace that we own
and writes only to new names. Record the date, the times and the result; that record is the evidence for any
public claim.

1. In the drill workspace, note row counts and checksums for several tables, including one with deletes, a
   view, a task, a grant and a fieldnote.
2. Drop one table. Drop the workspace.
3. Restore both, once from point-in-time recovery and once from a daily backup.
4. Restore a full copy of `catalogs` to a scratch database. For every table, check that every file its manifest names
   is live or recoverable. **This is the most important check**, because it tests the rule in section 3.6
   across every customer without changing anything.
5. From step 2 on: restore the drill workspace using only the backup project.
6. Compare counts and checksums. Any difference is a failed drill.
7. Delete the scratch copies.

Firestore restores only into a new database, and does not bring back automatic-expiry rules (GOOGLE). The
runbook must re-create those, and each service must be pointed at the new database.

### 5.7 Honouring a deletion request

| Stage | Longest time |
|---|---|
| Gone from queries | Immediately |
| Files deleted from production | Usually 1–2 days; immediately for a dropped workspace |
| Gone from production's soft delete | 35 days later |
| Gone from the separate copy | About a day after that |
| Gone from catalog backups and exports | 28 and 35 days (98 while the weekly backups exist) |

**Promise 45 days.** Individual records are not removed from backups early. If a backup is restored,
later deletions are applied again before customers can use it.

Two things must be handled first:

- **Deleting rows does not remove the previous version.** Expiration always keeps the version before the current
  one, however old (CODE), and tagged versions indefinitely. A customer erasing a person's details must make a
  further change to the table and drop any tag that holds the old version. The 45 days runs from then.
- **The sweep handles 50 folders a run.** A backlog lengthens the first stage, so alert if anything waits longer than a
  week.

### 5.8 Cost

List prices read 2026-12-30: Standard storage about $0.02 per GB a month, Nearline about $0.01, transfer between
US regions $0.02 per GB, Firestore backups about $0.03 per GB a month, Firestore reads $0.03 per
100,000. The daily volume of deleted files is **unknown**, and it drives the cost, so two cases are shown.
Sizes are from November.

| Monthly | 10 GB deleted a day | 50 GB deleted a day |
|---|---|---|
| Firestore backups | $3 | $3 |
| 28 more days of soft delete | $6 | $28 |
| **Step 1** | **about $9** | **about $31** |
| Copy of 702 GB in Nearline | $7 | $7 |
| Deleted files held in the copy | $4 | $18 |
| Transfer of new files | $6 | $30 |
| Daily exports (INFRA-01's estimate; document count uncertain) | $9 | $9 |
| **Step 2, in addition** | **about $26** | **about $64** |

One-off cost for the first copy: about $14. A full restore from the copy: about $21. Request charges are left out
because the number of files is unknown. The transfer figures assume new files roughly equal deleted ones, and no
separate Storage Transfer fee was found on the pages read.

## 6. Public wording

### True today

Subject to checking that soft delete is still on (section 8):

> Your tables are stored in Google Cloud's us-east1 region, across more than one data centre. We don't
> keep a separate backup, and a dropped table or workspace can't be restored from Opteryx. Keep your own copy
> of anything you can't afford to lose.

The live security and terms pages already say to keep your own copy. Do not add the 7-day window: it is
unrehearsed and the restore tool is not working.

**Correct before publishing:** the draft Terms, section 12.4, promise reasonable endeavours to restore "from our most
recent available backup". There is no such backup for table data today. The public `DROP WORKSPACE` page says nothing
is left on disk after the statement returns; in fact the files stay in soft delete for 7 days, and would for 35
after step 1.

### True once step 1 is built, 28 days have passed and a drill has succeeded

> We keep daily recovery points for 28 days, so we can undo our own mistakes. We test this every three
> months. They are kept in the same region as your data, so they don't protect against losing that region.
> If you drop something by accident, contact us quickly: we'll try to recover it, but can't guarantee it.
> Data you delete is gone from our systems within 45 days.

### True once step 2 is built and a drill has succeeded

> We back up your tables, views, permissions and settings every day to a separate Google Cloud
> project in another US region. Backups are kept for 28 days, can't be reached from the systems that run
> the service, and are tested every three months. In a disaster you could lose up to a day of changes.
> Secrets you've stored may need to be entered again. Query results aren't backed up. Data you delete is gone
> from our backups within 45 days.

Before step 2 goes live, the privacy page must say that data is also stored in us-central1. It currently names
only us-east1.

## 7. Decisions

| # | Decision | Recommendation |
|---|---|---|
| **1** | How far to go | **Step 1 now, step 2 next.** Step 1 alone leaves a stolen administrator credential able to destroy everything |
| **2** | How long to keep things | **28 days of catalog backups, 35 days of deleted files.** Shorter is cheaper; longer slows customer deletions |
| **3** | A second region for customer data | **us-central1, in a separate project.** This changes the privacy page. The alternative, a separate project in us-east1, avoids that but does not survive loss of the region |
| **4** | Who holds the backup project's keys | **A separate administrator account with its own hardware key.** A separate billing account too, if you want cover against Google suspending the main one |
| **5** | Stored secrets after a region or key loss | **Accept the loss; customers re-enter them.** The alternative is a second key in another region, which needs code changes |
| **6** | Whether customers get drops undone | **Best effort, by contacting us.** A self-service `UNDROP` would be a separate feature |
| **7** | The deletion promise | **45 days**, with documentation that erasing rows takes a further change to the table |
| **8** | A separate copy instead of INFRA-01's dual-region bucket | **Yes.** It also covers mistakes and attackers. The cost is losing up to a day rather than about an hour if the region is lost |

## 8. What you need to check

These only read. They need your own Google login.

```bash
gcloud storage buckets describe gs://opteryx_data --format="yaml(location,soft_delete_policy,versioning_enabled,retention_policy,lifecycle_config)"
```

```bash
gcloud firestore databases list --project=mabeldev --format="table(name.basename(),locationId,pointInTimeRecoveryEnablement,deleteProtectionState)"
```

```bash
for d in catalogs clients jobs config opteryx-platform; do echo "$d"; gcloud firestore backups schedules list --database="$d" --project=mabeldev; done
```

```bash
gcloud storage buckets get-iam-policy gs://opteryx_data
```

```bash
gcloud projects get-iam-policy mabeldev --flatten="bindings[].members" --filter="bindings.role~(owner|editor|storage.admin|datastore.owner|cloudkms)" --format="table(bindings.role,bindings.members)"
```

```bash
gcloud kms keys list --location=us-east1 --keyring=customer-secrets --project=mabeldev --format="table(name.basename(),destroyScheduledDuration)"
```

Also to find out:

- How much is deleted from `opteryx_data` each day: Cloud Monitoring, or the bucket's soft-deleted bytes. This
  settles the cost.
- Whether any live catalog still depends on the Aiven Postgres service, and what backups its plan
  includes. Notes disagree; the hosted code read here uses Firestore.
- Whether `gs://opteryx` can be downloaded again from its sources.

## 9. Sources

- Code, in `opteryx-catalog`: `opteryx_catalog.py` (`drop_dataset`, `drop_workspace`, `_guard_is_on`),
  `catalog/expiration.py`, `catalog/orphan_quarantine.py`, `security/kms.py`, `secrets/store.py`,
  `scripts/restore_snapshot.py`. In `xb500.opteryx`: `detect_orphaned_storage.py`,
  `reclaim_orphaned_storage.py`. Elsewhere: `JOB_TTL_DAYS` in `jobs.opteryx`, `fieldnotes.py` in
  `control.opteryx`, `lifecycle.py` in `register.opteryx`, and `docs/design/secrets.md` in `jobs.opteryx`.
- Memory: `ichnos_expiration_data_loss_recovery`, `catalog_manifest_truncation_data_loss`,
  `orphan_sweep_hazards_2026_12_28`, `previous_version_lost_to_expiration_2026_11_05`,
  `github_actions_service_account_disabled_2026_12_28`, `firestore_catalogs_moved_to_us_east1_2026_11_14`.
- Google: [soft delete](https://docs.cloud.google.com/storage/docs/soft-delete),
  [bucket lock](https://docs.cloud.google.com/storage/docs/bucket-lock),
  [transfer jobs](https://docs.cloud.google.com/storage-transfer/docs/cloud-storage-to-cloud-storage),
  [project deletion](https://docs.cloud.google.com/resource-manager/docs/delete-restore-projects),
  [Firestore backups](https://docs.cloud.google.com/firestore/native/docs/backups),
  [point-in-time recovery](https://docs.cloud.google.com/firestore/native/docs/pitr),
  [exports](https://docs.cloud.google.com/firestore/docs/manage-data/export-import),
  [key destruction](https://docs.cloud.google.com/kms/docs/destroy-restore),
  [key locations](https://docs.cloud.google.com/kms/docs/locations),
  [storage prices](https://cloud.google.com/storage/pricing),
  [Firestore prices](https://cloud.google.com/firestore/pricing).
