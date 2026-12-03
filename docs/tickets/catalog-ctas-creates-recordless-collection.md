# CTAS / CREATE TABLE into a missing collection leaves a collection with no record

Found 2026-12-03 while wiring opteryx.app#583 (SBOM upload to `opteryx.sbom`).

## What happened

`opteryx.sbom` did not exist. A CTAS into `opteryx.sbom.planets` succeeded, and the catalog UI then
listed `sbom` as a collection containing `planets`. The upload service (`upload.opteryx`) still refused
the first upload to a new dataset in it:

```
opteryx-upload: 'opteryx.sbom' does not exist; create the collection first
```

Both are telling the truth about different things. The collection exists only as the parent path of
the dataset record; the collection record itself was never written.

## Why

- `OpteryxConnector.create_relation` (`opteryx/connectors/opteryx_connector.py:1965`) calls
  `catalog.create_dataset(relative_id, ...)`. CTAS and plain `CREATE TABLE` both go this way.
- `opteryx_catalog.create_dataset` (`opteryx-catalog/opteryx_catalog/opteryx_catalog.py:1489`) writes
  `<collection>/datasets/<name>` and nothing else. It neither checks that the collection record exists
  nor creates it. Firestore allows a child record under a missing parent, so the write succeeds.
- Anything that lists collections from the paths under them shows the collection. Anything that asks
  `collection_exists` (one lookup of the collection's own record) says it is not there. The upload
  service asks the latter (`upload.opteryx/app/services/negotiate.py:224`) and refuses, deliberately:
  an upload never creates a collection.

So the engine and the upload service disagree on whether a dataset may be created in a collection that
does not exist, and the engine's answer leaves the catalog half-made: no owner, description or
permissions record for a collection that appears in the UI.

## Repro

```sql
CREATE TABLE opteryx.<new_collection>.t AS SELECT * FROM $planets;
```

Then push any new dataset into `opteryx.<new_collection>` with `opteryx-upload`: refused as above,
although the UI lists the collection.

## Decision needed (architect)

Which behaviour is right for a dataset created in a collection with no record:

- **Refuse**, as the upload service does: `CREATE TABLE` / CTAS fail with "collection does not exist;
  CREATE COLLECTION first". Consistent with "a collection is a namespace with its own permissions,
  never created by accident".
- **Create the collection record** as part of the dataset create, with the same author.

Either way `create_dataset` must stop writing a dataset under a missing collection record; where the
check lives (engine connector or `opteryx_catalog.create_dataset`) follows from the choice.

## Existing half-made collections

Any collection created this way so far has the same gap. `CREATE COLLECTION <ws>.<collection>` (without
`IF NOT EXISTS`) writes the missing record; on a collection that does have one it fails with "already
exists", which also tells you it was fine. A sweep for dataset records whose collection record is
missing would find the rest.
