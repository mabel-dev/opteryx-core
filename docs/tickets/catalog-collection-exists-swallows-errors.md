# opteryx_catalog.collection_exists turns every error into "does not exist"

Repository: `opteryx-catalog`. Found 2026-12-03 while diagnosing opteryx.app#583 (see
`catalog-ctas-creates-recordless-collection.md`).

## The code

`opteryx-catalog/opteryx_catalog/opteryx_catalog.py:3664`:

```python
def collection_exists(self, collection: str) -> bool:
    """Return True if the collection exists."""
    try:
        return self._collection_ref(collection).get().exists
    except Exception as exc:  # noqa: BLE001 - Firestore client boundary
        # On any error, be conservative and return False. ...
        logger.debug("collection_exists(%s) failed (%s)", collection, exc)
        return False
```

Any failure of the lookup — permission denied, wrong project or database, a network error, a client
bug — is reported as "the collection does not exist", logged only at debug level.

## Why it matters

The comment's reasoning covers one caller (a create that re-checks under its own guard). Others act on
False as a fact:

- `upload.opteryx` refuses the upload with "'<ws>.<collection>' does not exist; create the collection
  first" (`app/services/negotiate.py:224`), a refusal the client reports as "retrying will not help"
  (exit 3). A transient Firestore error becomes a permanent-looking, wrong diagnosis.
- `OpteryxConnector.drop_collection` (`opteryx/connectors/opteryx_connector.py:2185`) raises
  `DatasetNotFoundError`, or silently returns under `IF EXISTS`, when the lookup failed.

On 2026-12-03 this made "does `sbom` have a collection record, or did the lookup fail?" impossible to
answer from the error. It turned out to be the former, but the error could not say so.

## Fix

Let the lookup's errors propagate; return False only when the lookup succeeded and found no record.
The create-collection caller that wants the conservative behaviour can catch at its own call site,
where retrying is actually what happens. This breaks no caller that depends on a real answer; a caller
that was relying on "error ⇒ False" was already wrong.
