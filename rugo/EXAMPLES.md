# Rugo — Examples

Runnable examples for all three rugo readers. All examples assume the project root is on `sys.path`.

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))
```

---

## Parquet

### Read schema from a file

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.parquet import read_metadata

# Footer parse only — no column data read
meta = read_metadata("testdata/planets/planets.parquet")

print(meta.num_rows, meta.num_row_groups)  # e.g. 9 1

for col in meta.schema_columns:
    print(col.name, col.physical_type, col.logical_type, col.nullable)
```

---

### Read schema from bytes

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.parquet import read_metadata

with open("testdata/planets/planets.parquet", "rb") as f:
    data = f.read()

# bytes, bytearray or memoryview of the whole file
meta = read_metadata(data)
print(meta.num_rows)
```

---

### Decode columns from a file

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.parquet import read_parquet

# A filename or the file's bytes; one Morsel per row group, in file order
for morsel in read_parquet("testdata/planets/planets.parquet", columns=["id", "name"]):
    for name in morsel.column_names:
        vec = morsel.column(name)
        print(name, vec.type, vec.length)
        print(vec.to_pylist())
```

---

### Predicates (statistics and bloom filter pruning)

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.parquet import read_parquet

# Row groups are pruned by footer min/max and, for equality on a file source,
# by the bloom filter; surviving morsels are then filtered row by row.
for morsel in read_parquet(
    "testdata/planets/planets.parquet",
    columns=["id", "name"],
    predicates=[("name", "==", "Earth")],
):
    print(morsel.column("name").to_pylist())  # ['Earth']
```

### Telemetry

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo import rugo_native
from rugo.parquet import read_parquet

rugo_native.reset_telemetry()

for morsel in read_parquet("testdata/planets/planets.parquet", columns=["id", "name"]):
    pass

# Process-wide: decode timings per type, and row-group/column/page counts
print(rugo_native.get_telemetry())
```

---

## JSONL

The readers return a context manager that yields one Morsel of the projected, filtered result.

### Infer schema

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.jsonl import read_metadata

# Inline bytes — no file needed
data = (
    b'{"id": 1, "name": "Alice", "score": 9.5, "active": true}\n'
    b'{"id": 2, "name": "Bob",   "score": 8.1, "active": false}\n'
    b'{"id": 3, "name": "Carol", "score": 7.7, "active": true}\n'
)

meta = read_metadata(data)
print(meta.num_rows)  # 3

# One dict per column: {"name": str, "type": str, "nullable": bool}
for col in meta.schema_columns:
    print(col["name"], col["type"], col["nullable"])
```

---

### Read all columns

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.jsonl import read_jsonl

data = (
    b'{"id": 1, "name": "Alice", "score": 9.5}\n'
    b'{"id": 2, "name": "Bob",   "score": 8.1}\n'
    b'{"id": 3, "name": "Carol", "score": 7.7}\n'
)

for morsel in read_jsonl(data):
    print(morsel.num_rows)      # 3
    print(morsel.column_names)  # [b"id", b"name", b"score"]
    for name in morsel.column_names:
        print(name, morsel.column(name).to_pylist())
```

---

### Column projection

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.jsonl import read_jsonl

data = (
    b'{"id": 1, "name": "Alice", "score": 9.5}\n'
    b'{"id": 2, "name": "Bob",   "score": 8.1}\n'
    b'{"id": 3, "name": "Carol", "score": 7.7}\n'
)

for morsel in read_jsonl(data, columns=["name", "score"]):
    for name in morsel.column_names:
        print(name, morsel.column(name).to_pylist())
```

---

### Predicate pushdown

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.jsonl import read_jsonl

data = b"".join(
    f'{{"id": {i}, "val": {i * 10}}}\n'.encode() for i in range(1, 2001)
)

for morsel in read_jsonl(data, predicates=[("id", "<", 1000)]):
    # Survivors only — rows where id < 1000
    print(morsel.num_rows)  # 999
```

---

### Projection + predicate combined

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.jsonl import read_jsonl

data = (
    b'{"id": 1, "name": "Alice", "score": 9.5}\n'
    b'{"id": 2, "name": "Bob",   "score": 8.1}\n'
    b'{"id": 3, "name": "Carol", "score": 7.7}\n'
    b'{"id": 4, "name": "Dave",  "score": 6.2}\n'
)

# The predicate column (score) need not appear in the projection
for morsel in read_jsonl(data, columns=["name"], predicates=[("score", ">", 8.0)]):
    print(morsel.column("name").to_pylist())  # ["Alice", "Bob"]
```

---

### Explicit schema

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.jsonl import read_jsonl

data = (
    b'{"id": 1, "name": "Alice"}\n'
    b'{"id": 2, "name": "Bob"}\n'
)

# Platform-canonical type names; a declared column is parsed strictly as that type
for morsel in read_jsonl(data, explicit_schema={"id": "INT32", "name": "VARCHAR"}):
    print(morsel.column("id").type, morsel.column("id").to_pylist())  # INT32 [1, 2]
```

---

### Read from a file path

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

import tempfile

from rugo.jsonl import read_jsonl

with tempfile.NamedTemporaryFile("wb", suffix=".jsonl", delete=False) as f:
    f.write(b"".join(f'{{"id": {i}, "name": "n{i}"}}\n'.encode() for i in range(1000)))

# Pass a str path instead of a bytes buffer
for morsel in read_jsonl(f.name, columns=["id", "name"], predicates=[("id", "<", 500)]):
    print(morsel.num_rows)  # 500

os.remove(f.name)
```

---

## CSV

### Basic read

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.csv import read_csv

data = (
    b"id,name,score\n"
    b"1,Alice,95\n"
    b"2,Bob,82\n"
    b"3,Carol,61\n"
    b"4,Dave,45\n"
)

for morsel in read_csv(data):
    print(morsel.num_rows)      # 4
    print(morsel.column_names)  # [b"id", b"name", b"score"]
    for name in morsel.column_names:
        print(name, morsel.column(name).to_pylist())
```

---

### Column projection

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.csv import read_csv

data = (
    b"id,name,score\n"
    b"1,Alice,95\n"
    b"2,Bob,82\n"
    b"3,Carol,61\n"
    b"4,Dave,45\n"
)

for morsel in read_csv(data, columns=["id", "score"]):
    for name in morsel.column_names:
        print(name, morsel.column(name).to_pylist())
```

---

### Predicate pushdown

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.csv import read_csv

data = (
    b"id,name,score\n"
    b"1,Alice,95\n"
    b"2,Bob,82\n"
    b"3,Carol,61\n"
    b"4,Dave,45\n"
)

for morsel in read_csv(data, predicates=[("score", ">", 60)]):
    # Survivors only — rows where score > 60
    print(morsel.num_rows)  # 3
```

---

### Projection + predicate combined

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.csv import read_csv

data = (
    b"id,name,score\n"
    b"1,Alice,95\n"
    b"2,Bob,82\n"
    b"3,Carol,61\n"
    b"4,Dave,45\n"
)

# The predicate column (score) need not appear in the projection
for morsel in read_csv(data, columns=["name"], predicates=[("score", ">", 60)]):
    print(morsel.column("name").to_pylist())  # ["Alice", "Bob", "Carol"]
```

---

### No header (headerless CSV)

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.csv import read_csv

data = (
    b"1,Alice,95\n"
    b"2,Bob,82\n"
    b"3,Carol,77\n"
)

# Columns are auto-named col_0, col_1, ...
for morsel in read_csv(data, has_header=False):
    print(morsel.column_names)  # [b"col_0", b"col_1", b"col_2"]
```

---

### TSV

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.csv import read_csv

data = (
    b"id\tname\tscore\n"
    b"1\tAlice\t95\n"
    b"2\tBob\t82\n"
)

for morsel in read_csv(data, delimiter="\t"):
    for name in morsel.column_names:
        print(name, morsel.column(name).to_pylist())
```

---

### Null handling

```python
import os, sys
sys.path.insert(1, os.path.join(sys.path[0], ".."))

from rugo.csv import read_csv

# Empty unquoted fields are null (to_pylist returns None)
data = (
    b"id,name,score\n"
    b"1,Alice,95\n"
    b"2,,82\n"
    b"3,Carol,\n"
)

for morsel in read_csv(data):
    for name in morsel.column_names:
        print(name, morsel.column(name).to_pylist())
# id    [1, 2, 3]
# name  ["Alice", None, "Carol"]
# score [95, 82, None]
```
