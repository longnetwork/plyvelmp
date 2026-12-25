# Context for LLMs: the plyvelmp library

You are working with the Python library `plyvelmp`. Use the rules below when creating and modifying code. Do not invent additional methods or replace its mechanisms with direct multiprocess LevelDB access.

## Purpose and imports

The library allows multiple processes and independent Python instances to work with a single LevelDB database. One maintainer process opens the database exclusively, and clients exchange data with it through shared memory.

Main imports:

```python
from plyvelmp import MDB, MDBModel, MDBOrm, TableID
from plyvelmp import DBOrm
```

- `MDB` — the low-level key-value interface.
- `MDBOrm` — the recommended multiprocess ORM.
- `MDBModel` — the base model class, which inherits from `dict`.
- `TableID` — a field annotation whose value is converted to a `LexoInt` identifier.
- `DBOrm` — a fast ORM for a single process only, without a maintainer process.

Python 3.11 or newer is required.

## Multiprocess connection lifecycle

Follow these rules whether using `MDB` or `MDBOrm`:

1. On the initial startup, the main process creates a connection before starting worker processes.
2. Each worker process creates its own connection to the same path.
3. Do not pass a single connection object between processes.
4. Each connection object occupies a separate slot. Multiple objects in one process occupy multiple slots.
5. Close every connection with `close()`, preferably in `finally`.
6. Use the same absolute path in all processes.
7. Protect executable script code with `if __name__ == "__main__":`, and declare worker functions at module level to support `spawn`.
8. Do not open the same LevelDB directory directly through `plyvel` or `DBOrm` while the multiprocess variant is using it.

Typical structure:

```python
import os
from multiprocessing import Process

from plyvelmp import MDBOrm


DB_PATH = os.path.abspath("DB")


def worker():
    db = MDBOrm(DB_PATH)
    try:
        # Worker process logic
        pass
    finally:
        db.close()


if __name__ == "__main__":
    db = MDBOrm(DB_PATH)
    try:
        process = Process(target=worker)
        process.start()
        process.join()
    finally:
        db.close()
```

Settings must be specified before the first connection:

```python
MDBOrm.SALT = "MyApplication"
MDBOrm.BLOCK_SIZE = 64 * 1024
MDBOrm.MAX_PROCESSES = 8
```

By default, `BLOCK_SIZE` is 16 KiB and `MAX_PROCESSES` is 24. Non-standard `SALT`, `BLOCK_SIZE`, and `MAX_PROCESSES` values must be identical in all processes. Place them in a shared imported module. Serialized requests and responses, including metadata, must fit within `BLOCK_SIZE`.

## Declaring models

```python
from plyvelmp import MDBModel


class User(MDBModel):
    uid: int | str
    role: str = "user"
    info: dict = {}

    ikeys = [
        lambda m: f"uid={m.uid}",
        lambda m: f"role={m.role}",
    ]
```

Model rules:

- The class name is the table name. In this example, it is `User`.
- An annotated field without a default value is required: `User()` without `uid` raises `TypeError`.
- Ordinary annotations do not perform full type validation.
- Default values are applied when the object is created; mutable values are shallow-copied with `copy()`.
- The base model already contains `id = None` and a calculated `timestamp` equal to `time()` when the object is created.
- `timestamp` is not automatically changed on update.
- A model supports both attribute and dictionary-key access: `user.uid` and `user["uid"]`.
- Do not override `__repr__()`: it is used for serialization. Overriding `__str__()` is allowed.
- Do not pass `ikeys` in instance data or change it dynamically.
- By default, `==` compares declared data while excluding `id` and `timestamp`.

`TableID` is used for references to identifiers of other records:

```python
class Session(MDBModel):
    sessid: str
    account_id: TableID

    ikeys = [
        lambda m: f"sessid={m.sessid}",
    ]
```

## Indexes

The `items` index is automatically added to all records. Other indexes are defined through `ikeys`.

Use simple single-line lambda expressions directly in the `ikeys` list. Their source code is stored in the database and later evaluated with `eval()` during updates. A lambda should depend on model fields and standard operations; external user-defined names may be unavailable during subsequent evaluation.

For the `User` model in the example, with `uid=42` and `role="admin"`, the keys are:

```text
items
uid=42
role=admin
```

These calculated strings, not lambdas or condition dictionaries, are passed to `select(ckeys=...)`. The strings must exactly match the results of the index lambdas. For `mode="inter"`, pass the index key expected to contain fewer records first in `ckeys` — this speeds up intersection.

Renaming a class changes the table. Changing `ikeys`, the index key format, or required fields does not migrate old data automatically. Such changes require migration or reindexing before regular code accesses the data.

Descendants of `MDBModel` can override `cast_set()` and `cast_get()` to transform data when writing and reading:

```python
class Entity(MDBModel):
    entity: "hex" = None

    @staticmethod
    def cast_set(value, annotation):
        if annotation == "hex" and isinstance(value, TLObject):
            return dumps_tl(value)
        return value

    @staticmethod
    def cast_get(value, annotation):
        if annotation == "hex" and isinstance(value, str):
            return loads_tl(value)
        return value
```

## CRUD with MDBOrm

```python
user = User(uid=42)
db.insert(user)

loaded = db.getrow(User, user.id)
if loaded is not None:
    loaded.role = "admin"
    db.update(loaded)

admins = db.select(User, ckeys="role=admin")

if loaded is not None:
    db.remove(loaded)
```

Operation semantics:

- `insert(model)` automatically assigns a new `id` and overwrites any previously specified `id`.
- `insert()` also adds the internal `ckeys` field; do not edit it manually.
- `getrow(Model, table_id)` returns a new model or `None`.
- `update(model)` requires the `id` of an existing record, preserves that `id`, and recalculates indexes.
- Updating a nonexistent record raises `LookupError`.
- Changing an object without `update()` does not save it.
- `remove(model)` deletes the record and its indexes; in practice, a valid `id` is required.
- Insertion, update, and deletion of a record together with its indexes are performed transactionally.

`str(model.id)` returns 16 digits with leading zeros. Use `int(model.id)` when arithmetic is needed.

## Queries

```python
# All records, largest ids first
all_users = db.select(User)

# Forward order
all_users = db.select(User, reverse=False)

# One index
admins = db.select(User, ckeys="role=admin")

# Condition intersection, the default mode
result = db.select(
    User,
    ckeys=["uid=42", "role=admin"],
    mode="inter",
)

# Condition union without duplicates
result = db.select(
    User,
    ckeys=["role=admin", "role=operator"],
    mode="union",
)

# Result limit
page = db.select(User, reverse=False, limit=100)
```

The defaults are `reverse=True`, `mode="inter"`, and `ckeys="items"`. `select()` returns a list of new model objects.

Additional methods:

```python
count = db.length(User)    # Current number of records
revision = db.wcount(User) # Table modification counter
```

## Pagination

`seek` is the identifier of the starting position, not an offset. On an exact match, the corresponding record is included.

For `reverse=False`, the next page starts with the last `id + 1`:

```python
next_page = db.select(
    User,
    reverse=False,
    seek=int(page[-1].id) + 1,
    limit=100,
)
```

For `reverse=True`, use the last `id - 1` if the result is non-negative:

```python
next_page = db.select(
    User,
    reverse=True,
    seek=int(page[-1].id) - 1,
    limit=100,
)
```

Before calculating these values, check that the page is not empty. Keep the same `ckeys`, `mode`, `reverse`, and `limit` between pages.

## Low-level MDB

```python
db.put("user.1", {"name": "Alice"})
value = db.get("user.1")  # None if the key does not exist
db.delete("user.1")
```

Keys must be strings. Values are serialized with `repr()` and restored with `eval()`. Use standard literal data structures; do not deserialize untrusted content.

Iterator:

```python
iterator = db.iterator(prefix="user.", reverse=False, seek=None)
try:
    for key, value in iterator:
        print(key, value)
finally:
    iterator.close()
```

Here, `seek` is a keyword-only argument. The iterator returns `(key, value)` and removes `prefix` from the returned key. `seek` is specified as the part of the key after the prefix. An explicit `close()` is safe after a full traversal and is required after an early exit to release resources promptly. Do not create nested iterators on the same connection.

Atomic batch:

```python
with db.write_batch() as batch:
    batch.put("user.1", {"name": "Alice"})
    batch.delete("user.2")
```

The batch is rolled back on an exception. Inside the context, use `batch.put()` and `batch.delete()`. Creating a `db.iterator()` on the same connection is also allowed: this is the standard way to delete multiple keys by prefix.

```python
prefix = "user."
with db.write_batch() as batch:
    for key, _ in db.iterator(prefix=prefix):
        batch.delete(prefix + key)  # The iterator returns the key without prefix
```

Reverse nesting is not optimal. Do not create nested batches.

## DBOrm

`DBOrm` has the same ORM interface but is intended for a single process only:

```python
from plyvelmp import DBOrm

db = DBOrm("DB")
```

Do not use it as a replacement for `MDBOrm` in multiprocess code.

## Checklist when modifying existing code

- Preserve model class names unless a table migration is being performed.
- Do not change index lambdas or the `ckeys` format without reindexing and updating queries.
- Do not add required fields to an old model without a default value or migration.
- Do not call `update()` with an object that has no valid `id`.
- Do not use `insert()` to update an existing record: it creates a new record.
- Do not confuse `ckeys` strings with lambdas from `ikeys`.
- Do not rely on automatic persistence of model changes.
- Remember `close()` in all processes, and do not leave iterators open.
- Do not exceed `BLOCK_SIZE` with large records and responses.
- Do not write manually to internal ORM keys through low-level `put()`.
