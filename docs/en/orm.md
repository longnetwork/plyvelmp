# ORM: models, tables, and indexes

The main library interface is `MDBOrm`. It combines multiprocess access through `MDB` with operations on models.

```python
from plyvelmp import MDBModel, MDBOrm, TableID
```

For single-process applications, the faster `DBOrm` is available. It works without shared memory or a maintainer process.

## Declaring a model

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

A model inherits from `dict`, so both access styles are supported:

```python
user = User(uid=42)
print(user.uid)
print(user["uid"])

user.role = "admin"
user["info"] = {"language": "en"}
```

### Fields and default values

- An annotated field without a default value is required. For example, `User()` without `uid` raises `TypeError`.
- A default value is applied when the object is created.
- Mutable default values are copied with `copy()`, meaning shallow copying is used.
- Ordinary annotations such as `int | str` are metadata, not full runtime validation.
- The special `TableID` annotation and `MDBModel` subclasses perform value conversion.
- The `id` field is already declared in the base model. It does not need to be specified for insertion.
- By default, the `timestamp` field is populated with the result of `time()` when the object is created and is not automatically refreshed by `update()`.

Do not override `__repr__()`: the dictionary representation is used for serialization. You can override `__str__()` for custom display.

### Data transformations

Descendants of `MDBModel` can override the static methods `cast_set()` and `cast_get()` to transform values when writing to the dictionary and when reading from it:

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

Real-world examples of such transformations are provided in `../crawler/db/tables.py`: serialization of `TLObject` to a hex string and back, normalization of search queries, and so on.

## Indexes

The `ikeys` list describes search indexes. The `items` index is automatically added to all models and allows all records to be selected.

For each record in the example above, the following keys are calculated:

```text
items
uid=42
role=user
```

It is recommended to declare indexes only as simple single-line lambda expressions directly in `ikeys`. The lambda source code is stored in the database and evaluated later when the record is updated. Therefore, a lambda should primarily depend on model fields and standard operations, not on unavailable external names.

Already calculated strings, rather than lambda functions, are passed in `ckeys` when querying:

```python
users = db.select(User, ckeys="uid=42")
admins = db.select(User, ckeys="role=admin")
```

The query string must exactly match the result of the index lambda.

## Connection

```python
import os

from plyvelmp import MDBOrm


DB_PATH = os.path.abspath("DB")

db = MDBOrm(DB_PATH)
try:
    # Work with the database
    pass
finally:
    db.close()
```

`MDBOrm` follows the same rules as `MDB`:

- on the initial startup, the main process connects before worker processes start;
- each process uses its own connection;
- every connection is closed explicitly;
- the path and non-standard settings must match in all processes.

Settings must be specified before the first connection:

```python
MDBOrm.SALT = "MyApplication"
MDBOrm.BLOCK_SIZE = 64 * 1024
MDBOrm.MAX_PROCESSES = 8
```

`MAX_PROCESSES` must cover the number of simultaneous connections. The size of a serialized record, including metadata, must fit within `BLOCK_SIZE`; large values should be reduced, split, or this parameter should be increased before starting the database.

## Insertion

```python
user = User(uid=42)
db.insert(user)

print(user.id)
print(str(user.id))
```

`insert()`:

- uses the `User` class name as the table name;
- automatically assigns a new `id`, even if the object already had another `id`;
- calculates indexes;
- saves the record and its indexes in one transaction;
- adds the internal `ckeys` field to the object.

Do not modify `ckeys` manually.

When accessed through the field, the identifier is converted to `LexoInt`. Its string representation contains 16 digits with leading zeros, so the lexicographical order of keys matches their numeric order. Use `int(user.id)` for calculations.

## Retrieval by identifier

```python
loaded = db.getrow(User, user.id)
if loaded is None:
    print("Record not found")
```

`getrow()` accesses the record directly and does not use a search index.

## Updating

```python
loaded.role = "admin"
db.update(loaded)
```

`update()` requires a valid `id` for an existing record. The identifier is preserved, the data is merged with the stored record, and the old indexes are replaced with new ones.

If no record with the specified `id` exists, `LookupError` is raised. Changing an object without calling `update()` does not save it to the database.

## Deletion

```python
db.remove(loaded)
```

In practice, only a valid `id` is required for deletion. The record and all its indexes are deleted in one transaction. Repeated deletion of an already missing record requires no special handling.

## Queries

A full query using the `items` index:

```python
all_users = db.select(User)
```

By default, `reverse=True`, so records with larger identifiers are returned first. For forward order:

```python
all_users = db.select(User, reverse=False)
```

Querying by one index:

```python
admins = db.select(User, ckeys="role=admin")
```

Intersection of multiple conditions is the default mode. For optimization, pass the index key expected to contain fewer records first in `ckeys`:

```python
admins = db.select(
    User,
    ckeys=["uid=42", "role=admin"],
    mode="inter",
)
```

Union of conditions without duplicates:

```python
privileged = db.select(
    User,
    ckeys=["role=admin", "role=operator"],
    mode="union",
)
```

Limiting the number of records:

```python
page = db.select(User, reverse=False, limit=100)
```

`select()` always returns new model objects. Changing them does not affect the cache or database until `update()` is called.

## Pagination with seek

`seek` is the identifier of the starting position, not a numeric offset into the result. On an exact match, the record with that identifier is included in the query.

For forward order, the next page starts with the last received `id + 1`:

```python
page = db.select(User, reverse=False, limit=100)

if page:
    next_page = db.select(
        User,
        reverse=False,
        seek=int(page[-1].id) + 1,
        limit=100,
    )
```

For reverse order, use the last received `id - 1` if it is non-negative:

```python
page = db.select(User, reverse=True, limit=100)

if page and int(page[-1].id) > 0:
    next_page = db.select(
        User,
        reverse=True,
        seek=int(page[-1].id) - 1,
        limit=100,
    )
```

The same `ckeys` and `mode` must be passed when retrieving each page.

## Additional methods

```python
count = db.length(User)
revision = db.wcount(User)
```

- `length(Model)` — the current number of records in the table.
- `wcount(Model)` — the table modification counter; it increases on insertion, update, and deletion and is used by the ORM to control the query cache.

## Related identifiers and nested models

The `TableID` annotation automatically converts a non-`None` value to `LexoInt`:

```python
from plyvelmp import MDBModel, TableID


class Session(MDBModel):
    sessid: str
    account_id: TableID

    ikeys = [
        lambda m: f"sessid={m.sessid}",
    ]
```

If an `MDBModel` subclass is used as an annotation, a dictionary in that field is converted to an object of the specified model.

By default, comparing models with `==` ignores `id` and `timestamp` and compares the other declared fields. When overriding equality in a subclass, override `__eq__()`, `__ne__()`, and `__hash__()` consistently.

## Single-process DBOrm

```python
from plyvelmp import DBOrm

db = DBOrm("DB")
```

`DBOrm` provides the same ORM interface but opens LevelDB directly in the current process. It is suitable for a single process, including one with threads, and does not require shared-memory communication.

Do not use `DBOrm` for shared access from multiple processes, and do not use it to open the database directory while `MDBOrm` is running.

## Schema changes

The ORM does not perform migrations automatically.

- Renaming a class changes the table name.
- Changing `ikeys` does not rebuild indexes for already stored records.
- A new required field without a default value can make old records incompatible with the model constructor.
- Changing the index key format requires coordinated query changes and data reindexing.

Such changes must be accompanied by a migration performed before application code accesses the modified data.
