# Low-level access with MDB

`MDB` provides a key-value interface on top of LevelDB. It can be used directly when the ORM is not needed.

```python
from plyvelmp import MDB
```

## Multiprocess example

The main process opens the database first. Each worker process creates and closes its own connection.

```python
import os
from multiprocessing import Process

from plyvelmp import MDB


DB_PATH = os.path.abspath("DB")


def worker(number):
    db = MDB(DB_PATH)
    try:
        key = f"worker.{number}"
        db.put(key, {"number": number})
        assert db.get(key) == {"number": number}
    finally:
        db.close()


if __name__ == "__main__":
    db = MDB(DB_PATH)  # The first connection starts the maintainer process
    try:
        processes = [
            Process(target=worker, args=(number,))
            for number in range(2)
        ]

        for process in processes:
            process.start()
        for process in processes:
            process.join()

        for key, value in db.iterator(prefix="worker."):
            print(key, value)
    finally:
        db.close()
```

An independent Python instance can also connect to the database if the maintainer process is already running.

## Basic operations

```python
db.put("user.1", {"name": "Alice"})
value = db.get("user.1")
db.delete("user.1")
```

| Method | Purpose |
|---|---|
| `put(key, value)` | Create or overwrite a value |
| `get(key)` | Retrieve a value; returns `None` for a missing key |
| `delete(key)` | Delete a key |
| `iterator(prefix=None, reverse=False, *, seek=None)` | Iterate over keys in lexicographical order |
| `write_batch()` | Create an atomic batch write |
| `close()` | Close the connection and release its slot |

Keys must always be strings.

Values are serialized with `repr()` and restored with `eval()`. Standard literal structures are the safest choice: strings, bytes, numbers, `None`, lists, tuples, dictionaries, and sets. Standard representations of `Decimal` and `datetime` are also supported. A custom object is suitable only if its representation can be evaluated correctly in the context of the library modules.

Do not use this mechanism to process untrusted serialized content.

## Iterators

```python
for key, value in db.iterator(prefix="user.", reverse=False):
    print(key, value)
```

The iterator returns `(key, value)` pairs. The specified `prefix` is removed from the returned key: for the stored key `user.1`, the example above returns the key `1`.

The `seek` parameter specifies the starting position and is also the part of the key **after the prefix**, not the full key.

Explicitly close the generator when exiting early:

```python
iterator = db.iterator(prefix="user.")
try:
    for key, value in iterator:
        print(key, value)
        break
finally:
    iterator.close()
```

Nested iterators cannot be active simultaneously on the same connection. For independent long-running traversals, use sequential processing or separate connections.

## Atomic batch writes

```python
with db.write_batch() as batch:
    batch.put("user.1", {"name": "Alice"})
    batch.put("user.2", {"name": "Bob"})
    batch.delete("user.3")
```

All operations in the batch are performed as a single transaction. If an exception occurs inside the block, the changes are rolled back.

Inside the context, use `batch.put()` and `batch.delete()`. Creating a `db.iterator()` on the same connection is also allowed: this is the standard way to delete multiple keys by prefix.

```python
prefix = "user."
with db.write_batch() as batch:
    for key, _ in db.iterator(prefix=prefix):
        batch.delete(prefix + key)  # The iterator returns the key without prefix
```

Reverse nesting is not allowed: do not create a `write_batch()` while an iterator is active on the same connection. Do not call `db.get()`, `db.put()`, or any other operations through the same connection, except for the iterator described above, until the batch is complete. Nested batches on the same connection are not supported.

## Configuration

Settings must be specified before the first connection:

```python
from plyvelmp import MDB

MDB.SALT = "MyApplication"
MDB.BLOCK_SIZE = 64 * 1024
MDB.MAX_PROCESSES = 16
```

- `SALT` — an additional component of the shared memory name. It usually does not need to be changed.
- `BLOCK_SIZE` — the LevelDB block size and, at the same time, the limit for a serialized request or response. The default is 16 KiB. Protocol metadata is included in this representation, so leave some headroom.
- `MAX_PROCESSES` — the number of simultaneous connection slots; the default is 24. This counts connections, not just processes: two `MDB` objects in one process occupy two slots.

Non-standard settings must be identical in all processes. A convenient approach is to place them in a shared module imported by the main and worker processes before connections are created.

## Reliable shutdown rules

- Call `close()` for every connection.
- Wait for worker processes to finish, and close their connections inside the worker processes themselves.
- Do not rely solely on `__del__()` and automatic garbage collection.
- Do not open the same LevelDB directory directly through `plyvel` from another process: only the maintainer process works with the database exclusively.
