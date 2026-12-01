# plyvelmp

`plyvelmp` is a library for accessing a single LevelDB database from multiple processes and independent Python instances. It also provides a small ORM with models, tables, and search indexes.

> **For LLMs and coding agents:** use the standalone [prompt.md](https://raw.githubusercontent.com/longnetwork/plyvelmp/main/docs/en/prompt.md). It contains the context required to work with the library and does not depend on the rest of the documentation.

## Key features

- one maintainer process opens LevelDB exclusively;
- other processes access it through shared memory;
- thread-safe `get`, `put`, and `delete` operations, iterators, and atomic batch writes;
- an ORM with automatic identifiers, indexes, queries, and pagination;
- a fast single-process ORM variant without a maintainer process.

## Installation

Python 3.11 or newer is required.

```bash
pip install --force-reinstall git+https://github.com/longnetwork/plyvelmp.git
```

## Quick start with the ORM

```python
import os

from plyvelmp import MDBModel, MDBOrm


DB_PATH = os.path.abspath("DB")


class User(MDBModel):
    uid: int | str
    role: str = "user"

    ikeys = [
        lambda m: f"uid={m.uid}",
        lambda m: f"role={m.role}",
    ]


if __name__ == "__main__":
    db = MDBOrm(DB_PATH)
    try:
        user = User(uid=1)
        db.insert(user)  # The id is assigned automatically

        loaded = db.getrow(User, user.id)
        assert loaded is not None

        loaded.role = "admin"
        db.update(loaded)  # Indexes are recalculated automatically

        selected = db.select(User, ckeys="uid=1")
        print(selected)

        db.remove(loaded)
    finally:
        db.close()
```

The model class name is used as the table name. In this example, data is stored in the `User` table.

## What matters when using multiple processes

1. On the initial startup, the main process must create a connection **before starting worker processes**.
2. Each process creates its own connection to the same database. Do not pass a single connection object between processes.
3. Each connection occupies a separate slot and must be closed with `close()`, preferably in `finally`.
4. Use the same absolute database path and the same settings in all processes.
5. Place executable script code under `if __name__ == "__main__":` so that it also works correctly with `spawn`.

The maintainer process keeps running while at least one connection is open. After all connections are closed, it exits and releases the shared memory.

## Sections

- [ORM: models, indexes, and CRUD](orm.md) — the recommended way to work with the library.
- [Low-level MDB](mdb.md) — keys, values, iterators, and batch writes without the ORM.
- [Prompt for coding agents](https://raw.githubusercontent.com/longnetwork/plyvelmp/main/docs/en/prompt.md) — standalone instructions for using the API correctly.
