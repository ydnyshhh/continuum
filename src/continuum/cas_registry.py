"""Single-writer local catalog for the file CAS and its reference graph."""

import sqlite3
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from .artifacts import check_directory
from .core.errors import ArtifactIntegrityError, ArtifactWriteError
from .local_sqlite import private_sqlite_file

ObjectKind = Literal["blob", "manifest"]
_LOCK_TIMEOUT = 10.0

_TABLES = (
    """
    CREATE TABLE IF NOT EXISTS objects (
        kind TEXT NOT NULL CHECK (kind IN ('blob', 'manifest')),
        digest TEXT NOT NULL,
        size INTEGER NOT NULL CHECK (size >= 0),
        schema_name TEXT NOT NULL,
        created_ns INTEGER NOT NULL,
        PRIMARY KEY (kind, digest)
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS edges (
        parent_kind TEXT NOT NULL,
        parent_digest TEXT NOT NULL,
        child_kind TEXT NOT NULL,
        child_digest TEXT NOT NULL,
        PRIMARY KEY (parent_kind, parent_digest, child_kind, child_digest),
        FOREIGN KEY (parent_kind, parent_digest) REFERENCES objects(kind, digest),
        FOREIGN KEY (child_kind, child_digest) REFERENCES objects(kind, digest)
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS roots (
        name TEXT NOT NULL,
        kind TEXT NOT NULL,
        digest TEXT NOT NULL,
        PRIMARY KEY (name, kind, digest),
        FOREIGN KEY (kind, digest) REFERENCES objects(kind, digest)
    ) STRICT
    """,
)


@dataclass(frozen=True, slots=True)
class Object:
    kind: ObjectKind
    digest: str
    size: int
    schema_name: str

    @property
    def key(self) -> tuple[ObjectKind, str]:
        return self.kind, self.digest


def _check_wal(connection: sqlite3.Connection, initialize: bool) -> None:
    # The initial journal-mode switch can return SQLITE_BUSY immediately when
    # another process opens the database in DELETE mode during initialization.
    deadline = time.monotonic() + _LOCK_TIMEOUT
    while True:
        try:
            (mode,) = cast(tuple[str], connection.execute("PRAGMA journal_mode").fetchone())
            if mode != "wal" and initialize:
                (mode,) = cast(tuple[str], connection.execute("PRAGMA journal_mode=WAL").fetchone())
            if mode != "wal":
                raise ArtifactWriteError("local CAS requires SQLite WAL support")
            return
        except sqlite3.OperationalError as error:
            code = error.sqlite_errorcode & 0xFF
            if (
                code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                or time.monotonic() >= deadline
            ):
                raise
            time.sleep(0.025)


class Catalog:
    def __init__(self, root: Path) -> None:
        self.path = root / "registry.sqlite3"

    @contextmanager
    def transaction(self, *, initialize: bool = False) -> Iterator[sqlite3.Connection]:
        """Serialize publication, physical reads, and collection across processes."""
        try:
            check_directory(self.path.parent, create=initialize)
            for suffix in ("", "-wal", "-shm", "-journal"):
                path = self.path.with_name(self.path.name + suffix)
                if not private_sqlite_file(path) and not suffix and not initialize:
                    raise ArtifactIntegrityError("CAS registry is missing")

            # URI mode prevents a read from silently bootstrapping an empty catalog.
            mode = "rwc" if initialize else "rw"
            connection = sqlite3.connect(
                f"{self.path.as_uri()}?mode={mode}",
                uri=True,
                timeout=_LOCK_TIMEOUT,
                isolation_level=None,
            )
        except (OSError, sqlite3.Error) as error:
            raise ArtifactWriteError("could not open the local CAS registry") from error
        try:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA synchronous = FULL")
            _check_wal(connection, initialize)
            # Avoid concurrent WAL checkpoint and reset on bundled SQLite builds
            # affected by the WAL-reset bug. Last close checkpoints exclusively.
            connection.execute("PRAGMA wal_autocheckpoint = 0")
            connection.execute("BEGIN IMMEDIATE")
            (version,) = cast(tuple[int], connection.execute("PRAGMA user_version").fetchone())
            if version == 0 and initialize:
                for sql in _TABLES:
                    connection.execute(sql)
                connection.execute("PRAGMA user_version = 1")
                connection.commit()
                connection.execute("BEGIN IMMEDIATE")
            elif version != 1:
                raise ArtifactIntegrityError("unsupported CAS registry version")
            yield connection
            connection.commit()
        except sqlite3.IntegrityError as error:
            raise ArtifactIntegrityError("CAS graph constraint failed") from error
        except sqlite3.Error as error:
            raise ArtifactWriteError("local CAS registry transaction failed") from error
        finally:
            # Closing rolls back an unfinished transaction, including cancellation.
            connection.close()


def register(
    connection: sqlite3.Connection, item: Object, children: tuple[Object, ...] = ()
) -> None:
    for child in children:
        require(connection, child)
    prior = lookup(connection, item.key)
    if prior is None:
        connection.execute(
            "INSERT INTO objects VALUES (?, ?, ?, ?, ?)",
            (*item.key, item.size, item.schema_name, time.time_ns()),
        )
        connection.executemany(
            "INSERT INTO edges VALUES (?, ?, ?, ?)",
            ((*item.key, *key) for key in sorted({child.key for child in children})),
        )
    else:
        require(connection, item, children)
        connection.execute(
            "UPDATE objects SET created_ns=? WHERE kind=? AND digest=?",
            (time.time_ns(), *item.key),
        )


def lookup(connection: sqlite3.Connection, key: tuple[ObjectKind, str]) -> Object | None:
    row = cast(
        tuple[int, str] | None,
        connection.execute(
            "SELECT size, schema_name FROM objects WHERE kind=? AND digest=?", key
        ).fetchone(),
    )
    return Object(*key, *row) if row is not None else None


def require(
    connection: sqlite3.Connection, item: Object, children: tuple[Object, ...] | None = None
) -> None:
    if lookup(connection, item.key) != item:
        raise ArtifactIntegrityError("CAS object is missing from the reference graph or disagrees")
    if children is None:
        return
    rows = cast(
        list[tuple[ObjectKind, str]],
        connection.execute(
            "SELECT child_kind, child_digest FROM edges WHERE parent_kind=? AND parent_digest=?",
            item.key,
        ).fetchall(),
    )
    if set(rows) != {child.key for child in children}:
        raise ArtifactIntegrityError("CAS graph edges disagree with the manifest")


def add_root(connection: sqlite3.Connection, name: str, item: Object) -> None:
    connection.execute("INSERT OR IGNORE INTO roots VALUES (?, ?, ?)", (name, *item.key))


def roots(connection: sqlite3.Connection) -> tuple[str, ...]:
    rows = cast(
        list[tuple[str]],
        connection.execute("SELECT DISTINCT name FROM roots ORDER BY name").fetchall(),
    )
    return tuple(name for (name,) in rows)


def protected_objects(connection: sqlite3.Connection) -> tuple[Object, ...]:
    if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise ArtifactIntegrityError("CAS registry has dangling references")
    rows = cast(
        list[tuple[ObjectKind, str, int, str]],
        connection.execute(
            """
            SELECT DISTINCT objects.kind, objects.digest, size, schema_name FROM objects
            JOIN roots ON roots.kind = objects.kind AND roots.digest = objects.digest
            ORDER BY objects.kind, objects.digest
            """
        ).fetchall(),
    )
    return tuple(Object(*row) for row in rows)


def collectable(connection: sqlite3.Connection, cutoff: int) -> tuple[Object, ...]:
    # Young detached objects and their descendants share the grace period.
    rows = cast(
        list[tuple[ObjectKind, str, int, str]],
        connection.execute(
            """
            WITH RECURSIVE live(kind, digest) AS (
                SELECT kind, digest FROM roots
                UNION
                SELECT kind, digest FROM objects WHERE created_ns > ?
                UNION
                SELECT edges.child_kind, edges.child_digest FROM edges
                JOIN live ON edges.parent_kind = live.kind AND edges.parent_digest = live.digest
            )
            SELECT objects.kind, objects.digest, size, schema_name FROM objects
            WHERE NOT EXISTS (
                SELECT 1 FROM live WHERE live.kind = objects.kind AND live.digest = objects.digest
            )
            ORDER BY objects.kind, objects.digest
            """,
            (cutoff,),
        ).fetchall(),
    )
    return tuple(Object(*row) for row in rows)


def forget(connection: sqlite3.Connection, items: tuple[Object, ...]) -> None:
    connection.executemany(
        "DELETE FROM edges WHERE parent_kind=? AND parent_digest=?", (item.key for item in items)
    )
    connection.executemany(
        "DELETE FROM objects WHERE kind=? AND digest=?", (item.key for item in items)
    )
