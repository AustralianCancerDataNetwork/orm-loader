from __future__ import annotations

from typing import TYPE_CHECKING, cast

import pytest
import sqlalchemy as sa
import sqlalchemy.orm as so
from oa_configurator import (
    CDMDatabaseConfig,
    ConnectionConfig,
    ResolvedCDMDatabase,
    Resolver,
    StackConfig,
)
from sqlalchemy.dialects import sqlite as sqlite_dialect
from sqlalchemy.exc import IntegrityError

from orm_loader.backends import Dialect, SQLiteBackend
from orm_loader.mappers import MaterializedViewBackend
from tests.models import ComputedColumnTable, ReferencingChildTable, SimpleTable

if TYPE_CHECKING:
    from orm_loader.tables.typing import FileTableProtocol

_TARGET_TABLE = ComputedColumnTable.__tablename__
_STAGING_TABLE = f"_staging_{_TARGET_TABLE}"


class _FakeSession:
    def __init__(self, *scalar_results: int | str) -> None:
        self.statements: list[str] = []
        self.scalar_results = list(scalar_results) or [1]

    def commit(self) -> None:
        self.statements.append("COMMIT")

    def execute(self, statement, **kwargs):
        if hasattr(statement, "compile"):
            sql = str(statement.compile(dialect=sqlite_dialect.dialect())).strip()
        else:
            sql = str(statement)
        self.statements.append(sql)

        class _Result:
            def __init__(self, value):
                self._value = value

            def scalar(self):
                return self._value

        return _Result(
            self.scalar_results.pop(0) if len(self.scalar_results) > 1 else self.scalar_results[0]
        )


_ComputedTableCls = cast("type[FileTableProtocol]", ComputedColumnTable)


def _sess(s: _FakeSession) -> so.Session:
    return cast(so.Session, s)


def test_sqlite_backend_identity_and_capabilities():
    backend = SQLiteBackend()

    assert backend.name == "sqlite"
    assert backend.dialect == Dialect.SQLITE
    assert backend.supports_replace_with_kept_indexes is True
    assert backend.resolve_index_strategy("auto") == "keep"


@pytest.mark.parametrize("merge_batch_size", [0, -1])
@pytest.mark.parametrize("merge_strategy", ["replace", "upsert", "insert"])
def test_sqlite_backend_rejects_non_positive_merge_batch_size(merge_batch_size, merge_strategy):
    backend = SQLiteBackend()
    sqlite_session = _sess(_FakeSession())
    merge = getattr(backend, f"merge_{merge_strategy}")
    args = [_ComputedTableCls, sqlite_session]
    if merge_strategy in {"replace", "upsert"}:
        args.append(["id"])
    args.append(sa.Table("staging", sa.MetaData()))

    with pytest.raises(ValueError, match="merge_batch_size must be a positive integer or None"):
        merge(*args, merge_batch_size=merge_batch_size)


@pytest.mark.sqlite
def test_sqlite_backend_create_staging_table(sqlite_session, sqlite_engine):
    backend = SQLiteBackend()

    backend.create_staging_table(_ComputedTableCls, sqlite_session)
    inspector = sa.inspect(sqlite_engine)
    assert inspector.has_table(_STAGING_TABLE) is True
    cols = inspector.get_columns(_STAGING_TABLE)
    assert [c["name"] for c in cols] == ["id", "name"]
    target = {c.name: c.nullable for c in ComputedColumnTable.__table__.columns}
    assert {c["name"]: c["nullable"] for c in cols} == {
        name: target[name] for name in ("id", "name")
    }


def test_sqlite_backend_has_no_materialized_views():
    assert not isinstance(SQLiteBackend(), MaterializedViewBackend)


@pytest.fixture
def pooled_engine(tmp_path):
    """A file database engine whose pool holds two idle connections."""
    resolved = Resolver(
        StackConfig.for_session(
            connections={
                "primary": ConnectionConfig(
                    dialect=Dialect.SQLITE, database_name=str(tmp_path / "pooled.db")
                )
            },
            databases={"test_cdm": CDMDatabaseConfig(connection="primary")},
        )
    ).resolve_database("test_cdm")
    assert isinstance(resolved, ResolvedCDMDatabase)
    engine, _ = resolved.create_engines()
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
        connection.exec_driver_sql(
            "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent (id))"
        )
    first, second = engine.connect(), engine.connect()
    first.close()
    second.close()
    yield engine
    engine.dispose()


def _pooled_foreign_keys(engine: sa.Engine, *, set_to: int | None = None) -> list[int]:
    """Return ``PRAGMA foreign_keys`` of every idle pooled connection, after setting it if asked."""
    pool = cast("sa.pool.QueuePool", engine.pool)
    held = [engine.raw_connection() for _ in range(pool.checkedin())]
    states = []
    for connection in held:
        cursor = connection.cursor()
        if set_to is not None:
            cursor.execute(f"PRAGMA foreign_keys = {set_to}")
        cursor.execute("PRAGMA foreign_keys")
        row = cursor.fetchone()
        assert row is not None
        states.append(row[0])
    for connection in held:
        connection.close()
    return states


@pytest.mark.sqlite
def test_relaxed_foreign_keys_return_every_pooled_connection_enforcing(pooled_engine):
    assert _pooled_foreign_keys(pooled_engine) == [1, 1]

    with so.Session(pooled_engine) as session, SQLiteBackend().relaxed_foreign_keys(session):
        session.execute(sa.text("INSERT INTO child VALUES (1, 99)"))

    assert _pooled_foreign_keys(pooled_engine) == [1, 1]


@pytest.mark.sqlite
def test_relaxed_foreign_keys_stay_relaxed_after_a_commit_in_the_block(pooled_engine):
    with so.Session(pooled_engine) as session, SQLiteBackend().relaxed_foreign_keys(session):
        session.execute(sa.text("INSERT INTO child VALUES (1, 99)"))
        session.commit()
        session.execute(sa.text("INSERT INTO child VALUES (2, 98)"))

    with so.Session(pooled_engine) as session:
        assert session.execute(sa.text("SELECT count(*) FROM child")).scalar_one() == 2
        with pytest.raises(IntegrityError):
            session.execute(sa.text("INSERT INTO child VALUES (3, 97)"))


@pytest.mark.sqlite
def test_relaxed_foreign_keys_leave_unenforcing_connections_unenforcing(pooled_engine):
    assert _pooled_foreign_keys(pooled_engine, set_to=0) == [0, 0]

    with so.Session(pooled_engine) as session, SQLiteBackend().relaxed_foreign_keys(session):
        session.execute(sa.text("INSERT INTO child VALUES (1, 99)"))

    assert _pooled_foreign_keys(pooled_engine) == [0, 0]


@pytest.mark.sqlite
def test_relaxed_foreign_keys_raise_when_the_pragma_cannot_take_effect(pooled_engine):
    with pooled_engine.connect() as connection:
        connection.exec_driver_sql("INSERT INTO parent VALUES (1)")
        session = so.Session(bind=connection)

        with (
            pytest.raises(RuntimeError, match="ignored PRAGMA foreign_keys = OFF"),
            SQLiteBackend().relaxed_foreign_keys(session),
        ):
            pass

    assert _pooled_foreign_keys(pooled_engine) == [1, 1]


@pytest.mark.sqlite
def test_relaxed_foreign_keys_restores_enforcement_after_writes_in_the_block(sqlite_session):
    with SQLiteBackend().relaxed_foreign_keys(sqlite_session):
        sqlite_session.add(SimpleTable(id=1, name="written"))
        sqlite_session.flush()

    assert _foreign_keys(sqlite_session) == 1
    assert sqlite_session.get(SimpleTable, 1) is not None


@pytest.mark.sqlite
def test_relaxed_foreign_keys_rolls_back_an_interrupted_block(sqlite_session):
    sqlite_session.add(SimpleTable(id=1, name="kept"))
    sqlite_session.commit()

    with pytest.raises(KeyboardInterrupt), SQLiteBackend().relaxed_foreign_keys(sqlite_session):
        sqlite_session.execute(sa.delete(SimpleTable))
        raise KeyboardInterrupt

    assert _foreign_keys(sqlite_session) == 1
    assert sqlite_session.get(SimpleTable, 1) is not None


@pytest.mark.sqlite
def test_relaxed_foreign_keys_restores_enforcement_when_the_final_commit_fails(sqlite_session):
    sqlite_session.add(SimpleTable(id=1, name="first"))
    sqlite_session.commit()
    sqlite_session.expunge_all()

    with (
        pytest.raises(IntegrityError),
        SQLiteBackend().relaxed_foreign_keys(sqlite_session),
    ):
        sqlite_session.add(SimpleTable(id=1, name="duplicate"))

    assert _foreign_keys(sqlite_session) == 1
    assert sqlite_session.get(SimpleTable, 1).name == "first"


@pytest.mark.sqlite
def test_relaxed_foreign_keys_on_sqlite_logs_the_toggling(sqlite_session, caplog):
    with (
        caplog.at_level("INFO", logger="orm_loader.backends.sqlite"),
        SQLiteBackend().relaxed_foreign_keys(sqlite_session),
    ):
        pass

    assert "Foreign key checks disabled" in caplog.text
    assert "Foreign key checks restored" in caplog.text


def _foreign_keys(session: so.Session) -> int:
    return session.execute(sa.text("PRAGMA foreign_keys")).scalar_one()


@pytest.mark.sqlite
def test_a_load_relaxes_enforced_foreign_keys_and_restores_them(sqlite_session, tmp_path):
    path = tmp_path / "referencing_child_table.csv"
    path.write_text("id,parent_id\n1,1\n")
    child = cast("type[FileTableProtocol]", ReferencingChildTable)

    assert child.load_file(sqlite_session, path, staging_schema_tag=None) == 1

    assert _foreign_keys(sqlite_session) == 1


@pytest.mark.sqlite
@pytest.mark.parametrize("flush", [True, False])
def test_a_load_on_a_session_with_pending_writes_commits_them(sqlite_session, tmp_path, flush):
    sqlite_session.add(SimpleTable(id=1, name="pending"))
    if flush:
        sqlite_session.flush()
    path = tmp_path / f"{SimpleTable.__tablename__}.csv"
    path.write_text("id,name\n2,a\n")
    simple = cast("type[FileTableProtocol]", SimpleTable)

    assert simple.load_file(sqlite_session, path, staging_schema_tag=None) == 1

    assert {row.id for row in sqlite_session.scalars(sa.select(SimpleTable))} == {1, 2}
    assert _foreign_keys(sqlite_session) == 1
