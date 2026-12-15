from __future__ import annotations

from typing import TYPE_CHECKING, cast

import pytest
import sqlalchemy as sa
import sqlalchemy.event as sae
import sqlalchemy.orm as so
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


def test_sqlite_backend_disable_fk_reads_sets_then_reads_back():
    backend = SQLiteBackend()
    sqlite_session = _FakeSession(1, 0)

    previous = backend.disable_fk_check(_sess(sqlite_session))

    assert previous == 1
    assert sqlite_session.statements == [
        "COMMIT",
        "PRAGMA foreign_keys",
        "PRAGMA foreign_keys = OFF",
        "PRAGMA foreign_keys",
    ]


def test_sqlite_backend_disable_fk_raises_when_the_pragma_is_ignored():
    backend = SQLiteBackend()

    with pytest.raises(RuntimeError, match="ignored PRAGMA foreign_keys = OFF"):
        backend.disable_fk_check(_sess(_FakeSession(1, 1)))


def test_sqlite_backend_restore_fk_raises_when_the_pragma_is_ignored():
    backend = SQLiteBackend()

    with pytest.raises(RuntimeError, match="ignored PRAGMA foreign_keys = ON"):
        backend.restore_fk_check(_sess(_FakeSession(0)), 1)


def test_sqlite_backend_restore_fk_normalises_int_and_emits():
    backend = SQLiteBackend()
    sqlite_session = _FakeSession(0, 1, 0)

    backend.restore_fk_check(_sess(sqlite_session), 1)
    backend.restore_fk_check(_sess(sqlite_session), 0)

    assert sqlite_session.statements == [
        "COMMIT",
        "PRAGMA foreign_keys = ON",
        "PRAGMA foreign_keys",
        "COMMIT",
        "PRAGMA foreign_keys = OFF",
        "PRAGMA foreign_keys",
    ]


def test_sqlite_backend_normalize_fk_check_state():
    normalize = SQLiteBackend._normalize_fk_check_state

    assert normalize(1) == "ON"
    assert normalize(0) == "OFF"
    assert normalize("1") == "ON"
    assert normalize("0") == "OFF"
    assert normalize("ON") == "ON"
    assert normalize("OFF") == "OFF"
    assert normalize("on") == "ON"
    assert normalize("off") == "OFF"

    try:
        normalize(2)
    except ValueError as exc:
        assert "Invalid SQLite foreign_keys state" in str(exc)
    else:
        raise AssertionError("Expected ValueError for out-of-range int")

    try:
        normalize("enabled")
    except ValueError as exc:
        assert "Invalid SQLite foreign_keys state" in str(exc)
    else:
        raise AssertionError("Expected ValueError for unrecognised string")


def test_sqlite_backend_has_no_materialized_views():
    assert not isinstance(SQLiteBackend(), MaterializedViewBackend)


def test_sqlite_backend_disable_fk_raises_when_pragma_returns_non_int():
    backend = SQLiteBackend()
    sqlite_session = _FakeSession("not_an_int")

    try:
        backend.disable_fk_check(_sess(sqlite_session))
    except RuntimeError as exc:
        assert "Expected SQLite FK state to be an int" in str(exc)
    else:
        raise AssertionError("Expected RuntimeError when PRAGMA returns a non-int")


def test_sqlite_backend_restore_fk_accepts_string_values():
    backend = SQLiteBackend()
    sqlite_session = _FakeSession(0, 1, 0)

    backend.restore_fk_check(_sess(sqlite_session), "ON")
    backend.restore_fk_check(_sess(sqlite_session), "OFF")

    assert sqlite_session.statements == [
        "COMMIT",
        "PRAGMA foreign_keys = ON",
        "PRAGMA foreign_keys",
        "COMMIT",
        "PRAGMA foreign_keys = OFF",
        "PRAGMA foreign_keys",
    ]


@pytest.mark.sqlite
def test_sqlite_backend_fk_toggle_round_trip(sqlite_session):
    backend = SQLiteBackend()

    sqlite_session.execute(sa.text("PRAGMA foreign_keys = ON"))
    assert sqlite_session.execute(sa.text("PRAGMA foreign_keys")).scalar() == 1

    previous = backend.disable_fk_check(sqlite_session)
    assert sqlite_session.execute(sa.text("PRAGMA foreign_keys")).scalar() == 0

    assert previous is not None
    backend.restore_fk_check(sqlite_session, previous)
    assert sqlite_session.execute(sa.text("PRAGMA foreign_keys")).scalar() == 1


@pytest.mark.sqlite
def test_relaxed_foreign_keys_restores_enforcement_after_writes_in_the_block(enforcing_session):
    with SQLiteBackend().relaxed_foreign_keys(enforcing_session):
        enforcing_session.add(SimpleTable(id=1, name="written"))
        enforcing_session.flush()

    assert _foreign_keys(enforcing_session) == 1
    assert enforcing_session.get(SimpleTable, 1) is not None


def test_relaxed_foreign_keys_rolls_back_an_interrupted_block(enforcing_session):
    enforcing_session.add(SimpleTable(id=1, name="kept"))
    enforcing_session.commit()

    with pytest.raises(KeyboardInterrupt), SQLiteBackend().relaxed_foreign_keys(enforcing_session):
        enforcing_session.execute(sa.delete(SimpleTable))
        raise KeyboardInterrupt

    assert _foreign_keys(enforcing_session) == 1
    assert enforcing_session.get(SimpleTable, 1) is not None


def test_relaxed_foreign_keys_restores_enforcement_when_the_final_commit_fails(enforcing_session):
    enforcing_session.add(SimpleTable(id=1, name="first"))
    enforcing_session.commit()
    enforcing_session.expunge_all()

    with (
        pytest.raises(IntegrityError),
        SQLiteBackend().relaxed_foreign_keys(enforcing_session),
    ):
        enforcing_session.add(SimpleTable(id=1, name="duplicate"))

    assert _foreign_keys(enforcing_session) == 1
    assert enforcing_session.get(SimpleTable, 1).name == "first"


def test_relaxed_foreign_keys_on_sqlite_logs_the_toggling(sqlite_session, caplog):
    with (
        caplog.at_level("INFO", logger="orm_loader.backends.base"),
        SQLiteBackend().relaxed_foreign_keys(sqlite_session),
    ):
        pass

    assert "Foreign key checks disabled" in caplog.text
    assert "Foreign key checks restored" in caplog.text


@pytest.fixture
def enforcing_session(sqlite_engine):
    """A session whose connections come up with foreign key enforcement on."""
    sae.listen(sqlite_engine, "connect", lambda conn, _: conn.execute("PRAGMA foreign_keys = ON"))
    sqlite_engine.dispose()
    with so.Session(sqlite_engine) as session:
        yield session


def _foreign_keys(session: so.Session) -> int:
    return session.execute(sa.text("PRAGMA foreign_keys")).scalar_one()


@pytest.mark.sqlite
def test_a_load_relaxes_enforced_foreign_keys_and_restores_them(enforcing_session, tmp_path):
    path = tmp_path / "referencing_child_table.csv"
    path.write_text("id,parent_id\n1,1\n")
    child = cast("type[FileTableProtocol]", ReferencingChildTable)

    assert child.load_file(enforcing_session, path, staging_schema_tag=None) == 1

    assert _foreign_keys(enforcing_session) == 1


@pytest.mark.sqlite
@pytest.mark.parametrize("flush", [True, False])
def test_a_load_on_a_session_with_pending_writes_commits_them(enforcing_session, tmp_path, flush):
    enforcing_session.add(SimpleTable(id=1, name="pending"))
    if flush:
        enforcing_session.flush()
    path = tmp_path / f"{SimpleTable.__tablename__}.csv"
    path.write_text("id,name\n2,a\n")
    simple = cast("type[FileTableProtocol]", SimpleTable)

    assert simple.load_file(enforcing_session, path, staging_schema_tag=None) == 1

    assert {row.id for row in enforcing_session.scalars(sa.select(SimpleTable))} == {1, 2}
    assert _foreign_keys(enforcing_session) == 1
