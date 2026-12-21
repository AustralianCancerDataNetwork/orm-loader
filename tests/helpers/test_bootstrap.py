"""The deprecated creation helpers delegate to oa_configurator and warn."""

from __future__ import annotations

import inspect

import pytest
import sqlalchemy as sa
from oa_configurator import (
    CDMDatabaseConfig,
    ConnectionConfig,
    Resolver,
    StackConfig,
)

from orm_loader.helpers import Base, bootstrap, create_db, create_tables

pytestmark = pytest.mark.sqlite


def _resolved(tmp_path):
    return Resolver(
        StackConfig.for_session(
            connections={
                "primary": ConnectionConfig(
                    dialect="sqlite", database_name=str(tmp_path / "primary.db")
                )
            },
            databases={"test_cdm": CDMDatabaseConfig(connection="primary")},
        )
    ).resolve_database("test_cdm")


_TABLE = sa.Table(
    "bootstrap_shim_table",
    Base.metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    schema="primary",
)


def _table_names(resolved) -> set[str]:
    primary, vocab = resolved.create_engines()
    try:
        return set(sa.inspect(primary).get_table_names())
    finally:
        primary.dispose()
        if vocab is not primary:
            vocab.dispose()


def test_create_db_warns_and_creates_the_tables(tmp_path):
    resolved = _resolved(tmp_path)

    with pytest.warns(
        DeprecationWarning, match=r"oa_configurator.create_db\(\) with Base.metadata"
    ):
        create_db(resolved)

    assert "bootstrap_shim_table" in _table_names(resolved)


def test_bootstrap_warns_and_creates_the_tables(tmp_path):
    resolved = _resolved(tmp_path)

    with pytest.warns(DeprecationWarning, match="oa_configurator.create_db"):
        bootstrap(resolved, create=True)

    assert "bootstrap_shim_table" in _table_names(resolved)


def test_bootstrap_without_create_changes_nothing(tmp_path):
    resolved = _resolved(tmp_path)

    with pytest.warns(DeprecationWarning):
        bootstrap(resolved, create=False)

    assert "bootstrap_shim_table" not in _table_names(resolved)


def test_create_tables_warns_and_creates_the_tables(tmp_path):
    resolved = _resolved(tmp_path)
    primary, _ = resolved.create_engines()

    with (
        pytest.warns(DeprecationWarning, match="oa_configurator.create_tables"),
        primary.begin() as connection,
    ):
        create_tables(connection, [_TABLE], resolved=resolved)

    assert "bootstrap_shim_table" in set(sa.inspect(primary).get_table_names())
    primary.dispose()


@pytest.mark.sqlite
@pytest.mark.parametrize("entry", [create_db, bootstrap])
def test_entry_points_require_resolved_database(entry):
    engine = sa.create_engine("sqlite://")
    with (
        pytest.warns(DeprecationWarning),
        pytest.raises(TypeError, match="requires a ResolvedDatabase"),
    ):
        entry(engine)
    engine.dispose()
