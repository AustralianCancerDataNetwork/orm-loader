"""Creation and loading must agree on DuckDB's unenforced foreign keys."""

from types import SimpleNamespace
from typing import Any, cast

import pytest
import sqlalchemy as sa
import sqlalchemy.orm as so
from oa_configurator import CDMDatabaseConfig, ConnectionConfig, Resolver, SchemaClaim, StackConfig

from orm_loader.backends import DuckDBBackend, staging_schema_claim
from orm_loader.backends.base import DeferredForeignKeyViolationError
from orm_loader.helpers import create_tables
from orm_loader.tables import CSVLoadableTableInterface

pytestmark = [pytest.mark.duckdb, pytest.mark.db_dialect]


@pytest.fixture
def policy_db(tmp_path, request):
    vocab_schema = getattr(request, "param", "vocabulary")
    stack = StackConfig.for_session(
        connections={"db": ConnectionConfig(
            dialect="duckdb", database_name=str(tmp_path / "policy.duckdb"), test_only=True
        )},
        databases={"cdm": CDMDatabaseConfig(
            connection="db", cdm_schema="clinical", vocab_schema=vocab_schema,
            results_schema="results",
        )},
    )
    resolved = Resolver(stack).resolve_database("cdm")
    primary, vocab = cast(Any, resolved).create_engines(schema_claims=[
        SchemaClaim(schema_tag="custom", physical_schema="clinical", reserved=False),
        staging_schema_claim(),
    ])
    class ModelBase(so.DeclarativeBase):
        pass
    parent = sa.Table("parent", ModelBase.metadata,
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=False), schema="primary")
    remote = sa.Table("remote", ModelBase.metadata,
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=False), schema="vocab")
    class Remote(ModelBase, CSVLoadableTableInterface):
        __table__ = remote
    class Child(ModelBase, CSVLoadableTableInterface):
        __tablename__ = "child"
        __table_args__ = {"schema": "custom"}
        id: so.Mapped[int] = so.mapped_column(primary_key=True, autoincrement=False)
        parent_id: so.Mapped[int] = so.mapped_column(sa.ForeignKey("primary.parent.id"))
        remote_id: so.Mapped[int] = so.mapped_column(sa.ForeignKey("vocab.remote.id"))
    try:
        yield SimpleNamespace(
            resolved=resolved, engine=primary, child=Child, parent=parent, remote=remote,
            metadata=ModelBase.metadata, vocab_schema=vocab_schema, remote_model=Remote,
        )
    finally:
        for engine in {primary, vocab}:
            engine.dispose()


@pytest.mark.parametrize("policy_db", ["vocabulary", "clinical", "CLINICAL"], indirect=True)
def test_custom_tag_creation_and_reporting_agree(policy_db):
    db = policy_db
    with db.engine.begin() as connection:
        create_tables(connection, db.metadata.tables.values(), resolved=db.resolved)
        keys = DuckDBBackend().deferred_fk_constraints(
            db.child, resolved=db.resolved,
            physical_schemas=connection.get_execution_options()["schema_translate_map"],
        )
        reflected = sa.inspect(connection).get_foreign_keys("child", schema="clinical")
    colocated = db.vocab_schema.lower() == "clinical"
    assert len(reflected) == (2 if colocated else 1)
    assert [tuple(key.columns.keys()) for key in keys] == ([] if colocated else [("remote_id",)])
    assert len(db.child.__table__.foreign_keys) == 2


def test_cross_schema_orphan_is_validated_from_session_mapping(policy_db):
    db = policy_db
    with db.engine.begin() as connection:
        create_tables(connection, db.metadata.tables.values(), resolved=db.resolved)
        connection.execute(db.parent.insert(), {"id": 1})
        connection.execute(db.remote.insert(), {"id": 1})
    with so.Session(db.engine) as session:
        session.execute(db.child.__table__.insert(), {"id": 1, "parent_id": 1, "remote_id": 999})
        with pytest.raises(DeferredForeignKeyViolationError, match="remote"):
            DuckDBBackend().validate_deferred_fks(db.child, session, resolved=db.resolved)
        session.rollback()
        session.execute(db.child.__table__.insert(), {"id": 1, "parent_id": 1, "remote_id": 1})
        DuckDBBackend().validate_deferred_fks(db.child, session, resolved=db.resolved)


def test_bound_policy_ignores_metadata_owned_by_another_engine(policy_db):
    assert DuckDBBackend().deferred_fk_constraints(
        policy_db.remote_model, physical_schemas={"vocab": "vocabulary"}
    ) == ()


def test_replace_preflight_ignores_unenforced_incoming_keys(policy_db):
    db = policy_db
    consumer = sa.Table(
        "consumer", db.metadata,
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=False),
        sa.Column("child_id", sa.Integer, sa.ForeignKey("custom.child.id")), schema="vocab",
    )
    with db.engine.begin() as connection:
        create_tables(connection, db.metadata.tables.values(), resolved=db.resolved)
        connection.execute(db.parent.insert(), {"id": 1})
        connection.execute(db.remote.insert(), {"id": 1})
        connection.execute(db.child.__table__.insert(), {"id": 1, "parent_id": 1, "remote_id": 1})
        connection.execute(consumer.insert(), {"id": 1, "child_id": 1})
    with so.Session(db.engine) as session:
        # The consumer's cross-schema FK was never installed on DuckDB.
        DuckDBBackend().check_replace_feasible(db.child, ["id"], session)


@pytest.mark.parametrize("remote_id", [1, 999])
def test_csv_load_validates_cross_schema_key(policy_db, tmp_path, remote_id):
    db = policy_db
    with db.engine.begin() as connection:
        create_tables(connection, db.metadata.tables.values(), resolved=db.resolved)
        connection.execute(db.parent.insert(), {"id": 1})
        connection.execute(db.remote.insert(), {"id": 1})
    path = tmp_path / "child.csv"
    path.write_text(f"id,parent_id,remote_id\n1,1,{remote_id}\n")
    with so.Session(db.engine) as session:
        if remote_id == 999:
            with pytest.raises(DeferredForeignKeyViolationError, match="remote"):
                db.child.load_csv(session, path, merge_strategy="insert_if_empty", resolved=db.resolved)
        else:
            assert db.child.load_csv(session, path, merge_strategy="insert_if_empty", resolved=db.resolved) == 1


@pytest.mark.parametrize("pass_resolved", [False, True])
def test_csv_load_skips_cross_database_key_validation(tmp_path, pass_resolved, caplog):
    stack = StackConfig.for_session(
        connections={
            "cdm": ConnectionConfig(
                dialect="duckdb", database_name=str(tmp_path / "cdm.duckdb"), test_only=True
            ),
            "vocab": ConnectionConfig(
                dialect="duckdb", database_name=str(tmp_path / "vocab.duckdb"), test_only=True
            ),
        },
        databases={"omop": CDMDatabaseConfig(
            connection="cdm", vocab_connection="vocab", cdm_schema="clinical",
            vocab_schema="vocabulary",
        )},
    )
    resolved = Resolver(stack).resolve_database("omop")
    cdm_engine, vocab_engine = cast(Any, resolved).create_engines()

    class ModelBase(so.DeclarativeBase):
        pass

    parent = sa.Table(
        "parent", ModelBase.metadata,
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=False), schema="primary",
    )
    remote = sa.Table(
        "remote", ModelBase.metadata,
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=False), schema="vocab",
    )

    class Child(ModelBase, CSVLoadableTableInterface):
        __tablename__ = "child"
        __table_args__ = {"schema": "primary"}
        id: so.Mapped[int] = so.mapped_column(primary_key=True, autoincrement=False)
        parent_id: so.Mapped[int] = so.mapped_column(sa.ForeignKey("primary.parent.id"))
        remote_id: so.Mapped[int] = so.mapped_column(sa.ForeignKey("vocab.remote.id"))

    try:
        with cdm_engine.begin() as connection:
            create_tables(connection, [parent, cast(sa.Table, Child.__table__)], resolved=resolved)
            connection.execute(parent.insert(), {"id": 1})
        with vocab_engine.begin() as connection:
            remote.create(connection)
        path = tmp_path / "child.csv"
        path.write_text("id,parent_id,remote_id\n1,1,999\n")
        with so.Session(cdm_engine) as session:
            assert cast(Any, Child).load_csv(
                session, path, merge_strategy="insert_if_empty",
                resolved=resolved if pass_resolved else None,
            ) == 1
        if pass_resolved:
            assert "Skipping deferred foreign key validation across physical databases" in caplog.text
    finally:
        for engine in {cdm_engine, vocab_engine}:
            engine.dispose()
