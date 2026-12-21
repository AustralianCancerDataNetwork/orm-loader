import pytest
import sqlalchemy as sa
import sqlalchemy.orm as so

from orm_loader.tables.orm_table import ORMTableBase

Base = so.declarative_base()


def test_pk_introspection():
    class T(ORMTableBase, Base):
        __tablename__ = "t"
        id = sa.Column(sa.Integer, primary_key=True)

    assert T.pk_names() == ["id"]


def test_pk_missing_raises():
    class T(ORMTableBase):
        __tablename__ = "t"

    with pytest.raises(TypeError, match="not a mapped ORM class"):
        T.pk_columns()


def test_table_for_returns_the_mapped_table():
    class T(ORMTableBase, Base):
        __tablename__ = "table_for_t"
        id = sa.Column(sa.Integer, primary_key=True)

    assert T.table_for() is T.__table__
    assert isinstance(T.table_for(), sa.Table)


def test_table_for_rejects_an_unmapped_class():
    class T(ORMTableBase):
        __tablename__ = "table_for_unmapped"

    with pytest.raises(TypeError, match="not a mapped ORM class"):
        T.table_for()


def test_table_for_rejects_a_class_mapped_to_a_join():
    registry = so.registry()
    metadata = sa.MetaData()
    left = sa.Table("left_t", metadata, sa.Column("id", sa.Integer, primary_key=True))
    right = sa.Table(
        "right_t",
        metadata,
        sa.Column("right_id", sa.Integer, primary_key=True),
        sa.Column("left_id", sa.ForeignKey("left_t.id")),
    )

    class J(ORMTableBase):
        pass

    registry.map_imperatively(J, sa.join(left, right))

    with pytest.raises(TypeError, match="not in a single table"):
        J.table_for()
