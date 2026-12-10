"""Table creation entry points, kept for existing callers.

Creating tables is done by :func:`oa_configurator.create_db` and
:func:`oa_configurator.create_tables`, which also record schema revisions.
These wrappers delegate to them and are removed in the next major release.
"""

from __future__ import annotations

import warnings
from collections.abc import Iterable

import oa_configurator
import sqlalchemy as sa
from oa_configurator import Bindable, ResolvedDatabase

from .metadata import Base

__all__ = ["bootstrap", "create_db", "create_tables"]


def _deprecated(name: str) -> None:
    warnings.warn(
        f"orm_loader.helpers.{name}() is deprecated, use oa_configurator.{name}()"
        + (" with Base.metadata" if name == "create_db" else "")
        + ". It is removed in the next major release.",
        DeprecationWarning,
        stacklevel=3,
    )


def create_tables(
    connection: sa.Connection,
    tables: Iterable[sa.Table],
    *,
    resolved: ResolvedDatabase,
) -> None:
    """Create *tables* on *connection*. Deprecated, use :func:`oa_configurator.create_tables`."""
    _deprecated("create_tables")
    oa_configurator.create_tables(connection, tables, resolved=resolved)


def create_db(resolved: ResolvedDatabase, *, bindable: Bindable | None = None) -> None:
    """Create every table of ``Base.metadata``. Deprecated, use :func:`oa_configurator.create_db`.

    Records no schema revision, since this wrapper knows no migration spec.
    """
    _deprecated("create_db")
    oa_configurator.create_db(resolved, Base.metadata, bindable=bindable)


def bootstrap(
    resolved: ResolvedDatabase,
    *,
    create: bool = True,
    bindable: Bindable | None = None,
) -> None:
    """Create every table of ``Base.metadata`` when *create* is true. Deprecated.

    Use :func:`oa_configurator.create_db`.
    """
    _deprecated("create_db")
    if not isinstance(resolved, ResolvedDatabase):
        raise TypeError(
            "bootstrap() requires a ResolvedDatabase; pass bindable= for an existing engine."
        )
    if create:
        oa_configurator.create_db(resolved, Base.metadata, bindable=bindable)
