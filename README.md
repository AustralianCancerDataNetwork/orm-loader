## orm-loader

[![CI](https://github.com/AustralianCancerDataNetwork/orm-loader/actions/workflows/ci.yml/badge.svg)](https://github.com/AustralianCancerDataNetwork/orm-loader/actions/workflows/ci.yml)

A lightweight foundation for building and validating SQLAlchemy-based data models.

`orm-loader` sits below any particular schema or CDM. It gives you a small set of reusable pieces for defining tables, loading files through staging tables, and checking models against external specifications. It stays out of domain logic on purpose.

The library focuses on:

* ORM table mixins and introspection
* staged file loading
* loader and validation infrastructure
* operational helpers that work across supported backends

The built-in backends are SQLite, PostgreSQL, and DuckDB. See [oa-configurator's supported dialects](https://AustralianCancerDataNetwork.github.io/oa-configurator/config-reference/#supported-dialects) for the dialect list this is built against.


### What this library provides

The package is deliberately small. Most downstream projects only need a couple of these pieces.

1. A minimal ORM table base

`ORMTableBase` provides structural utilities for mapped tables without pulling domain rules into the base layer.

It supports:
* mapper access and inspection
* primary key discovery
* required (non-nullable) column detection
* consistent primary key handling across models
* simple ID allocation helpers for sequence-less databases

```python
from orm_loader.tables import ORMTableBase


class MyTable(ORMTableBase, Base):
    __tablename__ = "my_table"
```
You can inherit from it directly or pick it up through one of the higher-level mixins.

2. File ingestion mixins

`FileLoadableTableInterface` adds staged file loading to ORM tables. Files are read with PyArrow on every backend, interpreted under a `ConversionPolicy`, and written to staging through each backend's bulk path.

Features include:
* staging table creation and cleanup
* files streamed in bounded batches, so memory does not grow with the row count
* optional conversion to column types and deduplication of the staging table
* backend-specific merge behaviour
* Arrow-based loading with a configurable conversion policy on PostgreSQL, DuckDB and SQLite
* delimited text (tab or comma delimiter, detected encoding) and Parquet input
* backend-aware index handling during merge

```python
class MyTable(FileLoadableTableInterface, ORMTableBase, Base):
    __tablename__ = "my_table"
```

The main extension points here are reader choice and the normal SQLAlchemy model definitions themselves. Most downstream projects do not need to override much beyond the model schema.

3. Structured serialisation and hashing

`SerialisableTableInterface` adds lightweight serialisation helpers for ORM rows.

It supports:
* conversion to dictionaries
* JSON serialisation
* stable row-level fingerprints
* iterator-style access to field/value pairs

```python
row = session.get(MyTable, 1)
row.to_dict()
row.to_json()
row.fingerprint()
```

This is useful for:

* debugging
* auditing
* reproducibility checks
* downstream APIs or exports


4. Model registry and validation scaffolding

The library includes validation infrastructure for comparing ORM models against external specifications.

This includes:
* a model registry
* table and field descriptors
* validator contracts
* a validation runner
* structured validation reports
Specifications can be loaded from CSV today, with support for other formats (e.g. LinkML) planned.

```python
registry = ModelRegistry(model_version="1.0")
registry.load_table_specs(table_csv, field_csv)
registry.register_models([MyTable])

runner = ValidationRunner(validators=always_on_validators())
report = runner.run(registry)
```

Validation output is available as:
* human-readable text
* structured dictionaries
* JSON (for CI/CD integration)
* exit codes suitable for pipelines

5. Database creation

Tables are created by `oa_configurator.create_db`, which also records schema revisions. `orm_loader.helpers.create_db`, `create_tables` and `bootstrap` still work and delegate to it, but are deprecated and removed in the next major release.

```python
from oa_configurator import create_db
from orm_loader.helpers import Base

create_db(resolved, Base.metadata)
```

6. Bulk-loading helpers

There are a few lower-level helpers for trusted bulk workflows, including backend-aware foreign key management and SQLite connection setup for heavy local loads.

## Summary

This library is meant to be the boring layer underneath downstream models:

* reusable ORM mixins
* staged ingestion patterns
* validation scaffolding
* operational helpers

Domain rules, business logic, and schema semantics stay in the downstream project.

This makes it suitable as a shared foundation for:
* clinical data models
* research data marts
* registry schemas
* synthetic data pipelines
