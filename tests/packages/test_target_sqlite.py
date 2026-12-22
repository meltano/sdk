"""Typing tests."""

from __future__ import annotations

import json
import sqlite3
import sys
import typing as t
from copy import deepcopy
from io import StringIO
from pathlib import Path
from textwrap import dedent
from uuid import uuid4

import pytest
import sqlalchemy
import sqlalchemy.exc
from click.testing import CliRunner
from tap_hostile import TapHostile
from tap_sqlite import SQLiteTap
from target_sqlite import SQLiteSink, SQLiteTarget
from target_sqlite.target import SQLiteConnector

from singer_sdk import typing as th
from singer_sdk.testing import (
    get_target_test_class,
    tap_sync_test,
    tap_to_target_sync_test,
    target_sync_test,
)

if sys.version_info >= (3, 12):
    from typing import override  # noqa: ICN003
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from collections.abc import Mapping

    from pytest_snapshot.plugin import Snapshot

    from singer_sdk.tap_base import SQLTap
    from singer_sdk.target_base import SQLTarget
    from singer_sdk.testing.config import SuiteConfig
    from singer_sdk.testing.runners import TargetTestRunner


_TestTargetSQLite = get_target_test_class(
    target_class=SQLiteTarget,
    config={"path_to_db": ":memory:"},
)


class TestTargetSQLite(_TestTargetSQLite):
    """Test Target SQLite."""

    @pytest.mark.xfail(
        reason="Our sample target SQLite does not support duplicate records.",
        strict=True,
    )
    def test_target_duplicate_records(
        self,
        config: SuiteConfig,
        resource: t.Any,
        runner: TargetTestRunner,
    ) -> None:
        """Test target handles duplicate records."""
        super().test_target_duplicate_records(config, resource, runner)


def get_table(config: Mapping, table_name: str) -> sqlalchemy.Table:
    """Get SQLAlchemy metadata and table for inspection.

    Args:
        config: Target configuration dictionary containing database path
        table_name: Name of the table to inspect

    Returns:
        Tuple of (metadata, table)
    """
    db_path = config["path_to_db"]
    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")
    meta = sqlalchemy.MetaData()
    meta.reflect(bind=engine)
    return meta.tables[table_name]


@pytest.fixture
def path_to_target_db(tmp_path: Path) -> Path:
    return Path(f"{tmp_path}/target_test.db")


@pytest.fixture
def sqlite_target_test_config(path_to_target_db: Path) -> dict:
    """Get configuration dictionary for target-csv."""
    return {"path_to_db": str(path_to_target_db)}


@pytest.fixture
def sqlite_sample_target(sqlite_target_test_config):
    """Get a sample target object."""
    return SQLiteTarget(config=sqlite_target_test_config)


@pytest.fixture
def sqlite_sample_target_hard_delete(sqlite_target_test_config):
    """Get a sample target object with hard_delete disabled."""
    return SQLiteTarget(
        config={
            **sqlite_target_test_config,
            "hard_delete": True,
            "add_record_metadata": False,
        }
    )


@pytest.fixture
def sqlite_sample_target_no_activate_version(sqlite_target_test_config):
    """Get a sample target object with hard_delete disabled."""
    return SQLiteTarget(
        config={
            **sqlite_target_test_config,
            "process_activate_version_messages": False,
        }
    )


@pytest.fixture
def sqlite_target_add_record_metadata(sqlite_target_test_config):
    """Get a sample target object with add_record_metadata enabled."""
    return SQLiteTarget(
        config={**sqlite_target_test_config, "add_record_metadata": True}
    )


@pytest.fixture
def sqlite_sample_target_batch(sqlite_target_test_config):
    """Get a sample target object with hard_delete disabled."""
    conf = sqlite_target_test_config

    return SQLiteTarget(config=conf)


# SQLite Target Tests


def test_sync_sqlite_to_sqlite(
    sqlite_sample_tap: SQLTap,
    sqlite_sample_target: SQLTarget,
):
    """End-to-end-to-end test for SQLite tap and target.

    Test performs the following actions:

    - Extract sample data from SQLite tap.
    - Load data to SQLite target.
    - Extract data again from the target DB using the SQLite tap.
    - Confirm the STDOUT from the original sample DB matches with the
      STDOUT from the re-tapped target DB.
    """
    initial_state = deepcopy(sqlite_sample_tap.state)
    orig_stdout, _, _, _ = tap_to_target_sync_test(
        sqlite_sample_tap,
        sqlite_sample_target,
    )
    orig_stdout.seek(0)
    tapped_target = SQLiteTap(
        config=dict(sqlite_sample_target.config),
        state=initial_state,
        catalog=sqlite_sample_tap.catalog,
    )
    new_stdout, _ = tap_sync_test(tapped_target)

    orig_stdout.seek(0)
    orig_lines = orig_stdout.readlines()
    new_lines = new_stdout.readlines()
    assert len(orig_lines) > 0, "Orig tap output should not be empty."
    assert len(new_lines) > 0, "(Re-)tapped target output should not be empty."
    assert orig_lines[0] == new_lines[0]
    assert "STATE" in new_lines[0]
    assert len(orig_lines) == len(new_lines)

    line_num = 0
    for line_num, orig_out, new_out in zip(
        range(len(orig_lines)),
        orig_lines,
        new_lines,
        strict=False,
    ):
        try:
            orig_json = json.loads(orig_out)
        except json.JSONDecodeError as e:
            msg = f"Could not parse JSON in orig line {line_num}: {orig_out}"
            raise RuntimeError(msg) from e

        try:
            tapped_json = json.loads(new_out)
        except json.JSONDecodeError as e:
            msg = f"Could not parse JSON in new line {line_num}: {new_out}"
            raise RuntimeError(msg) from e

        assert tapped_json["type"] == orig_json["type"], (
            f"Mismatched message type on line {line_num}."
        )
        if tapped_json["type"] == "SCHEMA":
            assert (
                tapped_json["schema"]["properties"].keys()
                == orig_json["schema"]["properties"].keys()
            )
        if tapped_json["type"] == "RECORD":
            assert tapped_json["stream"] == orig_json["stream"]
            assert tapped_json["record"] == orig_json["record"]

    assert line_num > 0, "No lines read."


def test_sqlite_schema_addition(sqlite_sample_target: SQLTarget):
    """Test that SQL-based targets attempt to create new schema.

    It should attempt to create a schema if one is included in stream name,
    e.g. "schema_name-table_name".
    """
    schema_name = f"test_schema_{str(uuid4()).split('-')[-1]}"
    table_name = f"zzz_tmp_{str(uuid4()).split('-')[-1]}"
    test_stream_name = f"{schema_name}-{table_name}"
    schema_message = {
        "type": "SCHEMA",
        "stream": test_stream_name,
        "schema": {
            "type": "object",
            "properties": {"col_a": th.StringType().to_dict()},
        },
    }
    tap_output = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_message,
            {
                "type": "RECORD",
                "stream": test_stream_name,
                "record": {"col_a": "samplerow1"},
            },
        ]
    )
    # sqlite doesn't support schema creation
    with pytest.raises(sqlalchemy.exc.OperationalError) as excinfo:
        target_sync_test(
            sqlite_sample_target,
            input=StringIO(tap_output),
            finalize=True,
        )
    # check the target at least tried to create the schema
    assert isinstance(excinfo.value, sqlalchemy.exc.OperationalError)
    assert excinfo.value.statement == f"CREATE SCHEMA {schema_name}"


def test_sqlite_column_addition(sqlite_sample_target: SQLTarget):
    """End-to-end-to-end test for SQLite tap and target.

    Test performs the following actions:

    - Load a dataset with 1 column.
    - Load a dataset with 2 columns.
    """
    test_tbl = f"zzz_tmp_{str(uuid4()).split('-')[-1]}"
    props_a: dict[str, dict] = {"col_a": th.StringType().to_dict()}
    props_b = deepcopy(props_a)
    props_b["col_b"] = th.IntegerType().to_dict()
    props_c = deepcopy(props_b)
    props_c["_col_c"] = th.IntegerType().to_dict()
    schema_msg_a, schema_msg_b, schema_msg_c = (
        {
            "type": "SCHEMA",
            "stream": test_tbl,
            "schema": {
                "type": "object",
                "properties": props,
            },
        }
        for props in [props_a, props_b, props_c]
    )
    tap_output_a = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg_a,
            {"type": "RECORD", "stream": test_tbl, "record": {"col_a": "samplerow1"}},
        ]
    )
    tap_output_b = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg_b,
            {
                "type": "RECORD",
                "stream": test_tbl,
                "record": {"col_a": "samplerow2", "col_b": 2},
            },
        ]
    )
    tap_output_c = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg_c,
            {
                "type": "RECORD",
                "stream": test_tbl,
                "record": {"col_a": "samplerow2", "col_b": 2, "_col_c": 3},
            },
        ]
    )
    target_sync_test(sqlite_sample_target, input=StringIO(tap_output_a), finalize=True)
    target_sync_test(sqlite_sample_target, input=StringIO(tap_output_b), finalize=True)
    target_sync_test(sqlite_sample_target, input=StringIO(tap_output_c), finalize=True)


@pytest.mark.snapshot
def test_sqlite_activate_version(
    request: pytest.FixtureRequest,
    sqlite_sample_target: SQLTarget,
    sqlite_sample_target_hard_delete: SQLTarget,
    snapshot: Snapshot,
    caplog: pytest.LogCaptureFixture,
):
    """Test handling the activate_version message for the SQLite target.

    Test performs the following actions:

    - Sends an activate_version message for a table that doesn't exist (which should
      have no effect)
    """
    test_tbl = f"zzz_tmp_{request.node.name}"
    schema_msg = {
        "type": "SCHEMA",
        "stream": test_tbl,
        "schema": th.PropertiesList(th.Property("col_a", th.StringType())).to_dict(),
    }

    tap_output = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg,
            {"type": "ACTIVATE_VERSION", "stream": test_tbl, "version": 12345},
            {
                "type": "RECORD",
                "stream": test_tbl,
                "record": {"col_a": "samplerow1"},
                "version": 12345,
            },
        ]
    )

    caplog.set_level("ERROR", "singer_sdk.metrics")

    with caplog.at_level("INFO"):
        stdout1, _ = target_sync_test(
            sqlite_sample_target,
            input=StringIO(tap_output),
            finalize=True,
        )
        stdout2, _ = target_sync_test(
            sqlite_sample_target_hard_delete,
            input=StringIO(tap_output),
            finalize=True,
        )

    snapshot.assert_match(stdout1.read(), "target.jsonl")
    snapshot.assert_match(stdout2.read(), "target_hard_delete.jsonl")
    snapshot.assert_match(caplog.text, "singer.log")

    # Check that the record metadata was added
    table = get_table(sqlite_sample_target_hard_delete.config, test_tbl)

    assert "_sdc_table_version" in table.columns
    assert type(table.columns["_sdc_table_version"].type) is sqlalchemy.INTEGER

    assert "_sdc_deleted_at" in table.columns
    assert type(table.columns["_sdc_deleted_at"].type) is sqlalchemy.DATETIME


@pytest.mark.snapshot
def test_sqlite_no_activate_version(
    request: pytest.FixtureRequest,
    sqlite_sample_target_no_activate_version: SQLTarget,
    snapshot: Snapshot,
    caplog: pytest.LogCaptureFixture,
):
    """Test handling the activate_version message for the SQLite target.

    Test performs the following actions:

    - Sends an activate_version message for a table that doesn't exist (which should
      have no effect)
    """
    test_tbl = f"zzz_tmp_{request.node.name}"
    schema_msg = {
        "type": "SCHEMA",
        "stream": test_tbl,
        "schema": th.PropertiesList(th.Property("col_a", th.StringType())).to_dict(),
    }

    tap_output = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg,
            {"type": "ACTIVATE_VERSION", "stream": test_tbl, "version": 12345},
            {
                "type": "RECORD",
                "stream": test_tbl,
                "record": {"col_a": "samplerow1"},
                "version": 12345,
            },
        ]
    )

    caplog.set_level("ERROR", "singer_sdk.metrics")

    with caplog.at_level("INFO"):
        stdout, _ = target_sync_test(
            sqlite_sample_target_no_activate_version,
            input=StringIO(tap_output),
            finalize=True,
        )

    snapshot.assert_match(stdout.read(), "target.jsonl")
    snapshot.assert_match(caplog.text, "singer.log")

    # Check that the record metadata was added
    table = get_table(sqlite_sample_target_no_activate_version.config, test_tbl)

    assert "col_a" in table.columns
    assert "_sdc_table_version" not in table.columns
    assert "_sdc_deleted_at" not in table.columns


@pytest.mark.snapshot
def test_sqlite_add_record_metadata(
    request: pytest.FixtureRequest,
    sqlite_target_add_record_metadata: SQLTarget,
    snapshot: Snapshot,
    caplog: pytest.LogCaptureFixture,
):
    """Test handling the activate_version message for the SQLite target.

    Test performs the following actions:

    - Sends an activate_version message for a table that doesn't exist (which should
      have no effect)
    """
    test_tbl = f"zzz_tmp_{request.node.name}"
    schema_msg = {
        "type": "SCHEMA",
        "stream": test_tbl,
        "schema": th.PropertiesList(th.Property("col_a", th.StringType())).to_dict(),
    }

    tap_output = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg,
            {"type": "ACTIVATE_VERSION", "stream": test_tbl, "version": 12345},
            {
                "type": "RECORD",
                "stream": test_tbl,
                "record": {"col_a": "samplerow1"},
                "version": 12345,
            },
        ]
    )

    caplog.set_level("ERROR", "singer_sdk.metrics")

    with caplog.at_level("INFO"):
        stdout, _ = target_sync_test(
            sqlite_target_add_record_metadata,
            input=StringIO(tap_output),
            finalize=True,
        )

    snapshot.assert_match(stdout.read(), "target.jsonl")
    snapshot.assert_match(caplog.text, "singer.log")

    # Check that the record metadata was added
    table = get_table(sqlite_target_add_record_metadata.config, test_tbl)

    assert "_sdc_received_at" in table.columns
    assert type(table.columns["_sdc_received_at"].type) is sqlalchemy.DATETIME

    assert "_sdc_sync_started_at" in table.columns
    assert type(table.columns["_sdc_sync_started_at"].type) is sqlalchemy.INTEGER

    assert "_sdc_table_version" in table.columns
    assert type(table.columns["_sdc_table_version"].type) is sqlalchemy.INTEGER


def test_sqlite_column_morph(sqlite_sample_target: SQLTarget):
    """End-to-end-to-end test for SQLite tap and target.

    Test performs the following actions:

    - Load a column as an int.
    - Send a new column definition to redefine as string.
    - Ensure redefinition raises NotImplementedError, since column ALTERs are not
      supported by SQLite.
    """
    test_tbl = f"zzz_tmp_{str(uuid4()).split('-')[-1]}"
    props_a: dict[str, dict] = {"col_a": th.IntegerType().to_dict()}
    props_b: dict[str, dict] = {"col_a": th.StringType().to_dict()}
    schema_msg_a, schema_msg_b = (
        {
            "type": "SCHEMA",
            "stream": test_tbl,
            "schema": {
                "type": "object",
                "properties": props,
            },
        }
        for props in [props_a, props_b]
    )
    tap_output_a = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg_a,
            {"type": "RECORD", "stream": test_tbl, "record": {"col_a": 123}},
        ]
    )
    tap_output_b = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg_b,
            {
                "type": "RECORD",
                "stream": test_tbl,
                "record": {"col_a": "row-number-2"},
            },
        ]
    )
    target_sync_test(sqlite_sample_target, input=StringIO(tap_output_a), finalize=True)
    with pytest.raises(NotImplementedError):
        # SQLite does not support altering column types.
        target_sync_test(
            sqlite_sample_target,
            input=StringIO(tap_output_b),
            finalize=True,
        )


def test_sqlite_process_batch_message(
    sqlite_target_test_config: dict,
    sqlite_sample_target_batch: SQLiteTarget,
):
    """Test handling the batch message for the SQLite target.

    Test performs the following actions:

    - Sends a batch message for a table that doesn't exist (which should
      have no effect)
    """
    schema_message = {
        "type": "SCHEMA",
        "stream": "users",
        "key_properties": ["id"],
        "schema": {
            "required": ["id"],
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": ["null", "string"]},
            },
        },
    }
    batch_message = {
        "type": "BATCH",
        "stream": "users",
        "encoding": {"format": "jsonl", "compression": "gzip"},
        "manifest": [
            "file://tests/core/resources/batch.1.jsonl.gz",
            "file://tests/core/resources/batch.2.jsonl.gz",
        ],
    }
    tap_output = "\n".join([json.dumps(schema_message), json.dumps(batch_message)])

    target_sync_test(
        sqlite_sample_target_batch,
        input=StringIO(tap_output),
        finalize=True,
    )
    db = sqlite3.connect(sqlite_target_test_config["path_to_db"])
    cursor = db.cursor()
    cursor.execute("SELECT COUNT(*) as count FROM users")
    assert cursor.fetchone()[0] == 4


def test_sqlite_process_batch_parquet(
    sqlite_target_test_config: dict,
    sqlite_sample_target_batch: SQLiteTarget,
):
    """Test handling a Parquet batch message for the SQLite target."""
    config = {
        **sqlite_target_test_config,
        "batch_config": {
            "encoding": {"format": "parquet", "compression": "gzip"},
            "batch_size": 100,
        },
    }
    schema_message = {
        "type": "SCHEMA",
        "stream": "continents",
        "key_properties": ["id"],
        "schema": {
            "required": ["id"],
            "type": "object",
            "properties": {
                "code": {"type": "string"},
                "name": {"type": "string"},
            },
        },
    }
    batch_message = {
        "type": "BATCH",
        "stream": "continents",
        "encoding": {"format": "parquet", "compression": "gzip"},
        "manifest": [
            "file://tests/core/resources/continents.parquet.gz",
        ],
    }
    tap_output = "\n".join([json.dumps(schema_message), json.dumps(batch_message)])

    target_sync_test(
        sqlite_sample_target_batch,
        input=StringIO(tap_output),
        finalize=True,
    )
    db = sqlite3.connect(config["path_to_db"])  # ty: ignore[invalid-argument-type]
    cursor = db.cursor()
    cursor.execute("SELECT COUNT(*) as count FROM continents")
    assert cursor.fetchone()[0] == 7


def test_sqlite_column_no_morph(sqlite_sample_target: SQLTarget):
    """End-to-end-to-end test for SQLite tap and target.

    Test performs the following actions:

    - Load a column as a string.
    - Send a new column definition to redefine as int.
    - Ensure int value can still insert.
    """
    test_tbl = f"zzz_tmp_{str(uuid4()).split('-')[-1]}"
    props_a: dict[str, dict] = {"col_a": th.StringType().to_dict()}
    props_b: dict[str, dict] = {"col_a": th.IntegerType().to_dict()}
    schema_msg_a, schema_msg_b = (
        {
            "type": "SCHEMA",
            "stream": test_tbl,
            "schema": {
                "type": "object",
                "properties": props,
            },
        }
        for props in [props_a, props_b]
    )
    tap_output_a = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg_a,
            {"type": "RECORD", "stream": test_tbl, "record": {"col_a": "123"}},
        ]
    )
    tap_output_b = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg_b,
            {
                "type": "RECORD",
                "stream": test_tbl,
                "record": {"col_a": 456},
            },
        ]
    )
    target_sync_test(sqlite_sample_target, input=StringIO(tap_output_a), finalize=True)
    # Int should be inserted as string.
    target_sync_test(sqlite_sample_target, input=StringIO(tap_output_b), finalize=True)


@pytest.mark.snapshot
def test_record_with_missing_properties(
    sqlite_sample_target: SQLTarget,
    snapshot: Snapshot,
    caplog: pytest.LogCaptureFixture,
):
    """Test handling of records with missing properties."""
    tap_output = "\n".join(
        json.dumps(msg)
        for msg in [
            {
                "type": "SCHEMA",
                "stream": "test_stream",
                "schema": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "integer"},
                        "name": {"type": "string"},
                    },
                },
                "key_properties": ["id"],
            },
            {
                "type": "RECORD",
                "stream": "test_stream",
                "record": {"id": 1},
            },
        ]
    )

    caplog.set_level("ERROR", "singer_sdk.metrics")

    with caplog.at_level("INFO"):
        target_stdout, _ = target_sync_test(
            sqlite_sample_target,
            input=StringIO(tap_output),
            finalize=True,
        )
    snapshot.assert_match(target_stdout.read(), "target.jsonl")
    snapshot.assert_match(caplog.text, "singer.log")


@pytest.mark.snapshot
def test_sqlite_successive_schema_changes(
    sqlite_target_test_config: dict,
    snapshot: Snapshot,
    caplog: pytest.LogCaptureFixture,
):
    """Test that SQLite target handles successive schema changes."""
    target = SQLiteTarget(
        config={
            **sqlite_target_test_config,
            "load_method": "overwrite",
        }
    )
    test_tbl = "zzz_tmp_schema_changes"

    tap_output = """\
{"type": "SCHEMA", "stream": "zzz_tmp_schema_changes", "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}}
{"type": "RECORD", "stream": "zzz_tmp_schema_changes", "record": {"id": 1}}
{"type": "RECORD", "stream": "zzz_tmp_schema_changes", "record": {"id": 2}}
{"type": "SCHEMA", "stream": "zzz_tmp_schema_changes", "schema": {"type": "object", "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}}}
{"type": "RECORD", "stream": "zzz_tmp_schema_changes", "record": {"id": 3, "name": "Alice"}}
{"type": "RECORD", "stream": "zzz_tmp_schema_changes", "record": {"id": 4, "name": "Bob"}}\
"""  # noqa: E501

    caplog.set_level("ERROR", "singer_sdk.metrics")
    with caplog.at_level("INFO"):
        target_stdout, _ = target_sync_test(
            target,
            input=StringIO(tap_output),
            finalize=True,
        )

    snapshot.assert_match(target_stdout.read(), "target.jsonl")
    snapshot.assert_match(caplog.text, "singer.log")
    db = sqlite3.connect(sqlite_target_test_config["path_to_db"])
    cursor = db.cursor()
    cursor.execute(f"SELECT id, name FROM {test_tbl}")  # noqa: S608
    records = cursor.fetchall()
    assert records == [
        (1, None),
        (2, None),
        (3, "Alice"),
        (4, "Bob"),
    ]


@pytest.mark.parametrize(
    "stream_name,schema,key_properties,expected_dml",
    [
        (
            "test_stream",
            {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "name": {"type": "string"},
                    "table": {"type": "string"},
                },
            },
            [],
            'INSERT INTO test_stream (id, name, "table") VALUES (:id, :name, :table)',
        ),
    ],
    ids=[
        "no_key_properties",
    ],
)
def test_sqlite_generate_insert_statement(
    sqlite_sample_target: SQLiteTarget,
    stream_name: str,
    schema: dict,
    key_properties: list,
    expected_dml: str,
):
    sink = SQLiteSink(
        sqlite_sample_target,
        stream_name=stream_name,
        schema=schema,
        key_properties=key_properties,
    )

    dml = sink.generate_insert_statement(
        sink.full_table_name,
        sink.schema,
    )
    assert str(dml) == expected_dml


def test_hostile_to_sqlite(
    sqlite_sample_target: SQLTarget,
    sqlite_target_test_config: dict,
):
    tap = TapHostile()
    tap_to_target_sync_test(tap, sqlite_sample_target)
    # check if stream table was created
    db = sqlite3.connect(sqlite_target_test_config["path_to_db"])
    cursor = db.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
    tables = [res[0] for res in cursor.fetchall()]
    assert "hostile_property_names_stream" in tables
    # check if columns were conformed
    cursor.execute(
        dedent(
            """
            SELECT
                p.name as columnName
            FROM sqlite_master m
            left outer join pragma_table_info((m.name)) p
                on m.name <> p.name
            where m.name = 'hostile_property_names_stream'
            ;
            """,
        ),
    )
    columns = {res[0] for res in cursor.fetchall()}
    assert columns == {
        "name_with_spaces",
        "nameiscamelcase",
        "name_with_dashes",
        "name_with_dashes_and_mixed_cases",
        "gname_starts_with_number",
        "fname_starts_with_number",
        "hname_starts_with_number",
        "name_with_emoji_",
    }


def test_overwrite_load_method(sqlite_target_test_config: dict):
    sqlite_target_test_config["load_method"] = "overwrite"
    target = SQLiteTarget(config=sqlite_target_test_config)
    test_tbl = f"zzz_tmp_{str(uuid4()).split('-')[-1]}"
    schema_msg = {
        "type": "SCHEMA",
        "stream": test_tbl,
        "schema": {
            "type": "object",
            "properties": {"col_a": th.StringType().to_dict()},
        },
    }

    tap_output_a = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg,
            {"type": "RECORD", "stream": test_tbl, "record": {"col_a": "123"}},
        ]
    )
    # Assert
    db = sqlite3.connect(sqlite_target_test_config["path_to_db"])
    cursor = db.cursor()

    target_sync_test(target, input=StringIO(tap_output_a), finalize=True)
    cursor.execute(f"SELECT col_a FROM {test_tbl} ;")  # noqa: S608
    records = [res[0] for res in cursor.fetchall()]
    assert records == ["123"]

    tap_output_b = "\n".join(
        json.dumps(msg)
        for msg in [
            schema_msg,
            {"type": "RECORD", "stream": test_tbl, "record": {"col_a": "456"}},
        ]
    )
    target = SQLiteTarget(config=sqlite_target_test_config)
    target_sync_test(target, input=StringIO(tap_output_b), finalize=True)
    cursor.execute(f"SELECT col_a FROM {test_tbl} ;")  # noqa: S608
    records = [res[0] for res in cursor.fetchall()]
    assert records == ["456"]


class SQLiteTargetInMain(SQLiteTarget):
    namespace = "main"


@pytest.mark.parametrize(
    "target_class,state_namespace",
    [
        pytest.param(SQLiteTarget, "main", id="option"),
        pytest.param(SQLiteTargetInMain, None, id="plugin-namespace"),
    ],
)
def test_sqlite_target_state(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    target_class: type[SQLiteTarget],
    state_namespace: str | None,
):
    """Test that the target writes the state for each state ID to the destination."""
    db_path = tmp_path / "target.sqlite"

    def sync(state_id: str, bookmark: int) -> None:
        messages = [
            {
                "type": "SCHEMA",
                "stream": "users",
                "schema": {"properties": {"id": {"type": "integer"}}},
                "key_properties": ["id"],
            },
            {"type": "RECORD", "stream": "users", "record": {"id": bookmark}},
            {"type": "STATE", "value": {"bookmarks": {"users": {"id": bookmark}}}},
        ]
        target = target_class(
            config={"path_to_db": str(db_path)},
            state_id=state_id,
            state_namespace=state_namespace,
        )
        target_sync_test(
            target,
            input=StringIO("".join(f"{json.dumps(m)}\n" for m in messages)),
        )

    with caplog.at_level("INFO"):
        sync("a", 1)
        sync("a", 2)
        sync("b", 3)

    assert "Wrote state 'b' to main.state" in caplog.text

    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(
            sqlalchemy.text("SELECT state_id, state, updated_at FROM main.state"),
        ).all()

    assert {row.state_id: json.loads(row.state) for row in rows} == {
        "a": {"bookmarks": {"users": {"id": 2}}},
        "b": {"bookmarks": {"users": {"id": 3}}},
    }
    assert all(row.updated_at for row in rows)


def test_sqlite_target_read_state(tmp_path: Path):
    """Test that the target prints the states that an earlier run wrote."""
    db_path = tmp_path / "target.sqlite"
    config = {"path_to_db": str(db_path)}
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(config))
    dev_state = {"bookmarks": {"users": {"id": 1}}}
    prod_state = {"bookmarks": {"users": {"id": 2}}}

    def read_state() -> dict:
        result = CliRunner().invoke(
            SQLiteTarget.cli,
            ["--config", str(config_path), "--state-namespace", "main", "--read-state"],
        )
        assert result.exit_code == 0, result.output
        return json.loads(result.stdout)

    assert read_state() == {}
    with sqlite3.connect(db_path) as conn:
        assert conn.execute("SELECT name FROM sqlite_master").fetchall() == []

    target = SQLiteTarget(config=config, state_namespace="main")
    target.write_state("dev:users", dev_state)
    target.write_state("prod:users", prod_state)

    assert read_state() == {"dev:users": dev_state, "prod:users": prod_state}


def test_sqlite_target_write_state(tmp_path: Path):
    """Test that the target sets and deletes states from a state file."""
    db_path = tmp_path / "target.sqlite"
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps({"path_to_db": str(db_path)}))
    state = {"bookmarks": {"users": {"id": 1}}}

    def write_state(states: dict) -> None:
        state_path = tmp_path / "states.json"
        state_path.write_text(json.dumps(states))
        result = CliRunner().invoke(
            SQLiteTarget.cli,
            [
                "--config",
                str(config_path),
                "--state-namespace",
                "main",
                "--write-state",
                str(state_path),
            ],
        )
        assert result.exit_code == 0, result.output

    write_state({"dev:users": state, "prod:users": state})
    write_state({"dev:users": {}})

    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT state_id, state FROM state").fetchall()
    assert rows == [("prod:users", '{"bookmarks":{"users":{"id":1}}}')]


def test_sqlite_target_merge_state(tmp_path: Path):
    """Test that a merge load keeps the bookmarks of the streams that it skips."""
    db_path = tmp_path / "target.sqlite"
    config = {"path_to_db": str(db_path)}
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(config))
    input_path = tmp_path / "input.jsonl"
    state = {"bookmarks": {"users": {"id": 2}}}
    input_path.write_text(json.dumps({"type": "STATE", "value": state}))
    SQLiteTarget(config=config, state_namespace="main").write_state(
        "dev:tap-to-target",
        {"bookmarks": {"orders": {"id": 5}, "users": {"id": 1}}},
    )

    result = CliRunner().invoke(
        SQLiteTarget.cli,
        [
            "--config",
            str(config_path),
            "--input",
            str(input_path),
            "--state-id",
            "dev:tap-to-target",
            "--state-namespace",
            "main",
            "--merge-state",
        ],
    )

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == state
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT state_id, state FROM state").fetchall()
    assert rows == [
        ("dev:tap-to-target", '{"bookmarks":{"orders":{"id":5},"users":{"id":2}}}'),
    ]


class _TargetWithOwnInit(SQLiteTarget):
    def __init__(
        self,
        config: dict | None = None,
        *,
        parse_env_config: bool = False,
        validate_config: bool = True,
    ) -> None:
        super().__init__(
            config=config,
            parse_env_config=parse_env_config,
            validate_config=validate_config,
        )


@pytest.mark.parametrize(
    "target_class",
    [SQLiteTarget, _TargetWithOwnInit],
    ids=["sqlite", "own_init"],
)
def test_sqlite_target_state_options(
    tmp_path: Path,
    target_class: type[SQLiteTarget],
):
    """Test that a load stores the state as the state of the ID from the CLI."""
    db_path = tmp_path / "target.sqlite"
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps({"path_to_db": str(db_path)}))
    input_path = tmp_path / "input.jsonl"
    state = {"bookmarks": {"users": {"id": 1}}}
    input_path.write_text(json.dumps({"type": "STATE", "value": state}))

    result = CliRunner().invoke(
        target_class.cli,
        [
            "--config",
            str(config_path),
            "--input",
            str(input_path),
            "--state-id",
            "dev:users",
            "--state-namespace",
            "main",
        ],
    )

    assert result.exit_code == 0, result.output
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT state_id, state FROM state").fetchall()
    assert rows == [("dev:users", '{"bookmarks":{"users":{"id":1}}}')]


def _target_that_cannot_create_schemas(
    db_path: Path,
    *,
    schema_created_elsewhere: bool,
) -> SQLiteTarget:
    schema_checks = 0

    class Connector(SQLiteConnector):
        @override
        def schema_exists(self, schema_name: str) -> bool:
            # The first check runs before another pipeline can create the schema.
            nonlocal schema_checks
            schema_checks += 1
            return schema_created_elsewhere and schema_checks > 1

        @override
        def create_schema(self, schema_name: str) -> None:
            statement = f"CREATE SCHEMA {schema_name}"
            reason = Exception(f"schema {schema_name} cannot be created")
            raise sqlalchemy.exc.ProgrammingError(statement, None, reason)

    class Sink(SQLiteSink):
        connector_class = Connector

    class Target(SQLiteTarget):
        default_sink_class = Sink

    return Target(config={"path_to_db": str(db_path)}, state_namespace="main")


def test_sqlite_target_state_schema_created_by_parallel_run(tmp_path: Path):
    """Test that the state is written when a parallel run created the schema."""
    db_path = tmp_path / "target.sqlite"
    target = _target_that_cannot_create_schemas(db_path, schema_created_elsewhere=True)

    target.write_state("a", {"bookmarks": {"users": {"id": 1}}})

    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT state_id, state FROM state").fetchall()
    assert rows == [("a", '{"bookmarks":{"users":{"id":1}}}')]


def test_sqlite_target_state_schema_cannot_be_created(tmp_path: Path):
    """Test that the error is raised when the state schema does not exist."""
    target = _target_that_cannot_create_schemas(
        tmp_path / "target.sqlite",
        schema_created_elsewhere=False,
    )

    with pytest.raises(sqlalchemy.exc.ProgrammingError, match="cannot be created"):
        target.write_state("a", {"bookmarks": {"users": {"id": 1}}})
