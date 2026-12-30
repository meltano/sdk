"""Test map transformer."""

from __future__ import annotations

import copy
import datetime as dt
import io
import json
import logging
import sys
import typing as t
import uuid
from contextlib import redirect_stdout
from decimal import Decimal

import pytest
import time_machine
from typing_extensions import override

from singer_sdk.exceptions import MapExpressionError, StreamMapConfigError
from singer_sdk.mapper import PluginMapper, RemoveRecordTransform, md5
from singer_sdk.singerlib import Catalog
from singer_sdk.streams.core import Stream
from singer_sdk.tap_base import Tap
from singer_sdk.typing import (
    ArrayType,
    BooleanType,
    DateTimeType,
    DecimalType,
    IntegerType,
    ObjectType,
    OneOf,
    PropertiesList,
    Property,
    StringType,
)

if sys.version_info >= (3, 12):
    from typing import override  # noqa: ICN003
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from pathlib import Path

    from pytest_benchmark.fixture import BenchmarkFixture
    from pytest_snapshot.plugin import Snapshot

    from singer_sdk.helpers._batch import BatchConfig
    from singer_sdk.helpers.types import Context


@pytest.fixture
def stream_map_config() -> dict:
    return {"hash_seed": "super_secret_hash_seed"}


# Sample input


@pytest.fixture
def sample_catalog_dict() -> dict:
    repositories_schema = PropertiesList(
        Property("name", StringType),
        Property("owner_email", StringType),
        Property("description", StringType),
        Property("create_date", StringType),
    ).to_dict()
    foobars_schema = PropertiesList(
        Property("the", StringType),
        Property("brown", StringType),
    ).to_dict()
    singular_schema = PropertiesList(Property("foo", StringType)).to_dict()
    nested_jellybean_schema = PropertiesList(
        Property("id", IntegerType),
        Property(
            "custom_fields",
            ArrayType(
                ObjectType(
                    Property("id", IntegerType),
                    Property("value", OneOf(StringType, IntegerType, BooleanType)),
                ),
            ),
        ),
    ).to_dict()
    return {
        "streams": [
            {
                "stream": "repositories",
                "tap_stream_id": "repositories",
                "schema": repositories_schema,
            },
            {
                "stream": "foobars",
                "tap_stream_id": "foobars",
                "schema": foobars_schema,
            },
            {
                "stream": "singular",
                "tap_stream_id": "singular",
                "schema": singular_schema,
            },
            {
                "stream": "nested_jellybean",
                "tap_stream_id": "nested_jellybean",
                "schema": nested_jellybean_schema,
            },
        ],
    }


@pytest.fixture
def sample_catalog_obj(sample_catalog_dict) -> Catalog:
    return Catalog.from_dict(sample_catalog_dict)


@pytest.fixture
def sample_stream():
    return {
        "repositories": [
            {
                "name": "tap-something",
                "owner_email": "sample1@example.com",
                "description": "Comment A",
                "create_date": "2019-01-01",
            },
            {
                "name": "my-tap-something",
                "owner_email": "sample2@example.com",
                "description": "Comment B",
                "create_date": "2020-01-01",
            },
            {
                "name": "target-something",
                "owner_email": "sample3@example.com",
                "description": "Comment C",
                "create_date": "2021-01-01",
            },
            {
                "name": "not-atap",
                "owner_email": "sample4@example.com",
                "description": "Comment D",
                "create_date": "2022-01-01",
            },
        ],
        "foobars": [
            {"the": "quick"},
            {"brown": "fox"},
        ],
        "singular": [
            {"foo": "bar"},
        ],
        "nested_jellybean": [
            {
                "id": 123,
                "custom_fields": [
                    {"id": 1, "value": "abc"},
                    {"id": 2, "value": 1212},
                    {"id": 3, "value": None},
                ],
            },
            {
                "id": 124,
                "custom_fields": [
                    {"id": 1, "value": "foo"},
                    {"id": 2, "value": 9009},
                    {"id": 3, "value": True},
                ],
            },
        ],
    }


# Transform cases


@pytest.fixture
def transform_stream_maps():
    nested_jellybean_custom_field_1 = (
        'dict([(x["id"], x["value"]) for x in custom_fields]).get(1)'
    )
    nested_jellybean_custom_field_2 = (
        'int(dict([(x["id"], x["value"]) for x in custom_fields]).get(2)) '
        'if dict([(x["id"], x["value"]) for x in custom_fields]).get(2) '
        "else None"
    )
    nested_jellybean_custom_field_3 = (
        'bool(dict([(x["id"], x["value"]) for x in custom_fields]).get(3)) '
        'if dict([(x["id"], x["value"]) for x in custom_fields]).get(3) '
        "else None"
    )
    return {
        "repositories": {
            "repo_name": "_['name']",
            "email_domain": "owner_email.split('@')[1]",
            "email_hash": "md5(config['hash_seed'] + owner_email)",
            "description": "'[masked]'",
            "description2": "str('[masked]')",
            "create_year": "int(datetime.date.fromisoformat(create_date).year)",
            "int_test": "int('0')",
            "__else__": None,
        },
        "nested_jellybean": {
            "custom_fields": "__NULL__",
            "custom_field_1": nested_jellybean_custom_field_1,
            "custom_field_2": nested_jellybean_custom_field_2,
            "custom_field_3": nested_jellybean_custom_field_3,
        },
    }


@pytest.fixture
def transformed_result(stream_map_config):
    return {
        "repositories": [
            {
                "repo_name": "tap-something",
                "email_domain": "example.com",
                "email_hash": md5(
                    stream_map_config["hash_seed"] + "sample1@example.com",
                ),
                "description": "[masked]",
                "description2": "[masked]",
                "create_year": 2019,
                "int_test": 0,
            },
            {
                "repo_name": "my-tap-something",
                "email_domain": "example.com",
                "email_hash": md5(
                    stream_map_config["hash_seed"] + "sample2@example.com",
                ),
                "description": "[masked]",
                "description2": "[masked]",
                "create_year": 2020,
                "int_test": 0,
            },
            {
                "repo_name": "target-something",
                "email_domain": "example.com",
                "email_hash": md5(
                    stream_map_config["hash_seed"] + "sample3@example.com",
                ),
                "description": "[masked]",
                "description2": "[masked]",
                "create_year": 2021,
                "int_test": 0,
            },
            {
                "repo_name": "not-atap",
                "email_domain": "example.com",
                "email_hash": md5(
                    stream_map_config["hash_seed"] + "sample4@example.com",
                ),
                "description": "[masked]",
                "description2": "[masked]",
                "create_year": 2022,
                "int_test": 0,
            },
        ],
        "foobars": [  # should be unchanged
            {"the": "quick"},
            {"brown": "fox"},
        ],
        "singular": [{"foo": "bar"}],  # should be unchanged
        "nested_jellybean": [
            {
                "id": 123,
                "custom_field_1": "abc",
                "custom_field_2": 1212,
                "custom_field_3": None,
            },
            {
                "id": 124,
                "custom_field_1": "foo",
                "custom_field_2": 9009,
                "custom_field_3": True,
            },
        ],
    }


@pytest.fixture
def transformed_schemas():
    return {
        "repositories": PropertiesList(
            Property("repo_name", StringType),
            Property("email_domain", StringType),
            Property("email_hash", StringType),
            Property("description", StringType),
            Property("description2", StringType),
            Property("create_year", IntegerType),
            Property("int_test", IntegerType),
        ).to_dict(),
        "foobars": PropertiesList(
            Property("the", StringType),
            Property("brown", StringType),
        ).to_dict(),
        "singular": PropertiesList(
            Property("foo", StringType),
        ).to_dict(),
        "nested_jellybean": PropertiesList(
            Property("id", IntegerType),
            Property("custom_field_1", StringType),
            Property("custom_field_2", IntegerType),
            Property("custom_field_3", BooleanType),
        ).to_dict(),
    }


# Clone and alias case


@pytest.fixture
def clone_and_alias_stream_maps():
    return {
        "repositories": {"__alias__": "repositories_aliased"},
        "repositories_clone_1": {"__source__": "repositories"},
        "repositories_clone_2": {"__source__": "repositories"},
        "__else__": None,
    }


@pytest.fixture
def cloned_and_aliased_result(sample_stream):
    return {
        "repositories_aliased": sample_stream["repositories"],
        "repositories_clone_1": sample_stream["repositories"],
        "repositories_clone_2": sample_stream["repositories"],
    }


@pytest.fixture
def cloned_and_aliased_schemas():
    properties = PropertiesList(
        Property("name", StringType),
        Property("owner_email", StringType),
        Property("description", StringType),
        Property("create_date", StringType),
    ).to_dict()
    return {
        "repositories_aliased": properties,
        "repositories_clone_1": properties,
        "repositories_clone_2": properties,
    }


# Filter and alias cases


@pytest.fixture
def filter_stream_maps():
    return {
        "repositories": {
            "__filter__": ("'tap-' in name or 'target-' in name"),
            "name": "_['name']",
            "__else__": None,
        },
        "__else__": None,
    }


@pytest.fixture
def filter_stream_map_w_error(filter_stream_maps):
    result = copy.copy(filter_stream_maps)
    result["repositories"]["__filter__"] = "this should raise an er!ror"
    return result


@pytest.fixture
def filtered_result():
    return {
        "repositories": [
            {"name": "tap-something"},
            {"name": "my-tap-something"},
            {"name": "target-something"},
        ],
    }


@pytest.fixture
def filtered_schemas():
    return {"repositories": PropertiesList(Property("name", StringType)).to_dict()}


# Wildcard


@pytest.fixture
def wildcard_stream_maps():
    return {
        "*s": {
            "db_name": "'database'",
        },
    }


@pytest.fixture
def wildcard_result(sample_stream):
    return {
        "repositories": [
            {**record, "db_name": "database"}
            for record in sample_stream["repositories"]
        ],
        "foobars": [
            {**record, "db_name": "database"} for record in sample_stream["foobars"]
        ],
        "singular": sample_stream["singular"],
        "nested_jellybean": sample_stream["nested_jellybean"],
    }


@pytest.fixture
def wildcard_schemas():
    return {
        "repositories": PropertiesList(
            Property("name", StringType),
            Property("owner_email", StringType),
            Property("description", StringType),
            Property("create_date", StringType),
            Property("db_name", StringType),
        ).to_dict(),
        "foobars": PropertiesList(
            Property("the", StringType),
            Property("brown", StringType),
            Property("db_name", StringType),  # added
        ).to_dict(),
        "singular": PropertiesList(Property("foo", StringType)).to_dict(),  # unchanged
        "nested_jellybean": PropertiesList(  # unchanged
            Property("id", IntegerType),
            Property(
                "custom_fields",
                ArrayType(
                    ObjectType(
                        Property("id", IntegerType),
                        Property("value", OneOf(StringType, IntegerType, BooleanType)),
                    ),
                ),
            ),
        ).to_dict(),
    }


def test_map_transforms(
    sample_stream,
    sample_catalog_obj,
    transform_stream_maps,
    stream_map_config,
    transformed_result,
    transformed_schemas,
):
    _test_transform(
        "transform",
        stream_maps=transform_stream_maps,
        stream_map_config=stream_map_config,
        expected_result=transformed_result,
        expected_schemas=transformed_schemas,
        sample_stream=sample_stream,
        sample_catalog_obj=sample_catalog_obj,
    )


def test_uuid_transforms(
    sample_stream,
    sample_catalog_obj,
    stream_map_config,
):
    source_uuid = "123e4567-e89b-42d3-a456-426614174000"
    output, output_schemas = _run_transform(
        stream_maps={
            "singular": {
                "is_uuid": f"check_uuid('{source_uuid}')",
                "is_v4": f"check_uuid('{source_uuid}', version=4)",
                "is_v5": f"check_uuid('{source_uuid}', version=5)",
                "invalid_uuid": "check_uuid('invalid')",
                "non_string_uuid": "check_uuid(123)",
                "empty_uuid": "check_uuid('')",
                "none_uuid": "check_uuid(None)",
                "non_ascii_uuid": "check_uuid('☃')",
                "__else__": None,
            },
            "nested_jellybean": {"id": "uuid4()"},
        },
        stream_map_config=stream_map_config,
        sample_stream=sample_stream,
        sample_catalog_obj=sample_catalog_obj,
    )

    validation_record = output["singular"][0]
    generated_record = output["nested_jellybean"][0]
    generated_uuid = uuid.UUID(generated_record["id"])

    assert isinstance(generated_record["id"], str)
    assert generated_uuid.version == 4
    assert validation_record == {
        "is_uuid": True,
        "is_v4": True,
        "is_v5": False,
        "invalid_uuid": False,
        "non_string_uuid": False,
        "empty_uuid": False,
        "none_uuid": False,
        "non_ascii_uuid": False,
    }
    assert json.loads(json.dumps(generated_record)) == generated_record
    assert (
        output_schemas["singular"]
        == PropertiesList(
            Property("is_uuid", BooleanType),
            Property("is_v4", BooleanType),
            Property("is_v5", BooleanType),
            Property("invalid_uuid", BooleanType),
            Property("non_string_uuid", BooleanType),
            Property("empty_uuid", BooleanType),
            Property("none_uuid", BooleanType),
            Property("non_ascii_uuid", BooleanType),
        ).to_dict()
    )
    assert (
        output_schemas["nested_jellybean"]["properties"]["id"]
        == (Property("id", StringType).to_dict()["id"])
    )


def test_clone_and_alias_transforms(
    sample_stream,
    sample_catalog_obj,
    clone_and_alias_stream_maps,
    stream_map_config,
    cloned_and_aliased_result,
    cloned_and_aliased_schemas,
):
    _test_transform(
        "clone_and_alias",
        stream_maps=clone_and_alias_stream_maps,
        stream_map_config=stream_map_config,
        expected_result=cloned_and_aliased_result,
        expected_schemas=cloned_and_aliased_schemas,
        sample_stream=sample_stream,
        sample_catalog_obj=sample_catalog_obj,
    )


def test_filter_transforms(
    sample_stream,
    sample_catalog_obj,
    filter_stream_maps,
    stream_map_config,
    filtered_result,
    filtered_schemas,
):
    _test_transform(
        "filter",
        stream_maps=filter_stream_maps,
        stream_map_config=stream_map_config,
        expected_result=filtered_result,
        expected_schemas=filtered_schemas,
        sample_stream=sample_stream,
        sample_catalog_obj=sample_catalog_obj,
    )


def test_filter_transforms_w_error(
    sample_stream,
    sample_catalog_obj,
    filter_stream_map_w_error,
    stream_map_config,
    filtered_result,
    filtered_schemas,
):
    with pytest.raises(MapExpressionError):
        _test_transform(
            "filter",
            stream_maps=filter_stream_map_w_error,
            stream_map_config=stream_map_config,
            expected_result=filtered_result,
            expected_schemas=filtered_schemas,
            sample_stream=sample_stream,
            sample_catalog_obj=sample_catalog_obj,
        )


def test_wildcard_transforms(
    sample_stream,
    sample_catalog_obj,
    wildcard_stream_maps,
    stream_map_config,
    wildcard_result,
    wildcard_schemas,
):
    _test_transform(
        "wildcard",
        stream_maps=wildcard_stream_maps,
        stream_map_config=stream_map_config,
        expected_result=wildcard_result,
        expected_schemas=wildcard_schemas,
        sample_stream=sample_stream,
        sample_catalog_obj=sample_catalog_obj,
    )


def _run_transform(
    *,
    stream_maps: dict,
    stream_map_config: dict,
    sample_stream: dict,
    sample_catalog_obj: Catalog,
):
    output: dict[str, list[dict]] = {}
    output_schemas = {}
    logger = logging.getLogger()
    mapper = PluginMapper(
        plugin_config={
            "stream_maps": stream_maps,
            "stream_map_config": stream_map_config,
        },
        logger=logger,
    )
    mapper.register_raw_streams_from_catalog(sample_catalog_obj)

    for stream_name, stream in sample_stream.items():
        for stream_map in mapper.stream_maps[stream_name]:
            if isinstance(stream_map, RemoveRecordTransform):
                logger.info("Skipping ignored stream '%s'", stream_name)
                continue
            output_schemas[stream_map.stream_alias] = stream_map.transformed_schema
            output[stream_map.stream_alias] = []
            for record in stream:
                result = stream_map.transform(record)
                if result is None:
                    """Filter out record"""
                    continue

                output[stream_map.stream_alias].append(result)
    return output, output_schemas


def _test_transform(
    test_name: str,
    *,
    stream_maps,
    stream_map_config,
    expected_result,
    expected_schemas,
    sample_stream,
    sample_catalog_obj,
):
    output, output_schemas = _run_transform(
        stream_maps=stream_maps,
        stream_map_config=stream_map_config,
        sample_stream=sample_stream,
        sample_catalog_obj=sample_catalog_obj,
    )

    assert set(expected_schemas.keys()) == set(output_schemas.keys()), (
        f"Failed `{test_name}` schema test. "
        f"'{set(expected_schemas.keys()) - set(output_schemas.keys())}' "
        "schemas not found. "
        f"'{set(output_schemas.keys()) - set(expected_schemas.keys())}' "
        "schemas not expected. "
    )
    for expected_schema_name, expected_schema in expected_schemas.items():
        output_schema = output_schemas[expected_schema_name]
        assert expected_schema == output_schema, (
            f"Failed '{test_name}' schema test. Generated schema was "
            f"{json.dumps(output_schema, indent=2)}"
        )

    assert expected_result == output, (
        f"Failed '{test_name}' record result test. "
        f"Generated output was {json.dumps(output, indent=2)}"
    )


class CustomObj:
    def __init__(self, value: str):
        self.value = value

    @override
    def __str__(self) -> str:
        return f"obj-{self.value}"


class MappedStream(Stream):
    """A stream to be mapped."""

    name = "mystream"
    schema = PropertiesList(
        Property("email", StringType, required=True),
        Property("count", IntegerType),
        Property(
            "user",
            ObjectType(
                Property("id", IntegerType()),
                Property(
                    "sub",
                    ObjectType(
                        Property("num", IntegerType()),
                        Property("custom_obj", StringType),
                    ),
                ),
                Property("some_numbers", ArrayType(DecimalType())),
            ),
        ),
        Property("joined_at", DateTimeType),
    ).to_dict()

    @override
    def get_records(self, context: Context | None) -> t.Generator[dict, None, None]:
        yield {
            "email": "alice@example.com",
            "count": 21,
            "user": {
                "id": 1,
                "sub": {"num": 1, "custom_obj": CustomObj("hello")},
                "some_numbers": [Decimal("3.14"), Decimal("2.718")],
            },
            "joined_at": "2022-01-01T00:00:00Z",
        }
        yield {
            "email": "bob@example.com",
            "count": 13,
            "user": {
                "id": 2,
                "sub": {"num": 2, "custom_obj": CustomObj("world")},
                "some_numbers": [Decimal("10.32"), Decimal("1.618")],
            },
            "joined_at": "2022-01-01T00:00:00Z",
        }
        yield {
            "email": "charlie@example.com",
            "count": 19,
            "user": {
                "id": 3,
                "sub": {"num": 3, "custom_obj": CustomObj("hello")},
                "some_numbers": [Decimal("1.414"), Decimal("1.732")],
            },
            "joined_at": "2022-01-01T00:00:00Z",
        }

    @override
    def get_batches(self, batch_config: BatchConfig, context: Context | None = None):
        yield batch_config.encoding, ["file:///tmp/stream.json.gz"]


class MappedTap(Tap):
    """A tap with mapped streams."""

    name = "tap-mapped"

    @override
    def discover_streams(self) -> list[Stream]:
        """Discover streams."""
        return [MappedStream(self)]


@time_machine.travel(
    dt.datetime(2022, 1, 1, tzinfo=dt.timezone.utc),
    tick=False,
)
@pytest.mark.snapshot
@pytest.mark.parametrize(
    "stream_maps,config,snapshot_name",
    [
        pytest.param(
            {},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "no_map.jsonl",
            id="no_map",
        ),
        pytest.param(
            {
                "mystream": {
                    "email_hash": "md5(email)",
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "keep_all_fields.jsonl",
            id="keep_all_fields",
        ),
        pytest.param(
            {
                "mystream": {
                    "email_hash": "md5(email)",
                    "email_hash_sha256": "sha256(email)",
                    "fixed_count": "int(count-1)",
                    "__else__": None,
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "only_mapped_fields.jsonl",
            id="only_mapped_fields",
        ),
        pytest.param(
            {
                "mystream": {
                    "email_hash": "md5(email)",
                    "fixed_count": "int(count-1)",
                    "__else__": "__NULL__",
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "only_mapped_fields_null_string.jsonl",
            id="only_mapped_fields_null_string",
        ),
        pytest.param(
            {
                "mystream": {
                    "email_hash": "md5(email)",
                    "__key_properties__": ["email_hash"],
                    "__else__": None,
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "changed_key_properties.jsonl",
            id="changed_key_properties",
        ),
        pytest.param(
            {"mystream": None, "sourced_stream_1": {"__source__": "mystream"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "sourced_stream_1.jsonl",
            id="sourced_stream_1",
        ),
        pytest.param(
            {"mystream": "__NULL__", "sourced_stream_1": {"__source__": "mystream"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "sourced_stream_1_null_string.jsonl",
            id="sourced_stream_1_null_string",
        ),
        pytest.param(
            {"sourced_stream_2": {"__source__": "mystream"}, "__else__": None},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "sourced_stream_2.jsonl",
            id="sourced_stream_2",
        ),
        pytest.param(
            {"mystream": {"__alias__": "aliased_stream"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "aliased_stream.jsonl",
            id="aliased_stream",
        ),
        pytest.param(
            {"mystream": {"__alias__": "aliased_stream"}},
            {
                "flattening_enabled": False,
                "flattening_max_depth": 0,
                "batch_config": {
                    "encoding": {"format": "jsonl", "compression": "gzip"},
                    "storage": {"root": "file:///tmp"},
                },
            },
            "aliased_stream_batch.jsonl",
            id="aliased_stream_batch",
        ),
        pytest.param(
            {"mystream": {"__alias__": "aliased.stream"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "aliased_stream_not_expr.jsonl",
            id="aliased_stream_not_expr",
        ),
        pytest.param(
            {"mystream": {"__alias__": "'__stream_name__'"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "aliased_stream_quoted.jsonl",
            id="aliased_stream_quoted",
        ),
        pytest.param(
            {"mystream": {"source_table": "__stream_name__"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "builtin_variable_stream_name.jsonl",
            id="builtin_variable_stream_name",
        ),
        pytest.param(
            {"mystream": {"__alias__": "'aliased_' + __stream_name__"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "builtin_variable_stream_name_alias.jsonl",
            id="builtin_variable_stream_name_alias",
        ),
        pytest.param(
            {"mystream": {"__alias__": "__stream_name__.upper()"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "builtin_variable_stream_name_alias_expr.jsonl",
            id="builtin_variable_stream_name_alias_expr",
        ),
        pytest.param(
            {
                "mystream": {
                    "__alias__": "'aliased'",
                    "stream_name": "__stream_name__",
                    "original_stream_name": "__original_stream_name__",
                }
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "builtin_variable_original_stream_name_alias.jsonl",
            id="builtin_variable_original_stream_name_alias",
        ),
        pytest.param(
            {
                "mystream": {
                    "stream_name": "__stream_name__",
                    "original_stream_name": "__original_stream_name__",
                }
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "builtin_variable_original_stream_name_no_alias.jsonl",
            id="builtin_variable_original_stream_name_no_alias",
        ),
        pytest.param(
            {
                "mystream": {
                    "email": "self.upper()",
                    "__else__": None,
                }
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "builtin_variable_self.jsonl",
            id="builtin_variable_self",
        ),
        pytest.param(
            {
                "mystream": {
                    "email": "_['email'].upper()",
                    "__else__": None,
                }
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "builtin_variable_underscore.jsonl",
            id="builtin_variable_underscore",
        ),
        pytest.param(
            {},
            {"flattening_enabled": True, "flattening_max_depth": 0},
            "flatten_depth_0.jsonl",
            id="flatten_depth_0",
        ),
        pytest.param(
            {},
            {"flattening_enabled": True, "flattening_max_depth": 1},
            "flatten_depth_1.jsonl",
            id="flatten_depth_1",
        ),
        pytest.param(
            {},
            {"flattening_enabled": True, "flattening_max_depth": 2},
            "flatten_all.jsonl",
            id="flatten_all",
        ),
        pytest.param(
            {},
            {
                "flattening_enabled": True,
                "flattening_max_depth": 2,
                "flattening_separator": ".",
            },
            "flatten_all_with_dot_separator.jsonl",
            id="flatten_all_with_dot_separator",
        ),
        pytest.param(
            {
                "mystream": {
                    "email_hash": "md5(email)",
                    "__key_properties__": ["email_hash"],
                },
            },
            {"flattening_enabled": True, "flattening_max_depth": 10},
            "map_and_flatten.jsonl",
            id="map_and_flatten",
        ),
        pytest.param(
            {
                "mystream": {
                    "email": None,
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "drop_property.jsonl",
            id="drop_property",
        ),
        pytest.param(
            {"mystream": {"email": "__NULL__"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "drop_property_null_string.jsonl",
            id="drop_property_null_string",
        ),
        pytest.param(
            {
                "mystream": {
                    "count": "count",
                    "__else__": None,
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "non_pk_passthrough.jsonl",
            id="non_pk_passthrough",
        ),
        pytest.param(
            {
                "mystream": {
                    "_data": "record",
                    "__else__": None,
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "record_to_column.jsonl",
            id="record_to_column",
        ),
        pytest.param(
            {
                "mystream": {
                    "cc": "fake.credit_card_number()",
                    "__else__": None,
                },
            },
            {
                "flattening_enabled": False,
                "flattening_max_depth": 0,
                "faker_config": {
                    "locale": "en_US",
                    "seed": 123456,
                },
            },
            "fake_credit_card_number.jsonl",
            id="fake_credit_card_number",
        ),
        pytest.param(
            {
                "mystream": {
                    "email": "fake.seed_instance(email) or fake.email()",
                    "__else__": None,
                },
            },
            {
                "flattening_enabled": False,
                "flattening_max_depth": 0,
                "faker_config": {
                    "locale": "en_US",
                },
            },
            "fake_email_seed_instance.jsonl",
            id="fake_email_seed_instance",
        ),
        pytest.param(
            {
                "mystream": {
                    "joined_date": "datetime.datetime.fromisoformat(joined_at).date()",
                    "joined_timestamp": "float(datetime.datetime.fromisoformat(joined_at).timestamp())",  # noqa: E501
                    "some_datetime": "datetime.datetime.fromisoformat(config['some_date_string'])",  # noqa: E501
                },
            },
            {
                "stream_map_config": {
                    "some_date_string": "2024-10-10T10:10:10Z",
                },
            },
            "dates.jsonl",
            id="dates",
        ),
        pytest.param(
            {
                "mystream": {
                    "user": "json.dumps(user, default=str)",
                },
            },
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "json_dumps.jsonl",
            id="json_dumps",
        ),
        pytest.param(
            {"mystream": {"__filter__": "count < 20"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "filter_records.jsonl",
            id="filter_records",
        ),
        pytest.param(
            {"mystream": {"__filter__": "bool(count < 20)"}},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "filter_records_cast_to_bool.jsonl",
            id="filter_records_cast_to_bool",
        ),
        pytest.param(
            {"mystream": "__NULL__"},
            {"flattening_enabled": False, "flattening_max_depth": 0},
            "remove_stream.jsonl",
            id="remove_stream",
        ),
    ],
)
def test_mapped_stream(
    snapshot: Snapshot,
    snapshot_dir: Path,
    stream_maps: dict,
    config: dict,
    snapshot_name: str,
):
    snapshot.snapshot_dir = snapshot_dir.joinpath("mapped_stream")

    tap = MappedTap(
        config={
            "emit_activate_version_messages": True,
            "stream_maps": stream_maps,
            **config,
        },
        validate_config=True,
    )
    buf = io.StringIO()
    with redirect_stdout(buf):
        tap.sync_all()

    buf.seek(0)
    snapshot.assert_match(buf.read(), snapshot_name)


def test_deselected_stream_with_key_properties_and_map():
    tap = MappedTap(
        config={"stream_maps": {"mystream": {"email_hash": "md5(email)"}}},
        setup_mapper=False,
    )

    tap.catalog["mystream"].key_properties = ["email"]
    tap.catalog["mystream"].metadata[()].selected = False

    tap.setup_mapper()


def test_bench_simple_map_transforms(
    benchmark: BenchmarkFixture,
    sample_stream: dict[str, list[dict[str, t.Any]]],
    sample_catalog_dict: dict,
    transform_stream_maps: dict,
    stream_map_config: dict,
):
    """Run benchmark tests using the "repositories" stream."""
    stream_size_scale = 1000

    repositories_catalog = {
        "streams": [
            x
            for x in sample_catalog_dict["streams"]
            if x["tap_stream_id"] == "repositories"
        ],
    }

    repositories_sample_stream = {
        "repositories": sample_stream["repositories"] * stream_size_scale,
    }
    repositories_transform_stream_maps = {
        "repositories": transform_stream_maps["repositories"],
    }
    repositories_sample_catalog_obj = Catalog.from_dict(repositories_catalog)
    benchmark(
        _run_transform,
        stream_maps=repositories_transform_stream_maps,
        stream_map_config=stream_map_config,
        sample_stream=repositories_sample_stream,
        sample_catalog_obj=repositories_sample_catalog_obj,
    )


def _bulk_alias_mapper(stream_map: dict) -> PluginMapper:
    """Build a mapper for the bulk-aliasing tests.

    Args:
        stream_map: Stream map config for the ``users`` stream.

    Returns:
        A registered plugin mapper.
    """
    schema = {
        "type": "object",
        "properties": {
            "userId": {"type": "integer"},
            "firstName": {"type": "string"},
            "lastName": {"type": "string"},
            "age": {"type": "integer"},
        },
        "required": ["userId", "firstName"],
    }
    catalog = Catalog.from_dict(
        {
            "streams": [
                {
                    "stream": "users",
                    "tap_stream_id": "users",
                    "schema": schema,
                    "key_properties": ["userId"],
                },
            ],
        },
    )
    mapper = PluginMapper(
        plugin_config={"stream_maps": {"users": stream_map}, "stream_map_config": {}},
        logger=logging.getLogger(),
    )
    mapper.register_raw_streams_from_catalog(catalog)
    return mapper


def test_bulk_property_aliasing_with_map():
    """`__map__` renames properties in records, schema, required and keys."""
    mapper = _bulk_alias_mapper(
        {
            "__map__": (
                "''.join('_' + c.lower() if c.isupper() else c "
                "for c in __property_name__)"
            ),
        },
    )
    stream_map = mapper.stream_maps["users"][0]
    assert stream_map.transform(
        {"userId": 1, "firstName": "A", "lastName": "B", "age": 3},
    ) == {"user_id": 1, "first_name": "A", "last_name": "B", "age": 3}
    assert set(stream_map.transformed_schema["properties"]) == {
        "user_id",
        "first_name",
        "last_name",
        "age",
    }
    assert stream_map.transformed_schema["required"] == ["user_id", "first_name"]
    assert stream_map.transformed_key_properties == ["user_id"]


def test_bulk_property_aliasing_with_filter_and_explicit_mapping():
    """`__map_filter__` limits renaming; explicit mappings win."""
    mapper = _bulk_alias_mapper(
        {
            "__map__": "__property_name__.lower()",
            "__map_filter__": ["*Name"],
            "firstName": "firstName.upper()",
        },
    )
    stream_map = mapper.stream_maps["users"][0]
    assert stream_map.transform(
        {"userId": 1, "firstName": "a", "lastName": "b", "age": 3},
    ) == {"userId": 1, "firstName": "A", "lastname": "b", "age": 3}


def test_bulk_property_aliasing_collision_is_an_error():
    """Renaming two properties to the same name is a config error."""
    with pytest.raises(StreamMapConfigError, match="collides"):
        _bulk_alias_mapper({"__map__": "'same'"})


def test_map_filter_without_map_is_an_error():
    """`__map_filter__` on its own is a config error."""
    with pytest.raises(StreamMapConfigError, match="__map_filter__"):
        _bulk_alias_mapper({"__map_filter__": ["*Name"]})


def test_bulk_aliasing_rename_chain():
    """Rename chains keep every renamed property."""
    mapper = _bulk_alias_mapper(
        {
            "__map__": (
                "{'userId': 'firstName', 'firstName': 'lastName',"
                " 'lastName': 'surname'}"
                ".get(__property_name__, __property_name__)"
            ),
        },
    )
    stream_map = mapper.stream_maps["users"][0]
    result = stream_map.transform(
        {"userId": 1, "firstName": "A", "lastName": "B", "age": 3},
    )
    assert result == {"firstName": 1, "lastName": "A", "surname": "B", "age": 3}
    assert set(stream_map.transformed_schema["properties"]) == {
        "firstName",
        "lastName",
        "surname",
        "age",
    }


def test_bulk_aliasing_explicit_output_wins():
    """A source with an explicit mapping is not also bulk-renamed."""
    mapper = _bulk_alias_mapper(
        {"__map__": "__property_name__.lower()", "given_name": "firstName"},
    )
    stream_map = mapper.stream_maps["users"][0]
    result = stream_map.transform(
        {"userId": 1, "firstName": "A", "lastName": "B", "age": 3},
    )
    assert result == {
        "userid": 1,
        "firstName": "A",
        "given_name": "A",
        "lastname": "B",
        "age": 3,
    }


def test_bulk_aliasing_null_map_is_an_error():
    """`__map__: null` is invalid config, not a silent no-op."""
    with pytest.raises(StreamMapConfigError, match="must be a string"):
        _bulk_alias_mapper({"__map__": None})


def test_bulk_aliasing_else_null_keeps_filtered_key_and_required():
    """Filtered-out keys survive `__else__: null`; renamed required kept."""
    mapper = _bulk_alias_mapper(
        {
            "__else__": None,
            "__map__": "__property_name__.lower()",
            "__map_filter__": ["firstName"],
        },
    )
    stream_map = mapper.stream_maps["users"][0]
    assert stream_map.transform(
        {"userId": 1, "firstName": "A", "lastName": "B", "age": 3},
    ) == {"userId": 1, "firstname": "A"}
    assert set(stream_map.transformed_schema["properties"]) == {
        "userId",
        "firstname",
    }
    assert set(stream_map.transformed_schema["required"]) == {
        "userId",
        "firstname",
    }
