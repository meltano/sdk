"""Stream Mapper classes.

Mappers allow inline stream transformation, filtering, aliasing, and duplication.
"""

from __future__ import annotations

__lazy_modules__ = {
    "ast",
    "collections",
    "copy",
    "datetime",
    "faker",
    "fnmatch",
    "hashlib",
    "importlib.util",
    "json",
    "singer_sdk.exceptions",
    "singer_sdk.helpers._catalog",
    "singer_sdk.helpers._flattening",
    "singer_sdk.singerlib.catalog",
    "singer_sdk.singerlib.types",
    "singer_sdk.typing",
    "uuid",
}

import abc
import ast
import collections
import copy
import datetime as dt
import fnmatch
import hashlib
import importlib.util
import json
import logging
import sys
import typing as t
import uuid

import simpleeval

import singer_sdk.typing as th
from singer_sdk.exceptions import MapExpressionError, StreamMapConfigError
from singer_sdk.helpers._catalog import get_selected_schema
from singer_sdk.helpers._flattening import (
    flatten_record,
    flatten_schema,
    get_flattening_options,
)

if sys.version_info >= (3, 12):
    from typing import override  # noqa: ICN003
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from faker import Faker

    from singer_sdk.helpers._flattening import FlatteningOptions
    from singer_sdk.singerlib.catalog import Catalog
    from singer_sdk.singerlib.types import KeyProperties


MAPPER_ELSE_OPTION = "__else__"
MAPPER_FILTER_OPTION = "__filter__"
MAPPER_SOURCE_OPTION = "__source__"
MAPPER_ALIAS_OPTION = "__alias__"
MAPPER_KEY_PROPERTIES_OPTION = "__key_properties__"
MAPPER_MAP_OPTION = "__map__"
MAPPER_MAP_FILTER_OPTION = "__map_filter__"
NULL_STRING = "__NULL__"

logger = logging.getLogger(__name__)


def md5(string: str) -> str:
    """Digest a string using MD5. This is a function for inline calculations.

    Args:
        string: String to digest.

    Returns:
        A string digested into MD5.
    """
    return hashlib.md5(string.encode("utf-8")).hexdigest()  # noqa: S324


def sha256(string: str) -> str:
    """Digest a string using SHA256. This is a function for inline calculations.

    Args:
        string: String to digest.

    Returns:
        A string digested into SHA256.
    """
    return hashlib.sha256(string.encode("utf-8")).hexdigest()


def uuid4() -> str:
    """Generate a random UUID for use in a stream map expression.

    Returns:
        The string representation of a random version 4 UUID.
    """
    return str(uuid.uuid4())


def check_uuid(value: object, version: int | None = None) -> bool:
    """Check whether a value is a valid UUID string.

    Args:
        value: Value to validate.
        version: Optional UUID version to require.

    Returns:
        Whether the value is a valid UUID string of the requested version.
    """
    if not isinstance(value, str):
        return False

    try:
        parsed = uuid.UUID(value)
    except ValueError:
        return False

    return version is None or parsed.version == version


StreamMapsDict: t.TypeAlias = dict[str, str | dict | None]


class StreamMap(abc.ABC):
    """Abstract base class for all map classes."""

    def __init__(
        self,
        stream_alias: str,
        raw_schema: dict,
        key_properties: KeyProperties | None,
        flattening_options: FlatteningOptions | None,
    ) -> None:
        """Initialize mapper.

        Args:
            stream_alias: Stream name.
            raw_schema: Original stream JSON schema.
            key_properties: Primary key of the source stream.
            flattening_options: Flattening options, or None to skip flattening.
        """
        self.stream_alias = stream_alias
        self.raw_schema = copy.deepcopy(raw_schema)
        self.raw_key_properties = key_properties
        self.transformed_schema = raw_schema
        self.transformed_key_properties = key_properties
        self.flattening_options = flattening_options
        if self.flattening_enabled:
            self.transformed_schema = self.flatten_schema(self.transformed_schema)

    @property
    def flattening_enabled(self) -> bool:
        """True if flattening is enabled for this stream map.

        Returns:
            True if flattening is enabled, otherwise False.
        """
        return (
            self.flattening_options is not None
            and self.flattening_options.enabled
            and self.flattening_options.max_level > 0
        )

    def flatten_record(self, record: dict) -> dict:
        """If flattening is enabled, flatten a record and return the result.

        If flattening is disabled, the original record will be returned.

        Args:
            record: An individual record dictionary in a stream.

        Returns:
            A new dictionary representing the flattened record.
        """
        if not self.flattening_options or not self.flattening_enabled:
            return record

        return flatten_record(
            record,
            flattened_schema=self.transformed_schema,
            max_level=self.flattening_options.max_level,
            separator=self.flattening_options.separator,
            max_key_length=self.flattening_options.max_key_length,
        )

    def flatten_schema(self, raw_schema: dict) -> dict:
        """Flatten the provided schema.

        Args:
            raw_schema: The raw schema to flatten.

        Returns:
            The flattened version of the schema.
        """
        if not self.flattening_options or not self.flattening_enabled:
            return raw_schema

        return flatten_schema(
            raw_schema,
            separator=self.flattening_options.separator,
            max_level=self.flattening_options.max_level,
            max_key_length=self.flattening_options.max_key_length,
        )

    @abc.abstractmethod
    def transform(self, record: dict) -> dict | None:
        """Transform a record and return the result.

        Record flattening will also be performed, if enabled.

        Subclasses should call the super().transform(record) after any other custom
        transforms are performed.

        Args:
            record: An individual record dictionary in a stream.

        Returns:
            A new dictionary representing a transformed record.
        """
        return self.flatten_record(record)

    @abc.abstractmethod
    def get_filter_result(self, record: dict) -> bool:
        """Exclude records from a stream.

        Args:
            record: An individual record dictionary in a stream.

        Return:
            True to include the record or False to exclude.

        Raises:
            NotImplementedError: If the derived class doesn't override this method.
        """
        raise NotImplementedError


class DefaultStreamMap(StreamMap):
    """Abstract base class for default maps which do not require custom config."""


class RemoveRecordTransform(DefaultStreamMap):
    """Default mapper which simply excludes any records."""

    @override
    def transform(self, record: dict) -> None:
        """Return None (always exclude).

        Args:
            record: An individual record dictionary in a stream.
        """
        _ = record  # Drop the record

    @override
    def get_filter_result(self, record: dict) -> bool:
        """Exclude all records.

        Args:
            record: An individual record dictionary in a stream.

        Returns:
            Always `False`.
        """
        return False


class SameRecordTransform(DefaultStreamMap):
    """Default mapper which simply returns the original records."""

    @override
    def transform(self, record: dict) -> dict | None:
        """Return original record unchanged.

        Args:
            record: An individual record dictionary in a stream.

        Returns:
            The original record unchanged.
        """
        return super().transform(record)

    @override
    def get_filter_result(self, record: dict) -> bool:
        """Return True (always include).

        Args:
            record: An individual record dictionary in a stream.

        Returns:
            Always `True`.
        """
        return True


class _MapperEval(simpleeval.EvalWithCompoundTypes):
    """Evaluator for stream map expressions.

    Overrides ``_check_disallowed_items`` to skip the per-AST-node safety check
    added in simpleeval 1.0.5 (CVE-2026-32640).  Safety is preserved by:

    - all module objects in ``functions`` being wrapped in
      ``simpleeval.ModuleWrapper`` before being passed here;
    - ``_eval_attribute`` still raising ``FeatureNotAvailable`` when a bare
      ``types.ModuleType`` leaks through an attribute chain; and
    - ``_eval_call`` still rejecting ``DISALLOW_FUNCTIONS`` callables.

    Singer records are JSON-serializable and cannot carry raw module objects
    through the ``names`` dict, so the redundant container scan is safe to elide.
    """

    @override
    def _check_disallowed_items(self, item: t.Any) -> None:
        return

    @override
    def _eval(self, node: ast.AST) -> t.Any:
        try:
            handler = self.nodes[type(node)]  # ty:ignore[not-subscriptable]
        except KeyError:
            msg = f"Sorry, {type(node).__name__} is not available in this evaluator"
            raise simpleeval.FeatureNotAvailable(msg) from None

        return handler(node)

    @override
    def _eval_name(self, node: ast.Name) -> t.Any:
        try:
            # This happens at least for slicing
            # This is a safe thing to do because it is impossible
            # that there is a true expression assigning to none
            # (the compiler rejects it, so you can't even
            # pass that to ast.parse)
            val = self.names[node.id]
            self._check_disallowed_items(val)
        except (TypeError, KeyError):
            pass
        else:
            return val

        if callable(self.names):
            try:
                val = self.names(node)
                self._check_disallowed_items(val)
            except simpleeval.NameNotDefined:
                pass
            else:
                return val

        elif not hasattr(self.names, "__getitem__"):
            msg = f'Trying to use name (variable) "{node.id}" when no "names" defined for evaluator'  # noqa: E501
            raise simpleeval.InvalidExpression(msg)

        if node.id in self.functions:
            val = self.functions[node.id]
            self._check_disallowed_items(val)
            return val

        raise simpleeval.NameNotDefined(node.id, self.expr)


class CustomStreamMap(StreamMap):
    """Defines transformation logic for a singer stream map."""

    def __init__(
        self,
        stream_alias: str,
        map_config: dict,
        faker_config: dict,
        raw_schema: dict,
        key_properties: KeyProperties | None,
        map_transform: dict,
        flattening_options: FlatteningOptions | None,
        *,
        stream_name: str | None = None,
    ) -> None:
        """Initialize mapper.

        Args:
            stream_alias: Stream alias.
            map_config: Stream map configuration.
            faker_config: Faker configuration.
            raw_schema: Original stream's JSON schema.
            key_properties: Primary key of the source stream.
            map_transform: Dictionary of transformations to apply to the stream.
            flattening_options: Flattening options, or None to skip flattening.
            stream_name: Stream name.
        """
        super().__init__(
            stream_alias=stream_alias,
            raw_schema=raw_schema,
            key_properties=key_properties,
            flattening_options=flattening_options,
        )

        self.map_config = map_config
        self.faker_config = faker_config
        self.stream_name = stream_name

        self._transform_fn: t.Callable[[dict], dict | None]
        self._filter_fn: t.Callable[[dict], bool]
        self.expr_evaluator: simpleeval.EvalWithCompoundTypes = _MapperEval(
            functions=self.functions,
        )
        self.fake = self._init_faker_instance()
        (
            self._filter_fn,
            self._transform_fn,
            self.transformed_schema,
        ) = self._init_functions_and_schema(stream_map=map_transform)

    @override
    def transform(self, record: dict) -> dict | None:
        """Return a transformed record.

        Args:
            record: An individual record dictionary in a stream.

        Returns:
            The transformed record.
        """
        transformed_record = self._transform_fn(record)
        return super().transform(transformed_record) if transformed_record else None

    @override
    def get_filter_result(self, record: dict) -> bool:
        """Return True to include or False to exclude.

        Args:
            record: An individual record dictionary in a stream.

        Returns:
            Boolean flag for record selection.
        """
        return self._filter_fn(record)

    @property
    def functions(self) -> dict[str, t.Callable]:
        """Available transformation functions."""
        funcs: dict[str, t.Any] = dict(simpleeval.DEFAULT_FUNCTIONS)
        funcs["md5"] = md5
        funcs["sha256"] = sha256
        funcs["datetime"] = simpleeval.ModuleWrapper(dt)
        funcs["bool"] = bool
        funcs["json"] = simpleeval.ModuleWrapper(json)
        funcs["uuid4"] = uuid4
        funcs["check_uuid"] = check_uuid
        return funcs

    def _eval(
        self,
        expr: str,
        expr_parsed: ast.stmt,
        record: dict,
        property_name: str | None,
    ) -> str | int | float:
        """Solve an expression.

        Args:
            expr: String expression to evaluate (used to raise human readable errors).
            expr_parsed: Parsed expression abstract syntax tree.
            record: Individual stream record.
            property_name: Name of property to transform in the record.

        Returns:
            Evaluated expression.

        Raises:
            MapExpressionError: If the mapping expression failed to evaluate.
        """
        names = record.copy()  # Start with names from record properties
        names["_"] = record  # Add a shorthand alias in case of reserved words in names
        names["record"] = record  # ...and a longhand alias
        names["config"] = self.map_config  # Allow map config access within transform
        names["__stream_name__"] = self.stream_alias  # Access stream name in transform

        # Stream name (prior to aliasing, if applicable)
        names["__original_stream_name__"] = self.stream_name

        if self.fake:
            names["fake"] = self.fake

        if property_name and property_name in record:
            # Allow access to original property value if applicable
            names["self"] = record[property_name]
        try:
            self.expr_evaluator.names = names
            result: str | int | float = self.expr_evaluator.eval(
                expr,
                previously_parsed=expr_parsed,
            )
        except (simpleeval.InvalidExpression, SyntaxError) as ex:
            msg = f"Failed to evaluate simpleeval expressions {expr}."
            raise MapExpressionError(msg) from ex

        return result

    def _eval_type(  # noqa: PLR0911
        self,
        expr: str,
        default: th.JSONTypeHelper | None = None,
    ) -> th.JSONTypeHelper:
        """Evaluate an expression's type.

        Args:
            expr: String expression to evaluate.
            default: Default type.

        Returns:
            The evaluated expression's type.

        Raises:
            ValueError: If the expression is ``None``.
        """
        if expr is None:
            msg = "Expression should be str, not None"  # type: ignore[unreachable]
            raise ValueError(msg)

        default = default or th.StringType()

        # If a field is set to "record", then it should be an "object" in the schema
        if expr == "record":
            return th.CustomType(self.raw_schema)

        if expr.startswith("float("):
            return th.DecimalType()

        if expr.startswith("int("):
            return th.IntegerType()

        if expr.startswith(("str(", "uuid4(")):
            return th.StringType()

        if expr.startswith(("bool(", "check_uuid(")):
            return th.BooleanType()

        if expr.startswith("json.dumps("):
            return th.StringType()

        if expr.startswith(("datetime.date.", "datetime.date(")) or expr.endswith(
            ".date()"
        ):
            return th.DateType()

        if expr.startswith(("datetime.datetime.", "datetime.datetime(")):
            return th.DateTimeType()

        return th.StringType() if expr[0] == "'" and expr[-1] == "'" else default

    def _expand_bulk_aliasing(  # noqa: PLR0912, PLR0915, C901
        self,
        stream_map: dict,
        *,
        key_properties_overridden: bool,
    ) -> dict[str, str]:
        """Expand `__map__`/`__map_filter__` into per-property mappings.

        Args:
            stream_map: The stream map config, mutated in place: the
                `__map__` and `__map_filter__` options are popped and
                explicit alias mappings are added for renamed properties.
            key_properties_overridden: Whether the stream map explicitly
                overrides key properties, in which case they are not
                renamed automatically.

        Returns:
            Mapping of original property names to their new names.

        Raises:
            StreamMapConfigError: If the bulk aliasing config is invalid.
            MapExpressionError: If the `__map__` expression cannot be parsed.
        """
        # Expand a bulk property aliasing rule (`__map__`) into explicit
        # per-property mappings, so records and the transformed schema are
        # renamed by the same machinery as hand-written aliases. For
        # example, a `__map__` expression of `__property_name__.lower()`
        # with a `__map_filter__` of `["*Name"]` renames every matching
        # property (all of them, without a filter) to
        # the result of evaluating the expression with `__property_name__`
        # bound to the original name. Properties with an explicit mapping in
        # the stream map are left to that mapping.
        renames: dict[str, str] = {}
        map_rule_present = MAPPER_MAP_OPTION in stream_map
        map_rule: object = stream_map.pop(MAPPER_MAP_OPTION, None)
        map_filter: object = stream_map.pop(MAPPER_MAP_FILTER_OPTION, None)
        if map_filter is not None and map_rule is None:
            msg = (
                f"Option '{MAPPER_MAP_FILTER_OPTION}' in "
                f"'{self.stream_alias}' stream map config requires "
                f"'{MAPPER_MAP_OPTION}' to also be set."
            )
            raise StreamMapConfigError(msg)
        if map_rule_present:
            if not isinstance(map_rule, str):
                msg = (
                    f"Option '{MAPPER_MAP_OPTION}' in '{self.stream_alias}' "
                    "stream map config must be a string expression."
                )
                raise StreamMapConfigError(msg)
            if map_filter is not None and (
                not isinstance(map_filter, list)
                or not all(isinstance(pattern, str) for pattern in map_filter)
            ):
                msg = (
                    f"Option '{MAPPER_MAP_FILTER_OPTION}' in "
                    f"'{self.stream_alias}' stream map config must be a list "
                    "of glob pattern strings."
                )
                raise StreamMapConfigError(msg)
            try:
                parsed = ast.parse(map_rule).body[0]
                map_rule_parsed = t.cast("ast.Expr", parsed)
            except (SyntaxError, IndexError) as ex:
                msg = f"Failed to parse expression {map_rule}."
                raise MapExpressionError(msg) from ex

            raw_properties = list(self.raw_schema.get("properties", {}))
            # Properties referenced by an explicit mapping are left to that
            # mapping, even when the explicit output name differs.
            explicit_sources: set[str] = set()
            for explicit_def in stream_map.values():
                if isinstance(explicit_def, str):
                    try:
                        explicit_tree = ast.parse(explicit_def)
                    except SyntaxError:
                        continue
                    explicit_sources.update(
                        node.id
                        for node in ast.walk(explicit_tree)
                        if isinstance(node, ast.Name)
                    )
            for prop_key in raw_properties:
                if prop_key in stream_map or prop_key in explicit_sources:
                    continue
                if map_filter is not None and not any(
                    fnmatch.fnmatchcase(prop_key, pattern) for pattern in map_filter
                ):
                    continue
                new_name = self._eval(
                    expr=map_rule,
                    expr_parsed=map_rule_parsed,
                    record={"__property_name__": prop_key},
                    property_name=None,
                )
                if not isinstance(new_name, str) or not new_name:
                    msg = (
                        f"Option '{MAPPER_MAP_OPTION}' in "
                        f"'{self.stream_alias}' stream map config must "
                        f"evaluate to a non-empty string, got {new_name!r} "
                        f"for property '{prop_key}'."
                    )
                    raise StreamMapConfigError(msg)
                if new_name != prop_key:
                    renames[prop_key] = new_name

            target_counts = collections.Counter(renames.values())
            collisions = sorted({
                target
                for target, count in target_counts.items()
                if count > 1
                or target in stream_map
                or (target in raw_properties and target not in renames)
            })
            if collisions:
                msg = (
                    f"Option '{MAPPER_MAP_OPTION}' in '{self.stream_alias}' "
                    "stream map config renames multiple properties to, or "
                    f"collides with an existing property: {collisions}."
                )
                raise StreamMapConfigError(msg)

            stream_map.update(
                {new_name: prop_key for prop_key, new_name in renames.items()},
            )
            for prop_key in renames:
                # A source that is also a rename target (chain/cycle) must
                # not be nulled out, or the alias written above is lost.
                if prop_key not in target_counts:
                    stream_map[prop_key] = NULL_STRING
            if renames and not key_properties_overridden:
                self.transformed_key_properties = [
                    renames.get(key_property, key_property)
                    for key_property in self.transformed_key_properties or []
                ]
            if renames:
                logger.info(
                    "Found '%s' bulk aliasing rule: %s -> %s",
                    self.stream_alias,
                    map_rule,
                    renames,
                )
        return renames

    def _init_functions_and_schema(  # noqa: PLR0912, PLR0914, PLR0915, C901
        self,
        stream_map: dict,
    ) -> tuple[t.Callable[[dict], bool], t.Callable[[dict], dict | None], dict]:
        """Return a tuple: filter_fn, transform_fn, transformed_schema.

        Args:
            stream_map: TODO

        Returns:
            TODO.

        Raises:
            NotImplementedError: TODO
            StreamMapConfigError: TODO
            MapExpressionError: TODO
        """
        stream_map = copy.copy(stream_map)

        filter_rule: str | None = stream_map.pop(MAPPER_FILTER_OPTION, None)
        include_by_default = True
        if filter_rule is not None:
            try:
                filter_rule_parsed: ast.stmt = ast.parse(filter_rule).body[0]
            except (SyntaxError, IndexError) as ex:
                msg = f"Failed to parse expression {filter_rule}."
                raise MapExpressionError(msg) from ex

            logger.info(
                "Found '%s' filter rule: %s",
                self.stream_alias,
                filter_rule,
            )

        key_properties_overridden = bool(
            stream_map and MAPPER_KEY_PROPERTIES_OPTION in stream_map
        )
        if stream_map and MAPPER_KEY_PROPERTIES_OPTION in stream_map:
            self.transformed_key_properties: list[str] = stream_map.pop(
                MAPPER_KEY_PROPERTIES_OPTION,
            )
            logger.info(
                "Found stream map override for '%s' key properties: %s",
                self.stream_alias,
                self.transformed_key_properties,
            )

        if stream_map and MAPPER_ELSE_OPTION in stream_map:
            if stream_map[MAPPER_ELSE_OPTION] in {None, NULL_STRING}:
                logger.info(
                    "Detected `%s=None` rule. "
                    "Unmapped, non-key properties will be excluded from output.",
                    MAPPER_ELSE_OPTION,
                )
                include_by_default = False
            else:
                msg = (
                    f"Option '{MAPPER_ELSE_OPTION}={stream_map[MAPPER_ELSE_OPTION]}' "
                    "is not supported."
                )
                raise NotImplementedError(msg)
            stream_map.pop(MAPPER_ELSE_OPTION)

        renames = self._expand_bulk_aliasing(
            stream_map,
            key_properties_overridden=key_properties_overridden,
        )

        # Transform the schema as needed

        transformed_schema = copy.copy(self.raw_schema)
        if not include_by_default:
            # Start with only the defined (or transformed) key properties
            transformed_schema = th.PropertiesList().to_dict()

        transformed_schema.setdefault("properties", {})

        stream_map_parsed: list[tuple[str, str | None, ast.Expr | None]] = []
        for prop_key, prop_def in list(stream_map.items()):
            if prop_def in {None, NULL_STRING}:
                if prop_key in (self.transformed_key_properties or []):
                    msg = (
                        f"Removing key property '{prop_key}' is not permitted in "
                        f"'{self.stream_alias}' stream map config. To remove a key "
                        "property, use the `__key_properties__` operator to specify "
                        "either a new list of key property names or `null` to "
                        "replicate with no key properties in the stream."
                    )
                    raise StreamMapConfigError(msg)
                transformed_schema["properties"].pop(prop_key, None)
                if "required" in transformed_schema:
                    transformed_schema["required"] = [
                        item
                        for item in transformed_schema["required"]
                        if item != prop_key
                    ]
                stream_map_parsed.append((prop_key, prop_def, None))
            elif isinstance(prop_def, str):
                default_type: th.JSONTypeHelper = th.StringType()  # Fallback to string
                existing_schema: dict = (
                    # Use transformed schema if available
                    transformed_schema["properties"].get(prop_key, {})
                    # ...or original schema for passthrough
                    or self.raw_schema["properties"].get(prop_def, {})
                )
                if existing_schema:
                    # Set default type if property exists already in JSON Schema
                    default_type = th.CustomType(existing_schema)

                transformed_schema["properties"].update(
                    th.Property(
                        prop_key,
                        self._eval_type(prop_def, default=default_type),
                    ).to_dict(),
                )
                try:
                    parsed_def: ast.Expr = ast.parse(prop_def).body[0]  # type: ignore[assignment]
                    stream_map_parsed.append((prop_key, prop_def, parsed_def))
                except (SyntaxError, IndexError) as ex:
                    msg = f"Failed to parse expression {prop_def}."
                    raise MapExpressionError(msg) from ex

            else:
                msg = (
                    f"Unexpected type '{type(prop_def).__name__}' in stream map for "
                    f"'{self.stream_alias}:{prop_key}'."
                )
                raise StreamMapConfigError(msg)

        if not include_by_default:
            # Preserve (possibly renamed) key properties in the schema even
            # when a filtered bulk rule did not rename them.
            inverse_renames = {new: old for old, new in renames.items()}
            for key_property in self.transformed_key_properties or []:
                source_property = inverse_renames.get(key_property, key_property)
                raw_property = self.raw_schema.get("properties", {}).get(
                    source_property,
                )
                if raw_property is not None:
                    transformed_schema["properties"].setdefault(
                        key_property,
                        raw_property,
                    )

        if renames:
            required = [
                renames.get(item, item)
                for item in transformed_schema.get("required", [])
            ]
            for item in self.raw_schema.get("required", []):
                renamed = renames.get(item, item)
                if (
                    renamed in transformed_schema["properties"]
                    and renamed not in required
                ):
                    required.append(renamed)
            if required:
                transformed_schema["required"] = required
            else:
                transformed_schema.pop("required", None)

        for key_property in self.transformed_key_properties or []:
            if key_property not in transformed_schema["properties"]:
                msg = (
                    f"Invalid key properties for '{self.stream_alias}': "
                    f"[{','.join(self.transformed_key_properties)}]. Property "
                    f"'{key_property}' was not detected in schema."
                )
                raise StreamMapConfigError(msg)

        if self.flattening_enabled:
            transformed_schema = self.flatten_schema(transformed_schema)

        # Declare function variables

        def eval_filter(
            filter_rule: str,
            filter_rule_parsed: ast.stmt,
        ) -> t.Callable[[dict], bool]:
            def _inner(record: dict) -> bool:
                filter_result = self._eval(
                    expr=filter_rule,
                    expr_parsed=filter_rule_parsed,
                    record=record,
                    property_name=None,
                )
                logger.debug(
                    "Filter result for '%s' in '{self.name}' stream: %s",
                    filter_rule,
                    filter_result,
                )
                if not filter_result:
                    logger.debug("Excluding record due to filter")
                    return False

                return True

            return _inner

        def always_true(record: dict) -> bool:
            _ = record
            return True

        if isinstance(filter_rule, str):
            filter_fn = eval_filter(filter_rule, filter_rule_parsed)
        elif filter_rule is None:
            filter_fn = always_true
        else:
            msg = (  # type: ignore[unreachable]
                f"Unexpected filter rule type '{type(filter_rule).__name__}' in "
                f"expression {filter_rule!s}. Expected 'str' or 'None'."
            )
            raise StreamMapConfigError(msg)

        def transform_fn(record: dict) -> dict | None:
            nonlocal include_by_default, stream_map

            if not self.get_filter_result(record):
                return None

            if include_by_default:
                result = record.copy()
            else:
                # Start with only the defined (or transformed) key properties
                result = {}
                for key_property in self.transformed_key_properties or []:
                    if key_property in record:
                        result[key_property] = record[key_property]

            for prop_key, prop_def, prop_def_parsed in stream_map_parsed:
                if prop_def is None or prop_def == NULL_STRING:
                    # Remove property from result
                    result.pop(prop_key, None)
                    continue

                if isinstance(prop_def_parsed, ast.Expr):
                    # Apply property transform
                    result[prop_key] = self._eval(
                        expr=prop_def,
                        expr_parsed=prop_def_parsed,
                        record=record,
                        property_name=prop_key,
                    )
                    continue

                msg = (
                    f"Unexpected mapping type '{type(prop_def).__name__}' "
                    f"in map expression '{prop_def}'. Expected 'str' or 'None'."
                )
                raise StreamMapConfigError(msg)

            return result

        return filter_fn, transform_fn, transformed_schema

    def _init_faker_instance(self) -> Faker | None:
        if not importlib.util.find_spec("faker"):
            return None

        from faker import Faker  # noqa: PLC0415

        if self.faker_config:
            faker_seed = self.faker_config.get("seed")
            faker_locale = self.faker_config.get("locale")

            if faker_seed is not None:
                Faker.seed(faker_seed)

            if faker_locale is not None:
                return Faker(faker_locale)

        return Faker()


class PluginMapper:
    """Inline map transformer."""

    def __init__(
        self,
        plugin_config: dict[str, StreamMapsDict],
        logger: logging.Logger | logging.LoggerAdapter,
    ) -> None:
        """Initialize mapper.

        Args:
            plugin_config: TODO
            logger: TODO

        Raises:
            StreamMapConfigError: TODO
        """
        self.stream_maps: dict[str, list[StreamMap]] = {}
        self.map_config = plugin_config.get("stream_map_config", {})
        self.faker_config = plugin_config.get("faker_config", {})
        self.flattening_options = get_flattening_options(plugin_config)  # type: ignore[arg-type]  # ty:ignore[invalid-argument-type]
        self.default_mapper_type: type[DefaultStreamMap] = SameRecordTransform
        self.logger = logger

        self.stream_maps_dict: StreamMapsDict = plugin_config.get("stream_maps", {})
        if MAPPER_ELSE_OPTION in self.stream_maps_dict:
            if self.stream_maps_dict[MAPPER_ELSE_OPTION] in {None, NULL_STRING}:
                logger.info(
                    "Found '%s=None' default mapper. "
                    "Unmapped streams will be excluded from output.",
                    MAPPER_ELSE_OPTION,
                )
                self.default_mapper_type = RemoveRecordTransform
                self.stream_maps_dict.pop(MAPPER_ELSE_OPTION)
            else:
                msg = (
                    f"Undefined transform for '{MAPPER_ELSE_OPTION}'' case: "
                    f"{self.stream_maps_dict[MAPPER_ELSE_OPTION]}"
                )
                raise StreamMapConfigError(msg)
        else:
            logger.debug(
                "Operator '%s=None' was not found. "
                "Unmapped streams will be included in output.",
                MAPPER_ELSE_OPTION,
            )
        for stream_map_key, stream_def in self.stream_maps_dict.items():
            if stream_map_key.startswith("__"):
                msg = f"Option '{stream_map_key}:{stream_def}' is not expected."
                raise StreamMapConfigError(msg)

    def register_raw_streams_from_catalog(self, catalog: Catalog) -> None:
        """Register all streams as described in the catalog dict.

        Args:
            catalog: TODO
        """
        for catalog_entry in catalog.streams:
            stream_name = catalog_entry.stream or catalog_entry.tap_stream_id
            schema = catalog_entry.schema.to_dict()
            mask = catalog_entry.metadata.resolve_selection()

            # Unselected streams keep their full schema so they still have a
            # mapper if later force-selected (e.g. for a connection test).
            if mask[()]:
                schema = get_selected_schema(stream_name, schema, mask)

            self.register_raw_stream_schema(
                stream_name,
                schema,
                catalog_entry.key_properties,
            )

    def register_raw_stream_schema(  # noqa: PLR0912, C901
        self,
        stream_name: str,
        schema: dict,
        key_properties: KeyProperties | None,
    ) -> None:
        """Register a new stream as described by its name and schema.

        If stream has already been registered and schema or key_properties has changed,
        the older registration will be removed and replaced with new, updated mappings.

        Args:
            stream_name: The stream name.
            schema: The schema definition for the stream.
            key_properties: The key properties of the stream.

        Raises:
            StreamMapConfigError: If the configuration is invalid.
        """
        if stream_name in self.stream_maps:
            primary_mapper = self.stream_maps[stream_name][0]
            if (
                isinstance(primary_mapper, self.default_mapper_type)
                and primary_mapper.raw_schema == schema
                and primary_mapper.raw_key_properties == key_properties
            ):
                return

            # Unload/reset stream maps if schema or key properties have changed.
            self.stream_maps.pop(stream_name)

        if stream_name not in self.stream_maps:
            # The 0th mapper should be the same-named treatment.
            # Additional items may be added for aliasing or multi projections.
            self.stream_maps[stream_name] = [
                self.default_mapper_type(
                    stream_name,
                    schema,
                    key_properties,
                    flattening_options=self.flattening_options,
                ),
            ]

        for stream_map_key, stream_map_val in self.stream_maps_dict.items():
            stream_def = (
                stream_map_val.copy()
                if isinstance(stream_map_val, dict)
                else stream_map_val
            )
            source_stream: str = stream_map_key
            stream_alias: str = stream_map_key

            is_source_stream_primary = True
            if isinstance(stream_def, dict):
                if MAPPER_SOURCE_OPTION in stream_def:
                    # <alias>: __source__: <source>
                    source_stream = stream_def.pop(MAPPER_SOURCE_OPTION)
                    is_source_stream_primary = False
                elif MAPPER_ALIAS_OPTION in stream_def:
                    # <source>: __alias__: <alias>
                    stream_alias = stream_def.pop(MAPPER_ALIAS_OPTION)
                    stream_alias = PluginMapper._eval_stream(stream_alias, stream_name)

            if stream_name == source_stream:
                # Exact match
                pass
            elif fnmatch.fnmatch(stream_name, source_stream):
                # Wildcard match
                if stream_alias == source_stream:
                    stream_alias = stream_name
                source_stream = stream_name
            else:
                continue

            mapper: CustomStreamMap | RemoveRecordTransform

            if isinstance(stream_def, dict):
                try:
                    mapper = CustomStreamMap(
                        stream_alias=stream_alias,
                        map_transform=stream_def,
                        map_config=self.map_config,
                        faker_config=self.faker_config,
                        raw_schema=schema,
                        key_properties=key_properties,
                        flattening_options=self.flattening_options,
                        stream_name=stream_name,
                    )
                except Exception:
                    # Don't leave a default mapper behind on failed
                    # registration, or a retry would silently keep it.
                    primary = self.stream_maps.get(stream_name, [None])[0]
                    if isinstance(primary, self.default_mapper_type):
                        self.stream_maps.pop(stream_name, None)
                    raise
            elif stream_def is None or (stream_def == NULL_STRING):
                mapper = RemoveRecordTransform(
                    stream_alias=stream_alias,
                    raw_schema=schema,
                    key_properties=None,
                    flattening_options=self.flattening_options,
                )
                logger.info("Set null transform as default for '%s'", stream_name)

            elif isinstance(stream_def, str):
                # Non-NULL string values are not currently supported
                msg = f"Option '{stream_map_key}:{stream_def}' is not expected."
                raise StreamMapConfigError(msg)

            else:
                msg = (  # type: ignore[unreachable]
                    f"Unexpected stream definition type. Expected str, dict, or None. "
                    f"Got '{type(stream_def).__name__}'."
                )
                raise StreamMapConfigError(msg)

            if is_source_stream_primary:
                # Zero-th mapper should be the same-keyed mapper.
                # Override the default mapper with this custom map.
                self.stream_maps[source_stream][0] = mapper
            else:
                # Additional mappers for aliasing and multi-projection:
                self.stream_maps[source_stream].append(mapper)

    @staticmethod
    def _eval_stream(expr: str, stream_name: str) -> str:
        """Solve an alias expression.

        Args:
            expr: String expression to evaluate.
            stream_name: Name of stream to transform.

        Returns:
            Evaluated expression.

        Raises:
            MapExpressionError: If the mapping expression failed to evaluate.
        """
        # Allow stream name access within alias transform
        names = {"__stream_name__": stream_name}

        result: str

        try:
            expr_evaluator = _MapperEval(names=names)
            result = expr_evaluator.eval(expr)
        except simpleeval.NameNotDefined:
            logger.debug(
                "Failed to evaluate simpleeval expression %(expr) - "
                "falling back to original expression",
                extra={"expr": expr},
            )
            result = expr
        except (simpleeval.InvalidExpression, SyntaxError) as ex:
            msg = f"Failed to evaluate simpleeval expressions {expr}."
            raise MapExpressionError(msg) from ex

        logger.debug("Stream eval result: %s = %s", expr, result)

        return result
