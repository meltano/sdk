"""Internal helper library for record flattening functions."""

from __future__ import annotations

__lazy_modules__ = {
    "collections.abc",
    "inflection",
    "singer_sdk.exceptions",
    "singer_sdk.singerlib.json",
}

import collections.abc
import re
import typing as t
from dataclasses import KW_ONLY, dataclass

import inflection

from singer_sdk.exceptions import ConfigValidationError
from singer_sdk.singerlib.json import serialize_json

DEFAULT_FLATTENING_SEPARATOR = "__"
DEFAULT_MAX_KEY_LENGTH = 255

_LOWERCASE_RE = re.compile(r"[a-z]")
_NULL_OBJECT_ARRAY_TYPES: frozenset[str] = frozenset({"null", "object", "array"})

_T = t.TypeVar("_T")


def _first(iterable: t.Iterable[_T]) -> _T | None:
    return next(iter(iterable), None)


class PluginFlatteningConfig(t.TypedDict, total=False):
    """Plugin flattening configuration."""

    flattening_enabled: bool
    flattening_max_depth: int
    flattening_max_key_length: int
    flattening_separator: str


@dataclass
class FlatteningOptions:
    """A stream map which performs the flattening role."""

    _: KW_ONLY

    enabled: bool
    max_level: int = -1
    separator: str = DEFAULT_FLATTENING_SEPARATOR
    max_key_length: int = DEFAULT_MAX_KEY_LENGTH

    def __post_init__(self) -> None:
        """Post-init validation."""
        if self.enabled and self.max_level == -1:
            msg = "Flattening is misconfigured"
            raise ConfigValidationError(
                msg,
                errors=["flattening_max_depth is required when flattening is enabled"],
            )

    @classmethod
    def from_dict(cls, data: PluginFlatteningConfig) -> FlatteningOptions:
        kwargs: dict[str, t.Any] = {}
        if (max_depth := data.get("flattening_max_depth")) is not None:
            kwargs["max_level"] = max_depth

        if (max_key_length := data.get("flattening_max_key_length")) is not None:
            kwargs["max_key_length"] = max_key_length

        if (separator := data.get("flattening_separator")) is not None:
            kwargs["separator"] = separator

        return cls(enabled=data.get("flattening_enabled", False), **kwargs)


def get_flattening_options(plugin_config: PluginFlatteningConfig) -> FlatteningOptions:
    """Get flattening options, if flattening is enabled.

    Args:
        plugin_config: The tap or target config dictionary.

    Returns:
        A new FlatteningOptions object.
    """
    return FlatteningOptions.from_dict(plugin_config)


def flatten_key(
    key_name: str,
    parent_keys: list[str],
    separator: str = "__",
    *,
    max_key_length: int = DEFAULT_MAX_KEY_LENGTH,
) -> str:
    """Concatenate `key_name` with its `parent_keys` using `separator`.

    Args:
        key_name: The node's key.
        parent_keys: A list of parent keys which are ancestors to this node.
        separator: The separator used during concatenation. Defaults to "__".
        max_key_length: The maximum length of the key. Defaults to 255.

    Returns:
        The flattened key name as a string.

    >>> flatten_key("foo", ["bar", "baz"])
    'bar__baz__foo'

    >>> flatten_key("foo", ["bar", "baz"], separator=".")
    'bar.baz.foo'
    """
    full_key = [*parent_keys, key_name]
    inflected_key = full_key.copy()
    reducer_index = 0
    while (
        len(separator.join(inflected_key)) >= max_key_length  # Keep the key short
        and reducer_index < len(inflected_key)
    ):
        reduced_key = _LOWERCASE_RE.sub(
            "",
            inflection.camelize(inflected_key[reducer_index]),
        )
        inflected_key[reducer_index] = (
            reduced_key if len(reduced_key) > 1 else inflected_key[reducer_index][:3]
        ).lower()
        reducer_index += 1

    return separator.join(inflected_key)


def flatten_schema(
    schema: dict,
    max_level: int,
    separator: str = "__",
    *,
    max_key_length: int = DEFAULT_MAX_KEY_LENGTH,
) -> dict:
    """Flatten the provided schema up to a depth of max_level.

    Args:
        schema: The schema definition to flatten.
        separator: The string to use when concatenating key names.
        max_level: The max recursion level (zero-based, exclusive).
        max_key_length: The maximum length of the key. Defaults to 255.

    Returns:
        A flattened version of the provided schema definition.

    >>> import json
    >>> schema = {
    ...     "type": "object",
    ...     "properties": {
    ...         "id": {"type": "string"},
    ...         "foo": {
    ...             "type": "object",
    ...             "properties": {
    ...                 "bar": {
    ...                     "type": "object",
    ...                     "properties": {
    ...                         "baz": {
    ...                             "type": "object",
    ...                             "properties": {"qux": {"type": "string"}},
    ...                         }
    ...                     },
    ...                 }
    ...             },
    ...         },
    ...     },
    ... }
    >>> print(json.dumps(flatten_schema(schema, 0), indent=2))
    {
      "type": "object",
      "properties": {
        "id": {
          "type": "string"
        },
        "foo": {
          "type": "object",
          "properties": {
            "bar": {
              "type": "object",
              "properties": {
                "baz": {
                  "type": "object",
                  "properties": {
                    "qux": {
                      "type": "string"
                    }
                  }
                }
              }
            }
          }
        }
      }
    }

    >>> print(json.dumps(flatten_schema(schema, 1), indent=2))
    {
      "type": "object",
      "properties": {
        "id": {
          "type": "string"
        },
        "foo__bar": {
          "type": "string"
        }
      }
    }

    >>> print(json.dumps(flatten_schema(schema, 2), indent=2))
    {
      "type": "object",
      "properties": {
        "id": {
          "type": "string"
        },
        "foo__bar__baz": {
          "type": "string"
        }
      }
    }

    >>> print(json.dumps(flatten_schema(schema, 3), indent=2))
    {
      "type": "object",
      "properties": {
        "id": {
          "type": "string"
        },
        "foo__bar__baz__qux": {
          "type": "string"
        }
      }
    }

    >>> nullable_leaves_schema = {
    ...     "type": "object",
    ...     "properties": {
    ...         "id": {"type": "string"},
    ...         "foo": {
    ...             "type": ["object", "null"],
    ...             "properties": {
    ...                 "bar": {
    ...                     "type": ["object", "null"],
    ...                     "properties": {
    ...                         "baz": {
    ...                             "type": ["object", "null"],
    ...                             "properties": {"qux": {"type": "string"}},
    ...                         }
    ...                     },
    ...                 }
    ...             },
    ...         },
    ...     },
    ... }
    >>> print(json.dumps(flatten_schema(nullable_leaves_schema, 0), indent=2))
    {
      "type": "object",
      "properties": {
        "id": {
          "type": "string"
        },
        "foo": {
          "type": [
            "object",
            "null"
          ],
          "properties": {
            "bar": {
              "type": [
                "object",
                "null"
              ],
              "properties": {
                "baz": {
                  "type": [
                    "object",
                    "null"
                  ],
                  "properties": {
                    "qux": {
                      "type": "string"
                    }
                  }
                }
              }
            }
          }
        }
      }
    }

    >>> print(json.dumps(flatten_schema(nullable_leaves_schema, 1), indent=2))
    {
      "type": "object",
      "properties": {
        "id": {
          "type": "string"
        },
        "foo__bar": {
          "type": [
            "string",
            "null"
          ]
        }
      }
    }

    >>> print(json.dumps(flatten_schema(nullable_leaves_schema, 2), indent=2))
    {
      "type": "object",
      "properties": {
        "id": {
          "type": "string"
        },
        "foo__bar__baz": {
          "type": [
            "string",
            "null"
          ]
        }
      }
    }
    """
    new_schema = {k: v for k, v in schema.items() if k != "properties"}
    new_schema["properties"] = _flatten_schema(
        schema_node=schema,
        parent_keys=[],
        max_level=max_level,
        separator=separator,
        max_key_length=max_key_length,
    )
    if "required" in schema:
        required = _flatten_required(
            schema_node=schema,
            parent_keys=[],
            max_level=max_level,
            separator=separator,
            max_key_length=max_key_length,
        )
        if required:
            new_schema["required"] = required
        else:
            del new_schema["required"]
    return new_schema


def _flatten_required(
    schema_node: dict,
    parent_keys: list[str],
    separator: str = "__",
    level: int = 0,
    max_level: int = 0,
    *,
    max_key_length: int = DEFAULT_MAX_KEY_LENGTH,
) -> list[str]:
    """Flatten the `required` list of the provided schema node.

    A required object property that gets flattened is replaced by the required keys of
    its own children. A nullable object can be `null`, so it adds no required children.

    Args:
        schema_node: The schema node whose `required` list to flatten.
        parent_keys: The parent's key, provided as a list of node names.
        separator: The string to use when concatenating key names.
        level: The current recursion level (zero-based).
        max_level: The max recursion level (zero-based, exclusive).
        max_key_length: The maximum length of the key. Defaults to 255.

    Returns:
        The flattened list of required keys.
    """
    required: list[str] = []
    properties = schema_node.get("properties", {})
    for field_name in schema_node.get("required", []):
        field_schema = properties.get(field_name, {})
        field_type = field_schema.get("type", [])
        if (
            "object" in field_type
            and "properties" in field_schema
            and level < max_level
        ):
            if "null" not in field_type:
                required.extend(
                    _flatten_required(
                        field_schema,
                        [*parent_keys, field_name],
                        separator=separator,
                        level=level + 1,
                        max_level=max_level,
                        max_key_length=max_key_length,
                    ),
                )
        else:
            required.append(
                flatten_key(
                    field_name,
                    parent_keys,
                    separator,
                    max_key_length=max_key_length,
                ),
            )
    return required


def _flatten_schema(  # noqa: C901, PLR0912
    schema_node: dict,
    parent_keys: list[str],
    separator: str = "__",
    level: int = 0,
    max_level: int = 0,
    *,
    max_key_length: int = DEFAULT_MAX_KEY_LENGTH,
) -> dict:
    """Flatten the provided schema node, recursively up to depth of `max_level`.

    Args:
        schema_node: The schema node to flatten.
        parent_keys: The parent's key, provided as a list of node names.
            Mutated in place during recursion (append/pop); caller owns the list.
        separator: The string to use when concatenating key names.
        level: The current recursion level (zero-based).
        max_level: The max recursion level (zero-based, exclusive).
        max_key_length: The maximum length of the key. Defaults to 255.

    Returns:
        A flattened version of the provided node.
    """
    items: list[tuple[str, dict]] = []
    if "properties" not in schema_node:
        return {}

    for field_name, field_schema in schema_node["properties"].items():
        new_key = flatten_key(
            field_name,
            parent_keys,
            separator,
            max_key_length=max_key_length,
        )
        if "type" in field_schema:
            if (
                "object" in field_schema["type"]
                and "properties" in field_schema
                and level < max_level
            ):
                parent_keys.append(field_name)
                items.extend(
                    _flatten_schema(
                        field_schema,
                        parent_keys,
                        separator=separator,
                        level=level + 1,
                        max_level=max_level,
                        max_key_length=max_key_length,
                    ).items(),
                )
                parent_keys.pop()
            elif "array" in field_schema["type"] or (
                "object" in field_schema["type"] and max_level > 0
            ):
                types = (
                    ["string", "null"] if "null" in field_schema["type"] else "string"
                )
                items.append((new_key, {"type": types}))
            else:
                items.append((new_key, field_schema))
        # Handle oneOf, anyOf, etc.
        elif (
            (composite := _first(field_schema.values()))
            and isinstance(composite, list)
            and len(composite) > 0
            and (first_element := _first(composite))
        ):
            if first_element["type"] == "string":
                items.append((new_key, {**first_element, "type": ["null", "string"]}))
            elif first_element["type"] == "array":
                items.append((new_key, {**first_element, "type": ["null", "array"]}))
            elif first_element["type"] == "object":
                items.append((new_key, {**first_element, "type": ["null", "object"]}))
        else:
            # Handle typeless properties (e.g., "PropertyName": {})
            # Treat them as string type to allow JSON serialization
            items.append((new_key, {"type": ["null", "string"]}))

    # Check for duplicates in O(n).
    seen: set[str] = set()
    for key, _ in items:
        if key in seen:
            msg = f"Duplicate column name produced in schema: {key}"
            raise ValueError(msg)
        seen.add(key)

    return dict(items)


def flatten_record(
    record: dict,
    flattened_schema: dict,
    max_level: int,
    separator: str = "__",
    *,
    max_key_length: int = DEFAULT_MAX_KEY_LENGTH,
) -> dict:
    """Flatten a record up to max_level.

    Args:
        record: The record to flatten.
        flattened_schema: The already flattened schema.
        separator: The string used to separate concatenated key names. Defaults to "__".
        max_level: The maximum depth of keys to flatten recursively.
        max_key_length: The maximum length of the key. Defaults to 255.

    Returns:
        A flattened version of the record.
    """
    return _flatten_record(
        record_node=record,
        flattened_schema=flattened_schema,
        parent_key=[],
        separator=separator,
        level=0,
        max_level=max_level,
        max_key_length=max_key_length,
    )


def _flatten_record(
    record_node: t.MutableMapping[t.Any, t.Any],
    *,
    flattened_schema: dict | None = None,
    parent_key: list[str],
    separator: str = "__",
    level: int = 0,
    max_level: int = 0,
    max_key_length: int = DEFAULT_MAX_KEY_LENGTH,
) -> dict:
    """This recursive function flattens the record node.

    The current invocation is expected to be at `level` and will continue recursively
    until the provided `max_level` is reached.

    Args:
        record_node: The record node to flatten.
        flattened_schema: The already flattened full schema for the record.
        parent_key: The parent's key, provided as a list of node names.
            Mutated in place during recursion (append/pop); caller owns the list.
        separator: The string to use when concatenating key names.
        level: The current recursion level (zero-based).
        max_level: The max recursion level (zero-based, exclusive).
        max_key_length: The maximum length of the key. Defaults to 255.

    Returns:
        A flattened version of the provided node.
    """
    items: list[tuple[str, t.Any]] = []
    for k, v in record_node.items():
        new_key = flatten_key(k, parent_key, separator, max_key_length=max_key_length)
        # If the value is a dictionary, and the key is not in the schema, and the
        # level is less than the max level, then we should continue to flatten.
        if (
            isinstance(v, collections.abc.MutableMapping)
            and flattened_schema
            and new_key not in flattened_schema.get("properties", {})
            and (level < max_level)
        ):
            parent_key.append(k)
            items.extend(
                _flatten_record(
                    v,
                    flattened_schema=flattened_schema,
                    parent_key=parent_key,
                    separator=separator,
                    level=level + 1,
                    max_level=max_level,
                    max_key_length=max_key_length,
                ).items(),
            )
            parent_key.pop()
        else:
            items.append(
                (
                    new_key,
                    serialize_json(v)
                    if _should_jsondump_value(k, v, flattened_schema)
                    else v,
                ),
            )

    return dict(items)


def _should_jsondump_value(
    key: str,
    value: t.Any,  # noqa: ANN401
    flattened_schema: dict[str, t.Any] | None = None,
) -> bool:
    """Return True if json.dump() should be used to serialize the value.

    Args:
        key: [description]
        value: [description]
        flattened_schema: [description]. Defaults to None.

    Returns:
        [description]
    """
    if isinstance(value, (dict, list)):
        return True

    return bool(
        flattened_schema
        and key in flattened_schema
        and "type" in flattened_schema[key]
        and frozenset(flattened_schema[key]["type"]) == _NULL_OBJECT_ARRAY_TYPES
    )
