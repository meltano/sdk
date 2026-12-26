# Building SQL targets

## Schema changes in existing tables

When the SDK's default `SQLConnector` prepares an existing table without
replacing it, it walks the properties in the incoming Singer schema:

- A new property adds a column to the table.
- A missing property does not drop an existing column.
- If a type changes, the connector determines a compatible SQL type. If the
  current column already has that type, it keeps the column as-is. Otherwise,
  the connector raises an error unless it supports altering column types.

Target developers can override this behavior for their SQL dialect. Check the
target's documentation before assuming it can alter existing column types.
With the `overwrite` load method, the default connector replaces the table on
the first preparation in a target run instead of evolving it in place.

## Mapping JSON Schema to SQL types

Starting with version `0.42.0`, the Meltano Singer SDK provides a clean way to map JSON Schema to SQL types. This is useful when the SQL dialect needs to do special handling for certain JSON Schema types.

### Custom JSON Schema mapping

If the default [`JSONSchemaToSQL`](sql.connector.JSONSchemaToSQL) instance doesn't cover all the types supported by the SQLAlchemy dialect in your target, you can override the {attr}`SQLConnector.jsonschema_to_sql <singer_sdk.sql.SQLConnector.jsonschema_to_sql>` property and register a new type handler for the type you need to support:

```python
import functools

from singer_sdk import typing as th
from singer_sdk.sql import SQLConnector
from singer_sdk.sql.connector import JSONSchemaToSQL
from sqlalchemy.types import VARCHAR

from my_sqlalchemy_dialect import VectorType


def custom_array_to_sql(jsonschema: dict) -> VectorType | VARCHAR:
    """Custom mapping for arrays of numbers."""
    if items := jsonschema.get("items"):
        if items.get("type") == "number":
            return VectorType()

    return VARCHAR()


class MyConnector(SQLConnector):
    @functools.cached_property
    def jsonschema_to_sql(self):
        to_sql = JSONSchemaToSQL.from_config(
            self.config,
            max_varchar_length=self.max_varchar_length,
        )
        to_sql.register_type_handler("array", custom_array_to_sql)
        return to_sql
```

### Custom string format mapping

You can also register a new format handler for custom string formats:

```python
from my_sqlalchemy_dialect import URI


class MyConnector(SQLConnector):
    @functools.cached_property
    def jsonschema_to_sql(self):
        to_sql = JSONSchemaToSQL.from_config(
            self.config,
            max_varchar_length=self.max_varchar_length,
        )
        to_sql.register_format_handler("uri", URI)
        return to_sql
```

### Use the `x-sql-datatype` JSON Schema extension

You can register new type handlers for the `x-sql-datatype` extension:

```python
from sqlalchemy.types import SMALLINT
from my_sqlalchemy_dialect import VectorType


def custom_vector_to_sql(jsonschema: dict) -> VectorType:
    return VectorType(**jsonschema.get("x-sql-datatype-properties", {}))


class MyConnector(SQLConnector):
    @functools.cached_property
    def jsonschema_to_sql(self):
        to_sql = JSONSchemaToSQL()
        to_sql.register_sql_datatype_handler("smallint", SMALLINT)
        to_sql.register_sql_datatype_handler("vector", custom_vector_to_sql)
        return to_sql
```

Then you can annotate the tap' catalog to specify the SQL type:

````{tab} meltano.yml
```yaml
# https://docs.meltano.com/concepts/plugins/#schema-extra
plugins:
  extractors:
  - name: tap-example
    schema:
      addresses:
        number:
          x-sql-datatype: smallint
      values:
        x-sql-datatype: vector
        x-sql-datatype-properties:
          dim: 10
```
````

````{tab} JSON catalog
```json
{
  "streams": [
    {
      "stream": "addresses",
      "tap_stream_id": "addresses",
      "schema": {
        "type": "object",
        "properties": {
          "number": {
            "type": "integer",
            "x-sql-datatype": "smallint"
          }
        }
      }
    }
  ]
}
```
````

### SQL target support for Singer Decimal string format

Starting from version `0.45.0`, the Meltano Singer SDK supports the `x-singer.decimal` format for strings. If the source tap is configured to use this format, the SDK will automatically convert the string to a `DECIMAL` type in the target database.

Read more about target support for `x-singer.decimal` in the [SQL tap guide](./sql-tap.md#sql-tap-support-for-singer-decimal-string-format).

## Write state to the destination

`SQLTarget` declares the `STATE` capability. When it runs with `--state-id STATE_ID`, the target writes the latest state to a table named `state` after each drain. The table holds one row for each state ID, with the time of the last write in `updated_at`.

The `--state-namespace` option gives the schema of the table. It defaults to the plugin namespace, such as `target_postgres`, so that a stream named `state` does not load into the same table. The target creates the schema if it does not exist.

To print the stored states, run the target with `--read-state`. It prints a JSON object that maps each state ID to its state, in the same format that `--write-state` reads. It prints `{}` when no state is stored.

To set states without a load, run the target with `--write-state PATH`. The file is a JSON object that maps each state ID to its state, such as `{"dev:tap-x-to-target-y": {"bookmarks": {}}}`. An empty state, such as `{"dev:tap-x-to-target-y": {}}`, deletes the state of that state ID. A load skips an empty state, so only this mode deletes a state.

For a different layout, override `write_state` and `read_state`.
