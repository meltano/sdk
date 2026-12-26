# Deprecation Timeline

This page outlines when various features of the Singer SDK will be removed or changed in a backward
incompatible way, following their deprecation, as indicated in the
[deprecation policy](./release_process.md#deprecation-policy).

## Pending Deprecations

- The `BasePageNumberPaginator` and `BaseOffsetPaginator` classes will be removed. Use the `PageNumberPaginator` and `OffsetPaginator` classes instead.
- Yielding a single object (or scalar) matched by a JSONPath expression ending in `[*]`, such as `records_jsonpath = "$.data[*]"`, as one record will stop working. `jsonpath-ng` 1.11 no longer does this, and the SDK only preserves the old behavior with a `SingerSDKPendingDeprecationWarning`. Use a path that selects the object itself instead. See [JSONPath wildcards on a single object](./code_samples.md#jsonpath-wildcards-on-a-single-object).
- Passing file paths to plugin constructors emits a deprecation warning. Pass `config` and `state` as dictionaries, and pass `catalog` as a dictionary or a `Catalog` object. See [Loading plugin inputs from files](./code_samples.md#loading-plugin-inputs-from-files). This does not affect CLI options such as `--config`, `--catalog`, and `--state`.

## v0.54

- Remove the `PluginBase.config_from_cli_args` method, which has not been used for a while.
- Remove the `Stream.reset_state_progress_markers` method, whose logic was never used at the stream level.
- `JSONLinesBatcher` was moved to `singer_sdk.contrib.batch_encoder_jsonl`. Trying to import it from `singer_sdk.batch` will now raise an `AttributeError`.

## v0.56

### Batch file encoding

`JSONLinesEncoding` and `ParquetEncoding` are thin wrappers over `BaseBatchFileEncoding`
that add no behaviour. They will be removed in v0.56.

```python
# Old (deprecated)
from singer_sdk.helpers._batch import JSONLinesEncoding, ParquetEncoding

# New
from singer_sdk.helpers._batch import BaseBatchFileEncoding

encoding = BaseBatchFileEncoding(format="jsonl")
```

### Legacy SQL/JSON Schema mapping

`singer_sdk.typing.to_jsonschema_type` and `singer_sdk.typing.to_sql_type` will be removed. Use the [`SQLToJSONSchema`](./guides/sql-tap.md#mapping-sql-types-to-json-schema) and [`JSONSchemaToSQL`](./guides/sql-target.md#mapping-json-schema-to-sql-types) classes instead.

## v0.57

### SQL module reorganization

The `singer_sdk.connectors.sql`, `singer_sdk.sinks.sql`, `singer_sdk.streams.sql`, and
top-level `singer_sdk` module no longer exports SQL classes directly. Import them from
`singer_sdk.sql` instead. The shim modules will be removed in v0.57.

```python
# Old (deprecated)
from singer_sdk import SQLConnector, SQLSink, SQLStream, SQLTap, SQLTarget
from singer_sdk.connectors.sql import SQLConnector
from singer_sdk.sinks.sql import SQLSink
from singer_sdk.streams.sql import SQLStream

# New
from singer_sdk.sql import SQLConnector, SQLSink, SQLStream, SQLTap, SQLTarget
```

See the [migration guide](./guides/consolidate-sql-imports.md) for more information.

## v0.58

### Authenticator `stream` parameter and related properties

The `stream` parameter on all authenticator constructors, the `tap_name` and `config`
properties on `APIAuthenticatorBase`, and the `create_for_stream` class methods on
`APIKeyAuthenticator`, `BearerTokenAuthenticator`, and `BasicAuthenticator` are
deprecated and will be removed in v0.58.

See the [migration guide](./guides/decouple-authenticators.md) for more information.

## 1.0

- The `RESTStream.get_next_page_token` method will no longer be called
  as part of the stream pagination process. It is replaced by the
  [`RESTStream.get_new_paginator`](singer_sdk.RESTStream.get_new_paginator).

  See the [migration guide](./guides/pagination-classes.md) for more information.

- The `singer_sdk.testing.get_standard_tap_tests` and `singer_sdk.testing.get_standard_target_tests` functions will be removed. Replace them with `singer_sdk.testing.get_tap_test_class` and `singer_sdk.testing.get_target_test_class` functions respective to generate a richer test suite.

- The `PyJWT` and `cryptography` libraries will be longer be installed by default. If you are using the `OAuthJWTAuthenticator` you will need to install [`singer-sdk[jwt]`](./dev_guide.md#extra-features).

- SQLAlchemy will be an _extra_ dependency of the SDK. You will need to update your project to depend on `singer-sdk[sql]` or depend on `sqlalchemy` directly.
