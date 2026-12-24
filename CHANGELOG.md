# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## v0.55.0 (2026-12-24)

### ✨ New

- [#3883](https://github.com/meltano/sdk/issues/3883) Print the stored states with `--read-state`
- [#3887](https://github.com/meltano/sdk/issues/3887) Set and delete stored states with `--write-state`
- [#3890](https://github.com/meltano/sdk/issues/3890) Set the state ID and namespace with command-line options
- [#3672](https://github.com/meltano/sdk/issues/3672) Respect the `Retry-After` header in the default REST backoff -- _**Thanks @Nazib65!**_
- [#3866](https://github.com/meltano/sdk/issues/3866) Store state in the destination
- [#3842](https://github.com/meltano/sdk/issues/3842) Log warnings as structured records via the `singer_sdk.warnings` logger
- [#3831](https://github.com/meltano/sdk/issues/3831) Refresh OAuth access tokens shortly before they expire -- _**Thanks @visch!**_
- [#3832](https://github.com/meltano/sdk/issues/3832) Decode Arrow's canonical JSON extension type when reading Arrow batch files
- [#3829](https://github.com/meltano/sdk/issues/3829) Streams can yield native Arrow data for Arrow BATCH files via `Stream.get_record_batches`
- [#3824](https://github.com/meltano/sdk/issues/3824) Targets can now read Arrow batches automatically and decode individual records from them
- [#3779](https://github.com/meltano/sdk/issues/3779) Build config schemas from capabilities, make `batch_config` a no-op in targets, and ignore `batch_config` without `encoding` in taps
- [#3818](https://github.com/meltano/sdk/issues/3818) Support new `START_DATE` capability that declares the `start_date` setting
- [#3767](https://github.com/meltano/sdk/issues/3767) Use temporary directory as BATCH file storage when the default local fs root (`file://`) is configured
- [#3726](https://github.com/meltano/sdk/issues/3726) Support Python 3.15
- [#3762](https://github.com/meltano/sdk/issues/3762) Add a new built-in target test for string formats (`date-time`, `uuid`, etc.)
- [#3732](https://github.com/meltano/sdk/issues/3732) Expose UUID expression helpers -- _**Thanks @AG0708!**_
- [#3747](https://github.com/meltano/sdk/issues/3747) Emit target `record_count` metrics for written records on a best-effort basis
- [#3696](https://github.com/meltano/sdk/issues/3696) Support Arrow IPC as a BATCH file encoding format
- [#3680](https://github.com/meltano/sdk/issues/3680) Add `stream_name` to structured logs
- [#3709](https://github.com/meltano/sdk/issues/3709) Add Singer message writer helpers to `singerlib`
- [#3706](https://github.com/meltano/sdk/issues/3706) Always include core fields in catalog entry dict output
- [#3704](https://github.com/meltano/sdk/issues/3704) Expose a new `Catalog.from_entries` to build a catalog from a list of catalog entries
- [#3703](https://github.com/meltano/sdk/issues/3703) Allow `record_counter` without a stream and tag only provided values
- [#3700](https://github.com/meltano/sdk/issues/3700) Add a new `AuthenticationError` exception type and raise it when OAuth token requests fail
- [#3666](https://github.com/meltano/sdk/issues/3666) Include Python exception notes in structured logging output
- [#3659](https://github.com/meltano/sdk/issues/3659) Report all record validation errors instead of only the first -- _**Thanks @Lemonnycodes!**_
- [#3657](https://github.com/meltano/sdk/issues/3657) Expose `emit_activate_version_messages` as a built-in tap setting
- [#3639](https://github.com/meltano/sdk/issues/3639) Always retry HTTP 429 errors, regardless of the `extra_retry_statuses` value
- [#3644](https://github.com/meltano/sdk/issues/3644) Allow target implementations to completely control how new Sink instances are created

### 🐛 Fixes

- [#3914](https://github.com/meltano/sdk/issues/3914) Accept `batch_config` in targets that declare the `BATCH` capability
- add blank line before All Contributors badge in README
- [#3896](https://github.com/meltano/sdk/issues/3896) Keep every cost domain in the REST stream sync cost total
- [#3884](https://github.com/meltano/sdk/issues/3884) Reject duplicate stream names during discovery -- _**Thanks @cheese-and-cod!**_
- [#3864](https://github.com/meltano/sdk/issues/3864) Update minor and patch updates to python dependencies
- [#3839](https://github.com/meltano/sdk/issues/3839) Stop Python EOL warnings from failing the tests of a new tap or target
- [#3833](https://github.com/meltano/sdk/issues/3833) Fill in config defaults before checking required settings, regardless of JSON schema keyword order
- [#3822](https://github.com/meltano/sdk/issues/3822) Close runner-owned target input files after synchronization
- [#3819](https://github.com/meltano/sdk/issues/3819) Preserve legacy JSONPath `[*]` behavior for single/scalar objects
- Update and make Python EOL warnings less aggressive (1 year -> 6 months)
- [#3804](https://github.com/meltano/sdk/issues/3804) Ensure state partition context is a writable object
- [#3799](https://github.com/meltano/sdk/issues/3799) Avoid adding parent/partitioning context for full-table child streams
- [#3795](https://github.com/meltano/sdk/issues/3795) Restore unconditional `stream_name` field in structured logs
- [#3788](https://github.com/meltano/sdk/issues/3788) Make target state emission robust to non-JSON-serializable values
- [#3782](https://github.com/meltano/sdk/issues/3782) Bump simpleeval to 1.0.8
- [#3773](https://github.com/meltano/sdk/issues/3773) Remove default storage root value from the BATCH configuration JSON schema
- [#3769](https://github.com/meltano/sdk/issues/3769) When parsing settings from the environment, look for a `.env` starting in the current working directory so projects can find the local `.env` even when the virtualenv is not in the project tree
- [#3749](https://github.com/meltano/sdk/issues/3749) Quiet down noisy null replication key bookmark advancement logs
- [#3727](https://github.com/meltano/sdk/issues/3727) Retain returned OAuth refresh tokens -- _**Thanks @ryanduguid!**_
- [#3728](https://github.com/meltano/sdk/issues/3728) Normalize single-element OpenAPI `allOf` object schemas
- [#3721](https://github.com/meltano/sdk/issues/3721) Catch `TypeError` in addition to `ValueError` when parsing timestamps in received records
- [#3714](https://github.com/meltano/sdk/issues/3714) Preserve other OpenAPI schema keywords when normalizing `anyOf` members
- [#3710](https://github.com/meltano/sdk/issues/3710) Normalize nullable-only `anyOf` members in OpenAPI specs
- [#3711](https://github.com/meltano/sdk/issues/3711) Raise EmptySchemaTypeError for empty date schema types
- [#3708](https://github.com/meltano/sdk/issues/3708) Reuse single `time_extracted` timestamp for mapped records
- [#3684](https://github.com/meltano/sdk/issues/3684) Surface GraphQL errors returned in the response body -- _**Thanks @Poudel-Sanskriti!**_
- [#3698](https://github.com/meltano/sdk/issues/3698) Handle multiple cancellation/interruption signals
- [#3046](https://github.com/meltano/sdk/issues/3046) Preserve full schema for unselected catalog streams
- [#3697](https://github.com/meltano/sdk/issues/3697) Make the `Sink.clean_up()` method a no-op by default
- [#3676](https://github.com/meltano/sdk/issues/3676) Convert class-scoped fixtures in built-in integration tests into `@classmethod`s
- [#3663](https://github.com/meltano/sdk/issues/3663) Ensure filesystem write transaction in closed in file-based taps
- [#3660](https://github.com/meltano/sdk/issues/3660) Enforce `@override` decorator via ty
- [#3658](https://github.com/meltano/sdk/issues/3658) Remove `TapCapabilities.ACTIVATE_VERSION` in favor of `PluginCapabilities.ACTIVATE_VERSION`
- [#3653](https://github.com/meltano/sdk/issues/3653) Update SQL tap and target templates to use `Mapping` instead of `dict` to annotate the read-only config object
- [#3646](https://github.com/meltano/sdk/issues/3646) Avoid logging full URLs in HTTP metrics (i.e. `_LOG_REQUEST_METRIC_URLS` has no effect now)
- [#3645](https://github.com/meltano/sdk/issues/3645) Remove noisy `context` tag from `http_request_duration` metric log
- [#3643](https://github.com/meltano/sdk/issues/3643) Handle Python EOL warnings dynamically in template test configuration
- [#3641](https://github.com/meltano/sdk/issues/3641) Bump minimal required Tox to 4.53 and update configuration in templates

### ⚙️ Under the Hood

- [#3897](https://github.com/meltano/sdk/issues/3897) Set default dict keys with `setdefault`
- [#3843](https://github.com/meltano/sdk/issues/3843) Decode Arrow files lazily
- [#3821](https://github.com/meltano/sdk/issues/3821) Use lazy imports on Python 3.15
- Sort metadata keys meeaningfully in generated JSON schemas
- [#3806](https://github.com/meltano/sdk/issues/3806) Align config schema generation for file-based taps with other plugin bases
- [#3784](https://github.com/meltano/sdk/issues/3784) Specify version when `singer_sdk.typing.to_jsonschema_type` and `singer_sdk.typing.to_sql_type` will be removed
- [#3766](https://github.com/meltano/sdk/issues/3766) Standarize the type annotation of "primary keys" / "key properties" accross the codebase
- [#3764](https://github.com/meltano/sdk/issues/3764) Update singerlib catalog classes type annotations to accept a more generic mapping type instead of `dict`
- [#3755](https://github.com/meltano/sdk/issues/3755) Remove automatic repr from catalog dataclasses
- [#3754](https://github.com/meltano/sdk/issues/3754) Make the `MetadataMapping.__getitem__` key param positional-only
- [#3753](https://github.com/meltano/sdk/issues/3753) Make the constructors of low-level Singer metadata classes keyword-only
- [#3752](https://github.com/meltano/sdk/issues/3752) Define explicit public exports for Singer SDK modules
- [#3731](https://github.com/meltano/sdk/issues/3731) Use more idiomatic implementation for `singer_sdk.authenticators.SingletonMeta`
- [#3705](https://github.com/meltano/sdk/issues/3705) Improve typing of `MetadataMapping.root`
- Apply missing `@override` decorators to the codebase
- [#3648](https://github.com/meltano/sdk/issues/3648) Annotate `config` as an immutable mapping in more places
- [#3636](https://github.com/meltano/sdk/issues/3636) Improve type narrowing for null streamp map expressions
- [#3635](https://github.com/meltano/sdk/issues/3635) Make the `tests` attribute of `SingerTestSuite` for built-in integration tests a covariant type
- [#3634](https://github.com/meltano/sdk/issues/3634) Fix some types in stream map expression evaluation

### ⚡ Performance Improvements

- [#3687](https://github.com/meltano/sdk/issues/3687) Improve record and schema flattening performance

### 📚 Documentation Improvements

- [#3905](https://github.com/meltano/sdk/issues/3905) List the target state options in the CLI reference
- [#3898](https://github.com/meltano/sdk/issues/3898) Add cheese-and-cod as a contributor for code
- [#3880](https://github.com/meltano/sdk/issues/3880) Add Nazib65 as a contributor for code
- [#3879](https://github.com/meltano/sdk/issues/3879) Open the source links in a new tab
- [#3878](https://github.com/meltano/sdk/issues/3878) Name the branch or tag in the source links of each docs version
- [#3876](https://github.com/meltano/sdk/issues/3876) Point the source links to the file that defines each object
- [#3838](https://github.com/meltano/sdk/issues/3838) Fix cross-reference warning in BATCH guide page
- Update docs/CONTRIBUTING.md
- [#3682](https://github.com/meltano/sdk/issues/3682) Clean up property docstrings

## v0.54.9 (2026-10-19)

### 🐛 Fixes

- [#3819](https://github.com/meltano/sdk/issues/3819) Preserve legacy JSONPath `[*]` behavior for single/scalar objects

## v0.54.8 (2026-10-12)

### 🐛 Fixes

- Update and make Python EOL warnings less aggressive (1 year -> 6 months)

## v0.54.7 (2026-09-29)

### 🐛 Fixes

- [#3804](https://github.com/meltano/sdk/issues/3804) Ensure state partition context is a writable object

## v0.54.6 (2026-09-13)

### 🐛 Fixes

- Bump simpleeval to 1.0.8

## v0.54.5 (2026-06-16)

### 🐛 Fixes

- [#3677](https://github.com/meltano/sdk/issues/3677) Convert class-scoped fixtures in built-in integration tests into `@classmethod`s (#3676)

## v0.54.4 (2026-05-28)

### 🐛 Fixes

- [#3654](https://github.com/meltano/sdk/issues/3654) Emitted `ACTIVATE_VERSION` messages now honor the stream aliases configured with stream maps

## v0.54.3 (2026-05-27)

### 🐛 Fixes

- [#3650](https://github.com/meltano/sdk/issues/3650) Ensure stream name is included in log message when ACTIVATE_VERSION forces \_sdc metadata columns

## v0.54.2 (2026-05-18)

### 🐛 Fixes

- [#3632](https://github.com/meltano/sdk/issues/3632) Honor `state_partitioning_keys` declared as class attributes

## v0.54.1 (2026-05-15)

### 🐛 Fixes

- [#3628](https://github.com/meltano/sdk/issues/3628) Avoid logging full context dictionary

## v0.54.0 (2026-05-11)

### ✨ New

- [#3618](https://github.com/meltano/sdk/issues/3618) New `RESTStream.get_http_request` method to construct the HTTP request for a stream
- [#3613](https://github.com/meltano/sdk/issues/3613) Normalize two-element `oneOf` schema members where one of them is the null type, into a single nullable schema
- [#3612](https://github.com/meltano/sdk/issues/3612) Automatically quote fully-qualified table names based on the corresponding database dialect
- [#3594](https://github.com/meltano/sdk/issues/3594) Use `mdformat` in tap, target and mapper templates to format markdown files
- [#3582](https://github.com/meltano/sdk/issues/3582) Run zizmor to harden GitHub Action workflows in tap, target and mapper templates
- [#3569](https://github.com/meltano/sdk/issues/3569) Normalize individual members in `anyOf` members in OpenAPI specs
- [#3568](https://github.com/meltano/sdk/issues/3568) Normalize individual members in `oneOf` members in OpenAPI specs
- [#3555](https://github.com/meltano/sdk/issues/3555) OpenAPI schema normalization now drops `pattern` keys to avoid issues in downstream consumers where they might not be able to parse the regex pattern
- [#3513](https://github.com/meltano/sdk/issues/3513) Use dynamic versioning in tap, target and mapper templates
- [#3510](https://github.com/meltano/sdk/issues/3510) Deprecate `BasePageNumberPaginator` and `BaseOffsetPaginator` in favor of `PageNumberPaginator` and `OffsetPaginator`, respectively
- [#3500](https://github.com/meltano/sdk/issues/3500) Use `singer-sdk/<version>` as the default User-Agent header
- [#3373](https://github.com/meltano/sdk/issues/3373) Support arbitrary properties for `x-sql-datatype` in `x-sql-datatype-properties`
- [#3435](https://github.com/meltano/sdk/issues/3435) Automatic retries of OAuth token requests
- [#3407](https://github.com/meltano/sdk/issues/3407) Set `Stream.replication_key` in metadata as the default replication key
- [#3415](https://github.com/meltano/sdk/issues/3415) Add `flattening_separator` as an additional flattening config -- _**Thanks @iamlorax!**_
- [#3399](https://github.com/meltano/sdk/issues/3399) Add AGENTS.md/CLAUDE.md to templates

### 🐛 Fixes

- [#3611](https://github.com/meltano/sdk/issues/3611) Force streams with custom state partitioning keys to be non-resumable
- [#3605](https://github.com/meltano/sdk/issues/3605) Remove extremely noisy debug logging from expression evaluation
- [#3595](https://github.com/meltano/sdk/issues/3595) Support `simpleeval` 1.0.5+ by subclassing `simpleeval.EvalWithCompoundTypes`
- [#3580](https://github.com/meltano/sdk/issues/3580) Use `requests~=2.33.0` in tap and target templates
- [#3578](https://github.com/meltano/sdk/issues/3578) Align tap, target and mapper pyproject configurations
- [#3577](https://github.com/meltano/sdk/issues/3577) Make tap, target and mapper GitHub workflows consistent
- [#3576](https://github.com/meltano/sdk/issues/3576) Match default settings to selected authentication method
- [#3573](https://github.com/meltano/sdk/issues/3573) Use `strict = true` in pytest config
- [#3560](https://github.com/meltano/sdk/issues/3560) Stream maps expressions referencing modules broken
- [#3558](https://github.com/meltano/sdk/issues/3558) Use only `astral-sh/setup-uv` in GitHub workflows
- [#3556](https://github.com/meltano/sdk/issues/3556) Ensure parent stream records are emitted in auto-generated tap tests
- [#3557](https://github.com/meltano/sdk/issues/3557) Configure package version in templates to be dynamic
- [#3553](https://github.com/meltano/sdk/issues/3553) Resolve `$ref`s in `additionalProperties`
- [#3535](https://github.com/meltano/sdk/issues/3535) Emit a warning when running on a (near) EOL Python
- [#3534](https://github.com/meltano/sdk/issues/3534) Update SQL tap and target templates to reflect module reorganization
- [#3530](https://github.com/meltano/sdk/issues/3530) The `BasicAuthenticator` class is no longer deprecated
- [#3515](https://github.com/meltano/sdk/issues/3515) Remove `.secrets` directory and instead ignore any `config.json` file at the root
- [#3514](https://github.com/meltano/sdk/issues/3514) Remove references to legacy `user_agent` setting
- [#3504](https://github.com/meltano/sdk/issues/3504) Update templates
- [#3512](https://github.com/meltano/sdk/issues/3512) Remove legacy license classifier from project metadata (made redundant by PEP 639 metadata)
- [#3508](https://github.com/meltano/sdk/issues/3508) Correctly load private key with passphrase in JWT-based authenticator
- [#3503](https://github.com/meltano/sdk/issues/3503) Remove `# noqa: ERA001` comments from templates
- [#3480](https://github.com/meltano/sdk/issues/3480) Update templates
- [#3474](https://github.com/meltano/sdk/issues/3474) Update templates
- [#3465](https://github.com/meltano/sdk/issues/3465) Treat `sqlalchemy.types.Float` and `sqlalchemy.types.Numeric` as distinct types when mapping them to JSON schema in preparation for SQLAlchemy 2.1
- [#3462](https://github.com/meltano/sdk/issues/3462) Uncap optional `s3fs` dependency to prevent it from going stale
- [#3461](https://github.com/meltano/sdk/issues/3461) Require Tox 4.32+ in templates
- [#3460](https://github.com/meltano/sdk/issues/3460) Add agent instruction to keep project settings in sync with `meltano.yml`
- [#3424](https://github.com/meltano/sdk/issues/3424) Make the `context` parameter of `Stream.get_replication_key_signpost()` optional and default to `None`
- [#3443](https://github.com/meltano/sdk/issues/3443) Use a more strict configuration for pytest and mypy in templates

### ⚙️ Under the Hood

- [#3624](https://github.com/meltano/sdk/issues/3624) Update types to match new inline type annotations in Requests
- [#3622](https://github.com/meltano/sdk/issues/3622) Split type parameters for Singer reader and writer protocols
- [#3610](https://github.com/meltano/sdk/issues/3610) Handle state increment logic for state partitioning keys in state manager helper
- [#3589](https://github.com/meltano/sdk/issues/3589) Import `DatetimeErrorTreatmentEnum` from `singer_sdk.helpers.conform`
- [#3587](https://github.com/meltano/sdk/issues/3587) Import `TypeConformanceLevel` from `singer_sdk.helpers.conform`
- [#3581](https://github.com/meltano/sdk/issues/3581) Use `dict(...)` to copy the default functions supported in stream maps
- [#3575](https://github.com/meltano/sdk/issues/3575) Rename `IgnorableSyncError` -> `SkippableSyncError`
- [#3541](https://github.com/meltano/sdk/issues/3541) Documented removals slated for v0.57
- [#3540](https://github.com/meltano/sdk/issues/3540) Remove unused `Stream.reset_state_progress_markers` method
- [#3539](https://github.com/meltano/sdk/issues/3539) Use the `@warnings.deprecated` decorator directly
- [#3538](https://github.com/meltano/sdk/issues/3538) Use only up to the month part of the EOL dates
- [#3536](https://github.com/meltano/sdk/issues/3536) Documented removals slated for v0.56 and updated warning messages
- [#3529](https://github.com/meltano/sdk/issues/3529) Removed the `PluginBase.config_from_cli_args` method, which has not been used for a while
- [#3528](https://github.com/meltano/sdk/issues/3528) Moved `DatetimeErrorTreatmentEnum` and `TypeConformanceLevel` from private `singer_sdk.helpers._typing` to a public `singer_sdk.helpers.conforming` module
- [#3527](https://github.com/meltano/sdk/issues/3527) Avoid redundant instance `datetime.datetime` check
- [#3518](https://github.com/meltano/sdk/issues/3518) Consolidate exception definitions into the `singer_sdk.exceptions` module
- [#3516](https://github.com/meltano/sdk/issues/3516) Formalize our exception hierarchy
- [#3507](https://github.com/meltano/sdk/issues/3507) Updated type annotation for `Stream.state_partitioning_keys` to allow a tuple of strings
- [#3502](https://github.com/meltano/sdk/issues/3502) Update `RESTStream.get_url_params` return type annotation to only support dictionaries
- [#3498](https://github.com/meltano/sdk/issues/3498) Set default `User-Agent` even if user overrides `http_headers`
- [#3497](https://github.com/meltano/sdk/issues/3497) Fixed the type annotation for the `refs` attribute of the `singer_sdk.singerlib.resolve_schema_references` function
- [#3467](https://github.com/meltano/sdk/issues/3467) Added default type of `Any` to `RESTStream` type parameter
- [#3377](https://github.com/meltano/sdk/issues/3377) Move stream state manipulation into a state management class
- [#3429](https://github.com/meltano/sdk/issues/3429) Enable Ruff `FURB` rules
- [#3441](https://github.com/meltano/sdk/issues/3441) Move `plugin_cli` implementation to private module `singer_sdk.cli._decorator`

### 📚 Documentation Improvements

- [#3593](https://github.com/meltano/sdk/issues/3593) When both uv and Poetry commands or configs are displayed in tabs, make the uv version the default
- [#3572](https://github.com/meltano/sdk/issues/3572) Remove redundant usage of `typing.ClassVar` in examples
- [#3544](https://github.com/meltano/sdk/issues/3544) Documented removals slated for v0.58
- [#3543](https://github.com/meltano/sdk/issues/3543) Documented pending deprecations
- [#3537](https://github.com/meltano/sdk/issues/3537) Documented removals slated for v0.54
- [#3533](https://github.com/meltano/sdk/issues/3533) Added `NumberType` to reference index page
- [#3531](https://github.com/meltano/sdk/issues/3531) Avoid documenting deprecated authenticator method `create_for_stream`
- [#3525](https://github.com/meltano/sdk/issues/3525) Sort `Returns`, `Yields` and `Raises` sections in docstrings in a consistent way
- [#3501](https://github.com/meltano/sdk/issues/3501) Fix links from porting and parent-child guide to API reference
- [#3482](https://github.com/meltano/sdk/issues/3482) Format Python code blocks in Markdown files with native Ruff support
- [#3457](https://github.com/meltano/sdk/issues/3457) Align function names in SQL target example
- [#3452](https://github.com/meltano/sdk/issues/3452) Use Sphinx 9.1 to build docs
- [#3451](https://github.com/meltano/sdk/issues/3451) Configure docs to build with Python 3.14 explicitly
- [#3448](https://github.com/meltano/sdk/issues/3448) Fix typos in parent-child streams -- _**Thanks @ralichkov!**_

### 📦 Packaging changes

- [#3463](https://github.com/meltano/sdk/issues/3463) Uncap `hatchling` build dependency

## v0.53.7 (2026-04-15)

### 🐛 Fixes

- [#3601](https://github.com/meltano/sdk/issues/3601) Support `simpleeval` 1.0.5+ by subclassing `simpleeval.EvalWithCompoundTypes`

## v0.53.6 (2026-03-13)

### 🐛 Fixes

- [#3562](https://github.com/meltano/sdk/issues/3562) Constrain `simpleeval` dependency to prevent issues when using `json` in stream maps expressions

## v0.53.5 (2026-01-06)

### 🐛 Fixes

- [#3436](https://github.com/meltano/sdk/issues/3436) Do not try to parse the error response from the OAuth token request as JSON to avoid deserialization errors
- [#3432](https://github.com/meltano/sdk/issues/3432) Add details to the `variant` prompt in templates
- [#3426](https://github.com/meltano/sdk/issues/3426) Update template dependencies
- [#3412](https://github.com/meltano/sdk/issues/3412) Add concurrency config to CI workflows in templates
- [#3411](https://github.com/meltano/sdk/issues/3411) Simplify Python version handling in templates

### 📚 Documentation Improvements

- [#3417](https://github.com/meltano/sdk/issues/3417) Bump the furo theme to 2025.12.19

### 📦 Packaging changes

- [#3405](https://github.com/meltano/sdk/issues/3405) Bump build requirement hatchling to 1.28.0

## v0.53.4 (2025-11-28)

### 🐛 Fixes

- [#3393](https://github.com/meltano/sdk/issues/3393) Make `StreamSchema.get_stream_schema` generic to avoid downstream warnings about violation of the LSP

### ⚙️ Under the Hood

- [#3391](https://github.com/meltano/sdk/issues/3391) Move to monthly instead of weekly updates to pre-commit hooks in templates

## v0.53.3 (2025-11-25)

### 🐛 Fixes

- [#3387](https://github.com/meltano/sdk/issues/3387) Do not leave dangling `nullable` field in OpenAPI schema properties
- [#3386](https://github.com/meltano/sdk/issues/3386) Do not add `"type": ["null"]` to OpenAPI spec properties without a type
- [#3380](https://github.com/meltano/sdk/issues/3380) Use pytest 9+ in templates

### ⚙️ Under the Hood

- [#3388](https://github.com/meltano/sdk/issues/3388) Deprecate `Stream.reset_state_progress_markers` since it is not being used

## v0.53.2 (2025-11-19)

### 🐛 Fixes

- [#3378](https://github.com/meltano/sdk/issues/3378) Revert "feat(taps): Queue parent contexts and sync child streams only when the queue is full (#3058)"

## v0.53.1 (2025-11-19)

### 🐛 Fixes

- [#3374](https://github.com/meltano/sdk/issues/3374) For log-based streams, write starting bookmark to the state to ensure the sync runs "incrementally"

## v0.53.0 (2025-11-18)

### ✨ New

- [#3369](https://github.com/meltano/sdk/issues/3369) In OpenAPI schema normalization, treat all fields as `nullable` unless they are part of a primary key
- [#3058](https://github.com/meltano/sdk/issues/3058) Queue parent contexts and sync child streams only when the queue is full
- [#3364](https://github.com/meltano/sdk/issues/3364) Normalize `allOf` components in OpenAPI spec schemas
- [#3363](https://github.com/meltano/sdk/issues/3363) Add `flattening_max_key_length` configuration option
- [#3359](https://github.com/meltano/sdk/issues/3359) Log response header names when backing off requests
- [#3348](https://github.com/meltano/sdk/issues/3348) Automatic normalization of OpenAPI schema features
- [#3329](https://github.com/meltano/sdk/issues/3329) Add new IDN/IRI JSON Schema types

### 🐛 Fixes

- [#3368](https://github.com/meltano/sdk/issues/3368) Migrate from `backoff` to `python-backoff`
- [#3367](https://github.com/meltano/sdk/issues/3367) Remove `branches` condition from pull request workflow trigger
- [#3340](https://github.com/meltano/sdk/issues/3340) Track table preparation to prevent data loss on schema changes
- [#3357](https://github.com/meltano/sdk/issues/3357) Update dependencies and `meltano.yml` in templates, use `SchemaDirectory`
- [#3354](https://github.com/meltano/sdk/issues/3354) Fix class docstrings in tap, target and mapper templates
- [#3352](https://github.com/meltano/sdk/issues/3352) Update templates

### ⚙️ Under the Hood

- [#3355](https://github.com/meltano/sdk/issues/3355) Make the deprecation warning in `singer_sdk.sinks.sql` more specific

### 📚 Documentation Improvements

- [#3362](https://github.com/meltano/sdk/issues/3362) Move SQL tap, target and stream docs to reflect their location in the package
- [#3358](https://github.com/meltano/sdk/issues/3358) Fix code examples in SQL target guide

### 📦 Packaging changes

- [#3360](https://github.com/meltano/sdk/issues/3360) Require Pytest 9+

## v0.52.5 (2025-10-30)

### 🐛 Fixes

- [#3350](https://github.com/meltano/sdk/issues/3350) Configuration schema now reflects that casting to `bool(...)` in stream map `__filter__` expressions is not required
- [#3349](https://github.com/meltano/sdk/issues/3349) Update templates

## v0.52.4 (2025-10-28)

### 🐛 Fixes

- [#3346](https://github.com/meltano/sdk/issues/3346) Preserve properties with empty JSON schema when flattening them
- [#3345](https://github.com/meltano/sdk/issues/3345) Use tuple primary keys in tap templates

## v0.52.3 (2025-10-28)

### 🐛 Fixes

- [#3343](https://github.com/meltano/sdk/issues/3343) Fix regression in v0.52.0 where the `auth` attribute was removed from the `RESTStream.requests_session` instance
- [#3333](https://github.com/meltano/sdk/issues/3333) Add more context and clear instructions to cookiecutter prompts

### 📚 Documentation Improvements

- [#3338](https://github.com/meltano/sdk/issues/3338) Document how to cast values to different data types in inline stream maps
- [#3337](https://github.com/meltano/sdk/issues/3337) FAQ - my stream sync is not resumed after it is interrupted in the middle of a run
- [#3336](https://github.com/meltano/sdk/issues/3336) Explain parameter replacement in parent-child streams
- [#3335](https://github.com/meltano/sdk/issues/3335) Improve documentation around extended JSONPath parser
- [#3332](https://github.com/meltano/sdk/issues/3332) Clarify that JSONL batch files should contain raw records and not Singer `RECORD` messages
- [#3331](https://github.com/meltano/sdk/issues/3331) Document that multiple state messages can be output from a single target run

## v0.52.2 (2025-10-22)

### 🐛 Fixes

- [#3328](https://github.com/meltano/sdk/issues/3328) Support MIT as a license option in templates
- [#3327](https://github.com/meltano/sdk/issues/3327) Emit a log when requesting a new access token in OAuth taps

## v0.52.1 (2025-10-22)

### 📦 Packaging changes

- [#3325](https://github.com/meltano/sdk/issues/3325) Fix `python_version` marker in `backoff` dependency

## v0.52.0 (2025-10-21)

### ✨ New

- [#3311](https://github.com/meltano/sdk/issues/3311) New `Stream.preprocess_context` lets developers make changes to the stream context before it is frozen

### 🐛 Fixes

- [#3322](https://github.com/meltano/sdk/issues/3322) Improved error message when a request is being retried, including URL path and status code
- [#3313](https://github.com/meltano/sdk/issues/3313) Ignore the `Programming Language :: Python :: 3 :: Only` classifier when generating `--about` output
- [#3312](https://github.com/meltano/sdk/issues/3312) Update template readmes to use fewer commands

### ⚙️ Under the Hood

- [#3321](https://github.com/meltano/sdk/issues/3321) Delay stream request authentication until right before the request is sent, so the request is re-authenticated if it needs to be retried
- [#3315](https://github.com/meltano/sdk/issues/3315) Pass stream logger to the backoff handler
- [#3314](https://github.com/meltano/sdk/issues/3314) Add `schema` to extra log fields when schema validation fails

### 📚 Documentation Improvements

- [#3316](https://github.com/meltano/sdk/issues/3316) Update annotation of `backoff_wait_generator` in example

## v0.51.0 (2025-10-17)

### ✨ New

- [#3307](https://github.com/meltano/sdk/issues/3307) Allow the user to override stream and sink meters (i.e. counters & timers)

### ⚙️ Under the Hood

- [#3302](https://github.com/meltano/sdk/issues/3302) In target logs, put the sink name in a trailing position

## v0.50.2 (2025-10-06)

### 🐛 Fixes

- [#3297](https://github.com/meltano/sdk/issues/3297) Honor the `_LOG_REQUEST_METRICS` stream parameter

## v0.50.1 (2025-10-03)

### 🐛 Fixes

- [#3295](https://github.com/meltano/sdk/issues/3295) Ensure plugins advertise `structured-logging` capability

## v0.50.0 (2025-10-01)

### ✨ New

- [#3279](https://github.com/meltano/sdk/issues/3279) Emit structured logs and document this new capability for downstream consumers

### 🐛 Fixes

- [#3287](https://github.com/meltano/sdk/issues/3287) Handle presence of `charset` in `Content-Type` header when retrieving schema from OpenAPI spec
- [#3286](https://github.com/meltano/sdk/issues/3286) Only write starting replication value for incremental streams -- _**Thanks @ReubenFrankel!**_

### ⚙️ Under the Hood

- [#3292](https://github.com/meltano/sdk/issues/3292) Remove deprecated `SingerMetricsFormatter`
- [#3291](https://github.com/meltano/sdk/issues/3291) Remove unsupported `common_options` module
- [#3290](https://github.com/meltano/sdk/issues/3290) Remove `metrics_log_level` setting in favor of application log level
- [#3289](https://github.com/meltano/sdk/issues/3289) Move some noisy logs to the DEBUG level
- [#3281](https://github.com/meltano/sdk/issues/3281) Emit structured exception information
- [#3285](https://github.com/meltano/sdk/issues/3285) Use the stream logger to log events in HTTP streams
- [#3283](https://github.com/meltano/sdk/issues/3283) Pass around raw `Point` instance for metrics
- [#3282](https://github.com/meltano/sdk/issues/3282) Avoid printing raw tracebacks to keep stderr clean

## v0.49.1 (2025-09-14)

### 🐛 Fixes

- [#3275](https://github.com/meltano/sdk/issues/3275) Add setter method to deprecated `APIAuthenticatorBase.tap_name` property

## v0.49.0 (2025-09-11)

### ✨ New

- [#3262](https://github.com/meltano/sdk/issues/3262) By default `ObjectType` fields now use `additionalProperties: true`
- [#3196](https://github.com/meltano/sdk/issues/3196) Use `ty` to check types in tap, target and mapper templates

### 🐛 Fixes

- [#3257](https://github.com/meltano/sdk/issues/3257) Add `DecimalType` alias for `NumberType`

### ⚙️ Under the Hood

- [#3269](https://github.com/meltano/sdk/issues/3269) Move all SQLAlchemy-related classes to `singer_sdk.sql`, deprecate old locations and add a `sql` dependency extra
- [#3268](https://github.com/meltano/sdk/issues/3268) Deprecate the `stream` attribute in authenticator constructors and also deprecate the `create_for_stream` method
- [#3267](https://github.com/meltano/sdk/issues/3267) Use `typing.override` in mapper and tap templates
- [#3177](https://github.com/meltano/sdk/issues/3177) Remove unused `plugin_type` attribute from test template classes
- [#3253](https://github.com/meltano/sdk/issues/3253) Use slotted dataclasses

### 📚 Documentation Improvements

- [#3258](https://github.com/meltano/sdk/issues/3258) Update docs landing page
- [#3254](https://github.com/meltano/sdk/issues/3254) Link to https://github.com/meltano/sdk/contribute

### 📦 Packaging changes

- [#3252](https://github.com/meltano/sdk/issues/3252) Dropped support for Python 3.9

## v0.48.1 (2025-08-21)

### ✨ New

- [#3238](https://github.com/meltano/sdk/issues/3238) Auto-detect and load YAML-formatted OpenAPI specs
- [#3227](https://github.com/meltano/sdk/issues/3227) Get the supported Python versions in `--about` output from PyPI classifiers if they are available
- [#3226](https://github.com/meltano/sdk/issues/3226) Declare Python 3.14 support in templates
- [#3223](https://github.com/meltano/sdk/issues/3223) Add a metrics exclusion filter
- [#3222](https://github.com/meltano/sdk/issues/3222) Dropped support for Python 3.9 in tap, target and mapper templates

### 🐛 Fixes

- [#3236](https://github.com/meltano/sdk/issues/3236) Restore `<4` Python version constraint for `backoff` dependency
- [#3234](https://github.com/meltano/sdk/issues/3234) Avoid spamming warnings when record field is not found in schema
- [#3216](https://github.com/meltano/sdk/issues/3216) Use `uv` in templates README
- [#3215](https://github.com/meltano/sdk/issues/3215) Set the dependabot ecosystem to `uv` in templates
- [#3214](https://github.com/meltano/sdk/issues/3214) Remove duplicate prefix from generated `.env` in templates
- [#3212](https://github.com/meltano/sdk/issues/3212) Update the type annotation of `RESTStream.backoff_runtime` to support any number type

### ⚙️ Under the Hood

- [#3233](https://github.com/meltano/sdk/issues/3233) Raise a `DiscoveryError` when schema for stream is not provided
- [#3231](https://github.com/meltano/sdk/issues/3231) Add type parameters to decorated request function
- [#3228](https://github.com/meltano/sdk/issues/3228) Move exception when schema is not provided to the stream outside of the constructor

### 📦 Packaging changes

- [#3224](https://github.com/meltano/sdk/issues/3224) Bump hatch-vcs to 0.5.0

## v0.48.0 (2025-08-04)

### ✨ New

- [#3207](https://github.com/meltano/sdk/issues/3207) Automatically handle OpenAPI 2.0 and 3.0 specs
- [#3200](https://github.com/meltano/sdk/issues/3200) Expose new variable `__original_stream_name__` in stream maps -- _**Thanks @ReubenFrankel!**_
- [#3198](https://github.com/meltano/sdk/issues/3198) Update SQL tap and target templates with latest APIs
- [#3190](https://github.com/meltano/sdk/issues/3190) Added an extensible API for stream schema sources
- [#3189](https://github.com/meltano/sdk/issues/3189) Added `.env.example` files to tap, target and mapper templates
- [#3188](https://github.com/meltano/sdk/issues/3188) Update tap, target and mapper dependencies in templates
- [#3151](https://github.com/meltano/sdk/issues/3151) Define internal schema for `stream_maps`
- [#3141](https://github.com/meltano/sdk/issues/3141) Support disabling stream pagination logic -- _**Thanks @ReubenFrankel!**_

### 🐛 Fixes

- [#3165](https://github.com/meltano/sdk/issues/3165) Honor order of primary key columns when creating an empty table
- [#3160](https://github.com/meltano/sdk/issues/3160) Make output of `--about --format=markdown` compliant with CommonMark
- [#3147](https://github.com/meltano/sdk/issues/3147) Run mypy in templates inside of a virtualenv including the package
- [#3148](https://github.com/meltano/sdk/issues/3148) Fixed the return type of `RESTStream.get_new_paginator` to indicate returning `None` is supported to indicate no pagination
- [#3145](https://github.com/meltano/sdk/issues/3145) Handle logging configuration not found gracefully
- [#3065](https://github.com/meltano/sdk/issues/3065) Revert table name splitting by `-` in SQL targets when `default_target_schema` is set, introduced in #3020
- [#3127](https://github.com/meltano/sdk/issues/3127) Ensure Singer SDK warnings are logged
- [#3114](https://github.com/meltano/sdk/issues/3114) Centralize state writing to avoid emitting duplicate STATE messages

### ⚙️ Under the Hood

- [#3206](https://github.com/meltano/sdk/issues/3206) Make `RESTStream.records_jsonpath` read-only by default
- [#3204](https://github.com/meltano/sdk/issues/3204) Make `get_stream_schema` the public API of the `StreamSchema` descriptor
- [#3203](https://github.com/meltano/sdk/issues/3203) Make `SchemaSource` generic on any hashable key type
- [#3201](https://github.com/meltano/sdk/issues/3201) Make `capabilities` a proper class attribute for tap, target and mapper classes
- [#3187](https://github.com/meltano/sdk/issues/3187) Consolidate test parameters in built-in tests
- [#3181](https://github.com/meltano/sdk/issues/3181) Update type annotations of some functions to indicate they accept string path or a path-like object
- [#3180](https://github.com/meltano/sdk/issues/3180) Remove no-op deadcode for handling secret values
- [#3178](https://github.com/meltano/sdk/issues/3178) Check explicitly for a `BaseTestClass` subclass when generating built-in tests
- [#3175](https://github.com/meltano/sdk/issues/3175) Add type parameters to generic `SingerTestRunner` class
- [#3172](https://github.com/meltano/sdk/issues/3172) Use explicit submodule imports
- [#3166](https://github.com/meltano/sdk/issues/3166) Use the `jsonschema` validator instance directly instead of routing through `jsonschema.validators.validator_for`
- [#3164](https://github.com/meltano/sdk/issues/3164) Rename `TestSuite` → `SingerTestSuite` to prevent a pytest test collection warning
- [#3153](https://github.com/meltano/sdk/issues/3153) Read config files early
- [#3152](https://github.com/meltano/sdk/issues/3152) Use a `click` callback to parse config input arguments and deprecate `PluginBase.config_from_cli_args`
- [#3144](https://github.com/meltano/sdk/issues/3144) Pass catalog and state files early and pass the corresponding dictionaries to the tap class
- [#3123](https://github.com/meltano/sdk/issues/3123) Remove `Faker` class from stream maps
- [#3121](https://github.com/meltano/sdk/issues/3121) Remove `singer_sdk._singerlib`

### 📚 Documentation Improvements

- [#3208](https://github.com/meltano/sdk/issues/3208) Convert `__NULL__` comment to admonition
- [#3122](https://github.com/meltano/sdk/issues/3122) Remove `Faker` class from stream maps docs

### 📦 Packaging changes

- [#3185](https://github.com/meltano/sdk/issues/3185) Declare support for Python 3.14
- [#3126](https://github.com/meltano/sdk/issues/3126) Require SQLAlchemy >= 2.0
- [#3099](https://github.com/meltano/sdk/issues/3099) Remove some unused Python version markers

## v0.47.4 (2025-06-25)

### 🐛 Fixes

- [#3138](https://github.com/meltano/sdk/issues/3138) Ensure Singer SDK warnings are logged (#3127)

## v0.47.3 (2025-06-19)

### 🐛 Fixes

- [#3113](https://github.com/meltano/sdk/issues/3113) Remove redundant `tool.ruff.target-version` from tap template

### 📚 Documentation Improvements

- [#3116](https://github.com/meltano/sdk/issues/3116) Document `post_process` changes in 0.47

## v0.47.2 (2025-06-17)

### 🐛 Fixes

- [#3111](https://github.com/meltano/sdk/issues/3111) Ensure state progress markers in child streams are finalized
- [#3108](https://github.com/meltano/sdk/issues/3108) Suppress unmapped warning for additional properties -- _**Thanks @ReubenFrankel!**_

## v0.47.1 (2025-06-16)

### 🐛 Fixes

- [#3106](https://github.com/meltano/sdk/issues/3106) Apply `.upper()` to `metrics_log_level` setting value
- [#3102](https://github.com/meltano/sdk/issues/3102) Bump "build and inspect python package" action in templates and use the name output for the PyPI url

## v0.47.0 (2025-06-13)

### ✨ New

- [#3050](https://github.com/meltano/sdk/issues/3050) Allow SQL stream implementations to override the `SELECT` statement filter and limit clauses without modifying extraction logic
- [#3087](https://github.com/meltano/sdk/issues/3087) Honor `<APP_NAME>_LOGLEVEL` and `LOGLEVEL` environment variables across all default logging
- [#2620](https://github.com/meltano/sdk/issues/2620) Interruption and termination signals are handled in taps and targets
- [#2686](https://github.com/meltano/sdk/issues/2686) Taps can now opt-in to emitting `ACTIVATE_VERSION` messages for streams with `FULL_TABLE` replication
- [#3023](https://github.com/meltano/sdk/issues/3023) Apply `post_process` automatically to all stream types

### 🐛 Fixes

- [#3091](https://github.com/meltano/sdk/issues/3091) Correctly resolve JSON schema references when multiple properties use the same reference
- [#3048](https://github.com/meltano/sdk/issues/3048) Avoid emitting message "No schema for record field." when "additionalProperties" is set to true in stream schema -- _**Thanks @SidduHussain!**_
- [#3080](https://github.com/meltano/sdk/issues/3080) Delay setting up console logging until the CLI is invoked and test log output snapshots
- [#3077](https://github.com/meltano/sdk/issues/3077) Only finalize state for selected streams
- [#3063](https://github.com/meltano/sdk/issues/3063) Remove deselected properties from the `required` properties list in the JSON schema
- [#3069](https://github.com/meltano/sdk/issues/3069) Update Cookiecutter templates
- [#3065](https://github.com/meltano/sdk/issues/3065) Revert table name splitting by `-` in SQL targets when `default_target_schema` is set, introduced in #3020
- [#3055](https://github.com/meltano/sdk/issues/3055) Fixed the S3 `BATCH` extra dependency in templates
- [#3054](https://github.com/meltano/sdk/issues/3054) Pass `auth` callable/tuple to each tap API request
- [#3044](https://github.com/meltano/sdk/issues/3044) Formalize setting any _falsy_ replication key as a way to force full-table replication

### ⚙️ Under the Hood

- [#3097](https://github.com/meltano/sdk/issues/3097) Rely on `dict.setdefault` to fill in state dictionary
- [#3096](https://github.com/meltano/sdk/issues/3096) Move Tox configuration to `pyproject.toml` in tap, mapper and target templates
- [#3094](https://github.com/meltano/sdk/issues/3094) Make `context` parameter of `SQLStream.build_query` a keyword-only argument
- [#3093](https://github.com/meltano/sdk/issues/3093) Group all SQL tap query-building steps into `SQLStream.build_query`
- [#3078](https://github.com/meltano/sdk/issues/3078) Introduce basic `TypedDict` for tap state
- [#3024](https://github.com/meltano/sdk/issues/3024) Deprecate returning tuples of (record, child context) from `Stream.get_records`
- [#3056](https://github.com/meltano/sdk/issues/3056) Quiet down some tap and target logs from `INFO` to `DEBUG`
- [#3061](https://github.com/meltano/sdk/issues/3061) Retrieve `BATCH` storage object only once per set of files
- [#3049](https://github.com/meltano/sdk/issues/3049) Fix the expected type of `Stream.primary_keys` to always be a sequence

### 📚 Documentation Improvements

- [#3095](https://github.com/meltano/sdk/issues/3095) Clarify that using `--discover` and `--catalog=<catalog file>` together is not supported
- [#3083](https://github.com/meltano/sdk/issues/3083) Update supported Python versions in the contribution guide -- _**Thanks @rafalkrupinski!**_

## v0.46.5 (2025-06-24)

### 🐛 Fixes

- [#3135](https://github.com/meltano/sdk/issues/3135) Ensure Singer SDK warnings are logged

## v0.46.4 (2025-05-28)

### 🐛 Fixes

- [#3066](https://github.com/meltano/sdk/issues/3066) Revert table name splitting by `-` in SQL targets when `default_target_schema` is set, introduced in #3020

## v0.46.3 (2025-05-15)

### 🐛 Fixes

- [#3042](https://github.com/meltano/sdk/issues/3042) Revert "fix(targets): Avoid emitting message `"No schema for record field."` when "additionalProperties" is set to true in stream schema ([#3031](https://github.com/meltano/sdk/issues/3031))"

## v0.46.2 (2025-05-15)

### 🐛 Fixes

- [#3037](https://github.com/meltano/sdk/issues/3037) Avoid aborting parent stream before child stream is finished in standard tap tests
- [#3031](https://github.com/meltano/sdk/issues/3031) Avoid emitting message `"No schema for record field."` when "additionalProperties" is set to true in stream schema -- _**Thanks @SidduHussain!**_
- [#3040](https://github.com/meltano/sdk/issues/3040) Avoid emitting empty state value from target -- _**Thanks @joaopamaral!**_

### ⚙️ Under the Hood

- [#3039](https://github.com/meltano/sdk/issues/3039) Make the filesystem tap and stream logs less noisy

### 📦 Packaging changes

- [#3038](https://github.com/meltano/sdk/issues/3038) Remove license trove classifier and rely on PEP 639

## v0.46.1 (2025-05-13)

### 🐛 Fixes

- [#3034](https://github.com/meltano/sdk/issues/3034) Avoid emitting an empty state from the target if the tap has not sent any state messages
- [#3030](https://github.com/meltano/sdk/issues/3030) Bump standard tap tests max records limit from 25 to 150

### 📚 Documentation Improvements

- [#3026](https://github.com/meltano/sdk/issues/3026) Auto-format markdown with `mdformat`

### 📦 Packaging changes

- [#3033](https://github.com/meltano/sdk/issues/3033) Depend on PyArrow >= 15 for parquet batching
- [#3027](https://github.com/meltano/sdk/issues/3027) Test with click 8.2.x

## v0.46.0 (2025-05-06)

### ✨ New

- [#2162](https://github.com/meltano/sdk/issues/2162) Expose metric dictionary to make logging metrics as JSON easier
- [#2977](https://github.com/meltano/sdk/issues/2977) Limit extraction to 25 records by default in built-in tap tests
- [#2989](https://github.com/meltano/sdk/issues/2989) Allow pagination to continue after an empty page

### 🐛 Fixes

- [#3020](https://github.com/meltano/sdk/issues/3020) In SQL targets, use stream name as table name instead of splitting by hyphen if `default_target_schema` is specified
- [#3019](https://github.com/meltano/sdk/issues/3019) Encode `nan`, `inf` and `-inf` values as `null` in Singer stream
- [#2999](https://github.com/meltano/sdk/issues/2999) Preserve microsecond precision when comparing datetime replication values
- [#2986](https://github.com/meltano/sdk/issues/2986) Stop loading package files to allow taps and targets to run as Python scripts
- [#3009](https://github.com/meltano/sdk/issues/3009) Fix infinite recursion error when resolving JSON schemas with circular references

### ⚙️ Under the Hood

- [#2990](https://github.com/meltano/sdk/issues/2990) Replace filesystem library used for BATCH mode
- [#3010](https://github.com/meltano/sdk/issues/3010) Use dict instead of `OrderedDict`

## v0.45.12 (2025-06-24)

### 🐛 Fixes

- [#3132](https://github.com/meltano/sdk/issues/3132) Ensure Singer SDK warnings are logged

## v0.45.11 (2025-04-28)

### 🐛 Fixes

- [#3004](https://github.com/meltano/sdk/issues/3004) Ensure fields with an array of JSON schema types are properly handled by SQL targets
- [#2995](https://github.com/meltano/sdk/issues/2995) Pin GitHub actions in templates
- [#2987](https://github.com/meltano/sdk/issues/2987) Add a date to the warning message for removal of `Faker` from stream maps contexts
- [#2982](https://github.com/meltano/sdk/issues/2982) Allow streams to override `effective_schema` to apply schema manipulations even on the input catalog

### 📚 Documentation Improvements

- [#3001](https://github.com/meltano/sdk/issues/3001) Note `msgspec` extra as a prerequisite to using the corresponding writer/reader classes -- _**Thanks @ReubenFrankel!**_

### 📦 Packaging changes

- [#2993](https://github.com/meltano/sdk/issues/2993) Restore upper Python constraint for `backoff` dependency
- [#2981](https://github.com/meltano/sdk/issues/2981) Constrain third-party `importlib-metadata` to >=0.5.0

## v0.45.10 (2025-04-16)

### 🐛 Fixes

- [#2978](https://github.com/meltano/sdk/issues/2978) Restore private `_http_headers` attribute of REST streams

## v0.45.9 (2025-04-15)

### 🐛 Fixes

- [#2975](https://github.com/meltano/sdk/issues/2975) Update cookiecutter templates
- [#2974](https://github.com/meltano/sdk/issues/2974) Do not log a warning if `null` cannot be appended to schema types
- [#2973](https://github.com/meltano/sdk/issues/2973) Recognize `oneOf` fields in Singer schema helpers

## v0.45.8 (2025-04-14)

### 🐛 Fixes

- [#2965](https://github.com/meltano/sdk/issues/2965) `AttributeError: object has no attribute '_requests_session'` when accessing public property during stream initialization -- _**Thanks @ReubenFrankel!**_
- [#2970](https://github.com/meltano/sdk/issues/2970) Consider `oneOf` schemas when checking for `date` and `datetime` types

## v0.45.7 (2025-04-14)

### 🐛 Fixes

- [#2968](https://github.com/meltano/sdk/issues/2968) `singer_sdk.singerlib.resolve_schema_references` now resolves `oneOf` schema references
- [#2924](https://github.com/meltano/sdk/issues/2924) Generate standard stream metadata for nested fields
- [#2940](https://github.com/meltano/sdk/issues/2940) Ensure streams with hardcoded `schema` attributes (e.g. REST and GraphQL streams) can have their schema overridden by the catalog

### 📦 Packaging changes

- [#2966](https://github.com/meltano/sdk/issues/2966) Add a `fallback-version` for hatch vcs

## v0.45.6 (2025-04-11)

### 🐛 Fixes

- [#2961](https://github.com/meltano/sdk/issues/2961) Conform `NaN`, `Infinity` and `-Infinity` to null values

### 📚 Documentation Improvements

- [#2960](https://github.com/meltano/sdk/issues/2960) Documented using `default=str` with `json.dumps` in stream maps
- [#2955](https://github.com/meltano/sdk/issues/2955) Documented the `ignore_parent_replication_key` stream attribute

## v0.45.5 (2025-04-04)

### 🐛 Fixes

- [#2952](https://github.com/meltano/sdk/issues/2952) Adapt field schema type to `string` when transformed with stream maps using `json.dumps`

### ⚙️ Under the Hood

- [#2948](https://github.com/meltano/sdk/issues/2948) `ignore_no_records` as an instance property in built-in tests -- _**Thanks @ReubenFrankel!**_

## v0.45.4 (2025-04-01)

### 🐛 Fixes

- [#2946](https://github.com/meltano/sdk/issues/2946) In the built-in tap tests, do not emit a warning for missing records on ignored streams

## v0.45.3 (2025-03-29)

### 🐛 Fixes

- [#2937](https://github.com/meltano/sdk/issues/2937) Revert "fix: Ensure stream schema is overridden by the input catalog ([#2932](https://github.com/meltano/sdk/issues/2932))"

### 📚 Documentation Improvements

- [#2938](https://github.com/meltano/sdk/issues/2938) Fixed the dynamic schema example

## v0.45.2 (2025-03-28)

### 🐛 Fixes

- [#2935](https://github.com/meltano/sdk/issues/2935) Added `uv` venv backend to Meltano project in templates
- [#2934](https://github.com/meltano/sdk/issues/2934) Updated cookiecutter pre-commit hooks and added `check-meltano` JSON schema check
- [#2932](https://github.com/meltano/sdk/issues/2932) Ensure stream schema is overridden by the input catalog

## v0.45.1 (2025-03-27)

### 🐛 Fixes

- [#2925](https://github.com/meltano/sdk/issues/2925) Let downstream packages import from deprecated `singer_sdk._singerlib.catalog`

## v0.45.0 (2025-03-25)

### ✨ New

- [#2885](https://github.com/meltano/sdk/issues/2885) Update tap, target and mapper dependencies in templates
- [#2789](https://github.com/meltano/sdk/issues/2789) Conditionally required settings
- [#2908](https://github.com/meltano/sdk/issues/2908) Include response content when HTTP request fails fatally in REST streams
- [#2541](https://github.com/meltano/sdk/issues/2541) Implement Singer msgspec encoding
- [#2786](https://github.com/meltano/sdk/issues/2786) Support the `x-singer.decimal` JSON Schema extension
- [#2895](https://github.com/meltano/sdk/issues/2895) Graduated low-level Singer API `singerlib` to public module
- [#2872](https://github.com/meltano/sdk/issues/2872) Add `pytest-github-actions-annotate-failures` for GitHub workflows of tap, target and mapper templates

### 🐛 Fixes

- [#2907](https://github.com/meltano/sdk/issues/2907) Additionally suppress `No records were available to test` warning when no records are ignored for all streams -- _**Thanks @ReubenFrankel!**_
- [#2906](https://github.com/meltano/sdk/issues/2906) Suppress `No records were available to test` warnings when empty stream is ignored -- _**Thanks @ReubenFrankel!**_
- [#2903](https://github.com/meltano/sdk/issues/2903) Don't warn about catalog schema not matching records if there are no records available to test against -- _**Thanks @ReubenFrankel!**_

### ⚙️ Under the Hood

- [#2782](https://github.com/meltano/sdk/issues/2782) Added a class method to instantiate `JSONSchemaToSQL` from the target configuration

### ⚡ Performance Improvements

- [#2887](https://github.com/meltano/sdk/issues/2887) Iterate only once over properties when pruning record

### 📦 Packaging changes

- [#2883](https://github.com/meltano/sdk/issues/2883) Pinned docs dependencies and use PEP 735 for them

## v0.44.4 (2025-06-24)

### 🐛 Fixes

- [#3128](https://github.com/meltano/sdk/issues/3128) Ensure Singer SDK warnings are logged

### 📦 Packaging changes

- [#3129](https://github.com/meltano/sdk/issues/3129) Test with click 8.2.x

## v0.44.3 (2025-02-05)

### 🐛 Fixes

- [#2870](https://github.com/meltano/sdk/issues/2870) Do not emit a warning needlessly when `rest_method` is not set in a stream class

## v0.44.2 (2025-01-31)

### 🐛 Fixes

- [#2862](https://github.com/meltano/sdk/issues/2862) Include package license metadata conditionally in templates -- _**Thanks @ReubenFrankel!**_
- [#2859](https://github.com/meltano/sdk/issues/2859) Use uv in tap, target and mapper templates

### 📚 Documentation Improvements

- [#2861](https://github.com/meltano/sdk/issues/2861) Document plugin development with uv and how to migrate existing ones

### 📦 Packaging changes

- [#2854](https://github.com/meltano/sdk/issues/2854) Use PEP 639
- [#2852](https://github.com/meltano/sdk/issues/2852) Remove `urllib3` constraint
- [#2851](https://github.com/meltano/sdk/issues/2851) Use uv to manage this project

## v0.44.1 (2025-01-29)

### 🐛 Fixes

- [#2847](https://github.com/meltano/sdk/issues/2847) Update Cookiecutter templates
- [#2844](https://github.com/meltano/sdk/issues/2844) Avoid writing an empty state -- _**Thanks @joaopamaral!**_
- [#2843](https://github.com/meltano/sdk/issues/2843) Use SQLAlchemy to generate an insert statement

## v0.44.0 (2025-01-23)

### ✨ New

- [#2830](https://github.com/meltano/sdk/issues/2830) Allow developers to mark stream schema and settings fields as deprecated
- [#2829](https://github.com/meltano/sdk/issues/2829) Support a `x-sql-datatype` JSON Schema annotation to let targets customize SQL type handling
- [#2819](https://github.com/meltano/sdk/issues/2819) Add SHA256 encryption method to inline stream maps -- _**Thanks @ben-schulz-mh!**_

### 📦 Packaging changes

- [#2407](https://github.com/meltano/sdk/issues/2407) Use Poetry support for PEP 621
- [#2822](https://github.com/meltano/sdk/issues/2822) Make paramiko and transitive SSH dependencies optional
- [#2821](https://github.com/meltano/sdk/issues/2821) Require urllib3 < 2 on Python < 3.10

## v0.43.1 (2024-12-10)

### 🐛 Fixes

- [#2807](https://github.com/meltano/sdk/issues/2807) Allow developers to set `RESTStream.http_method`

## v0.43.0 (2024-12-10)

### ✨ New

- [#2482](https://github.com/meltano/sdk/issues/2482) Allow SQL tap developers to auto-skip certain schemas from discovery
- [#2784](https://github.com/meltano/sdk/issues/2784) Added a new built-in setting `activate_version` for targets to optionally disable processing of `ACTIVATE_VERSION` messages
- [#2780](https://github.com/meltano/sdk/issues/2780) Numeric values are now parsed as `decimal.Decimal` in REST and GraphQL stream responses
- [#2775](https://github.com/meltano/sdk/issues/2775) Log a stream's bookmark (if it's available) when its sync starts
- [#2703](https://github.com/meltano/sdk/issues/2703) Targets now emit record count from the built-in batch file processor
- [#2774](https://github.com/meltano/sdk/issues/2774) Accept a `maxLength` limit for VARCHARs
- [#2769](https://github.com/meltano/sdk/issues/2769) Add `versioning-strategy` to dependabot config of Cookiecutter templates
- [#2765](https://github.com/meltano/sdk/issues/2765) The last received Singer message is now logged when the target fails
- [#2762](https://github.com/meltano/sdk/issues/2762) Support other content-types in REST streams

### 🐛 Fixes

- [#2790](https://github.com/meltano/sdk/issues/2790) Ensure the required global folder tap settings are merged into the concrete implementation settings
- [#2785](https://github.com/meltano/sdk/issues/2785) Use FS-specific `listdir` in folder tap
- [#2778](https://github.com/meltano/sdk/issues/2778) The path of the offending field is now printed for config validation errors
- [#2770](https://github.com/meltano/sdk/issues/2770) Respect standard Singer stream metadata `table-key-properties`, `replication-key` and `forced-replication-method`
- [#2755](https://github.com/meltano/sdk/issues/2755) Safely compare UUID replication keys with state bookmarks -- _**Thanks @nikzavada!**_

### ⚙️ Under the Hood

- [#2805](https://github.com/meltano/sdk/issues/2805) Rename setting `activate_version` to `process_activate_version_messages`
- [#2788](https://github.com/meltano/sdk/issues/2788) Fail early if input files to `--catalog` or `--state` do not exist
- [#2781](https://github.com/meltano/sdk/issues/2781) Added a class method to instantiate `SQLToJSONSchema` from the tap configuration
- [#2566](https://github.com/meltano/sdk/issues/2566) Standardize on JSON Schema Draft 2020-12 to validate stream schemas
- [#2751](https://github.com/meltano/sdk/issues/2751) Dropped support for Python 3.8

### ⚡ Performance Improvements

- [#2793](https://github.com/meltano/sdk/issues/2793) Improved discovery performance for SQL taps

### 📚 Documentation Improvements

- [#2796](https://github.com/meltano/sdk/issues/2796) Document how to configure nested stream maps values with environment variables in Meltano

### 📦 Packaging changes

- [#2797](https://github.com/meltano/sdk/issues/2797) SQL taps now require SQLAlchemy 2.0+

## v0.42.1 (2024-11-11)

### 🐛 Fixes

- [#2756](https://github.com/meltano/sdk/issues/2756) Safely compare UUID replication keys with state bookmarks -- _**Thanks @nikzavada!**_

## v0.42.0 (2024-11-11)

### ✨ New

- [#2742](https://github.com/meltano/sdk/issues/2742) Update dependencies in templates
- [#2732](https://github.com/meltano/sdk/issues/2732) SQL target developers can now more easily override the mapping from JSON schema to SQL column type
- [#2730](https://github.com/meltano/sdk/issues/2730) Added `SQLConnector.prepare_primary_key` for target to implement for custom table primary key adaptation
- [#2488](https://github.com/meltano/sdk/issues/2488) Nested schema properties can now be defined as nullable
- [#2518](https://github.com/meltano/sdk/issues/2518) Python 3.13 is officially supported
- [#2637](https://github.com/meltano/sdk/issues/2637) Environment variables are now parsed for boolean, integer, array and object setting values
- [#2699](https://github.com/meltano/sdk/issues/2699) Stream name can now be accessed in stream maps -- _**Thanks @holly-evans!**_
- [#2712](https://github.com/meltano/sdk/issues/2712) JSON schema `title` is now supported in configuration and stream properties
- [#2707](https://github.com/meltano/sdk/issues/2707) Bumped simpleeval to 1.0
- [#2701](https://github.com/meltano/sdk/issues/2701) Stream name can now be accessed in `__alias__` context of stream maps -- _**Thanks @holly-evans!**_

### 🐛 Fixes

- [#2741](https://github.com/meltano/sdk/issues/2741) `datetime.datetime` instances in stream maps are now correctly mapped to `date-time` JSON schema strings
- [#2727](https://github.com/meltano/sdk/issues/2727) Object and array JSON types are now handled before primitive types when converting them to SQL types
- [#2723](https://github.com/meltano/sdk/issues/2723) JSON schema union types are no longer conformed into boolean values

### ⚙️ Under the Hood

- [#2743](https://github.com/meltano/sdk/issues/2743) Deprecate passing file paths to plugin and stream initialization

### 📚 Documentation Improvements

- [#2745](https://github.com/meltano/sdk/issues/2745) Document the current release process
- [#2717](https://github.com/meltano/sdk/issues/2717) Update Meltano commands in examples

### 📦 Packaging changes

- [#2736](https://github.com/meltano/sdk/issues/2736) Skip `simpleeval` 1.0.1
- [#2716](https://github.com/meltano/sdk/issues/2716) Stopped testing with SQLAlchemy 1.4
- [#2714](https://github.com/meltano/sdk/issues/2714) Remove constraint on `urllib3`

## v0.41.0 (2024-10-02)

### ✨ New

- [#2667](https://github.com/meltano/sdk/issues/2667) Support stream aliasing of `BATCH` messages via stream maps -- _**Thanks @ReubenFrankel!**_
- [#2651](https://github.com/meltano/sdk/issues/2651) SQL taps now emit schemas with `maxLength` when applicable
- [#2618](https://github.com/meltano/sdk/issues/2618) Developers can now more easily override the mapping from SQL column type to JSON schema

### 🐛 Fixes

- [#2697](https://github.com/meltano/sdk/issues/2697) All HTTP timeout exceptions are now retried in REST and GraphQL streams
- [#2683](https://github.com/meltano/sdk/issues/2683) A clear error message is now emitted when flattening is enabled but `flattening_max_depth` is not set
- [#2665](https://github.com/meltano/sdk/issues/2665) Mapped datetime values are now typed as `date-time` strings in the schema message -- _**Thanks @gregkoutsimp!**_
- [#2663](https://github.com/meltano/sdk/issues/2663) Properties dropped using `None` or `__NULL__` in stream maps are now also removed from the schema `required` array

### ⚙️ Under the Hood

- [#2696](https://github.com/meltano/sdk/issues/2696) Use tox without installing Poetry explicitly in workflows
- [#2654](https://github.com/meltano/sdk/issues/2654) Added a generic `FileStream` (still in active development!)
- [#2695](https://github.com/meltano/sdk/issues/2695) Update dependencies in templates
- [#2661](https://github.com/meltano/sdk/issues/2661) Drop support for Python 3.8 in templates
- [#2670](https://github.com/meltano/sdk/issues/2670) Deprecated `Faker` class in stream maps
- [#2666](https://github.com/meltano/sdk/issues/2666) Remove non-functional `record-flattening` capability -- _**Thanks @ReubenFrankel!**_
- [#2652](https://github.com/meltano/sdk/issues/2652) Renamed `SQLConnector.type_mapping` to `SQLConnector.sql_to_jsonschema`
- [#2647](https://github.com/meltano/sdk/issues/2647) Use future `warnings.deprecated` decorator

### 📚 Documentation Improvements

- [#2658](https://github.com/meltano/sdk/issues/2658) Added more versions when stuff changed or was added

### 📦 Packaging changes

- [#2694](https://github.com/meltano/sdk/issues/2694) Removed unused backport `importlib_resources` dependency in tap template
- [#2664](https://github.com/meltano/sdk/issues/2664) Added a constraint on setuptools \<= 70.3.0 to fix incompatibility with some dependencies

## v0.40.0 (2024-09-02)

### ✨ New

- [#2486](https://github.com/meltano/sdk/issues/2486) Emit target metrics
- [#2567](https://github.com/meltano/sdk/issues/2567) A new `schema_is_valid` built-in tap test validates stream schemas against the JSON Schema specification
- [#2598](https://github.com/meltano/sdk/issues/2598) Stream map expressions now have access to the `Faker` class, rather than just a faker instance
- [#2549](https://github.com/meltano/sdk/issues/2549) Added a default user agent for REST and GraphQL taps

### 🐛 Fixes

- [#2613](https://github.com/meltano/sdk/issues/2613) Mismatch between timezone-aware and naive datetimes in start date and bookmarks is now correctly handled

### ⚙️ Under the Hood

- [#2628](https://github.com/meltano/sdk/issues/2628) Use context manager to read gzip batch files
- [#2619](https://github.com/meltano/sdk/issues/2619) Default to UTC when parsing dates without a known timezone
- [#2603](https://github.com/meltano/sdk/issues/2603) Backwards-compatible identifier quoting in fully qualified names
- [#2601](https://github.com/meltano/sdk/issues/2601) Improved SQL identifier (de)normalization
- [#2599](https://github.com/meltano/sdk/issues/2599) Remove `pytest-durations` dependency from `testing` and use native pytest option `--durations`
- [#2597](https://github.com/meltano/sdk/issues/2597) Mark pagination classes with `@override` decorator
- [#2596](https://github.com/meltano/sdk/issues/2596) Made `auth_headers` and `auth_params` of `APIAuthenticatorBase` simple instance attributes instead of decorated properties

### 📚 Documentation Improvements

- [#2639](https://github.com/meltano/sdk/issues/2639) Documented versions where `fake` and `Faker` objects were added to the stream maps context
- [#2629](https://github.com/meltano/sdk/issues/2629) Reference `get_starting_timestamp` in incremental replication guide
- [#2604](https://github.com/meltano/sdk/issues/2604) Update project sample links
- [#2595](https://github.com/meltano/sdk/issues/2595) Documented examples of stream glob expressions and property aliasing

### 📦 Packaging changes

- [#2640](https://github.com/meltano/sdk/issues/2640) Remove upper constraint on `faker` extra

## v0.39.1 (2024-08-07)

### 🐛 Fixes

- [#2589](https://github.com/meltano/sdk/issues/2589) Make sink assertion compatible with stream maps -- _**Thanks @JCotton1123!**_
- [#2592](https://github.com/meltano/sdk/issues/2592) Fixed typos in `--about` plain text output
- [#2580](https://github.com/meltano/sdk/issues/2580) Date fields are now properly serialized as ISO dates, i.e. "YYYY-MM-DD"
- [#2583](https://github.com/meltano/sdk/issues/2583) Quote add-column-ddl with column starting with `_` (underscore) based on engine -- _**Thanks @haleemur!**_
- [#2582](https://github.com/meltano/sdk/issues/2582) DDL for adding a column now uses a SQLAlchemy-compiled clause to apply proper quoting -- _**Thanks @haleemur!**_
- [#2418](https://github.com/meltano/sdk/issues/2418) Check replication method instead of key to determine if a SQL stream is sorted

### ⚙️ Under the Hood

- [#2520](https://github.com/meltano/sdk/issues/2520) Remove unused dependencies `pendulum` and `python-dateutil`

### 📚 Documentation Improvements

- [#2579](https://github.com/meltano/sdk/issues/2579) Documented support for `packaging` semantic type in contributing guide

## v0.39.0 (2024-07-27)

### ✨ New

- [#2432](https://github.com/meltano/sdk/issues/2432) Developers can now customize the default logging configuration for their taps/targets by adding `default_logging.yml` to their package
- [#2531](https://github.com/meltano/sdk/issues/2531) The `json` module is now available to stream maps -- _**Thanks @grigi!**_
- [#2529](https://github.com/meltano/sdk/issues/2529) Stream sync context is now available to all instances methods as a `Stream.context` attribute

### 🐛 Fixes

- [#2554](https://github.com/meltano/sdk/issues/2554) Use mapped stream aliases when handling `ACTIVATE_VERSION` messages in the base target class
- [#2526](https://github.com/meltano/sdk/issues/2526) Moved up the supported Python versions in the Markdown output of `--about`

### ⚙️ Under the Hood

- [#2564](https://github.com/meltano/sdk/issues/2564) Make `SQLSink` a generic with a `SQLConnector` type parameter
- [#2540](https://github.com/meltano/sdk/issues/2540) Implement abstract `serialize_message` for Singer writers
- [#2259](https://github.com/meltano/sdk/issues/2259) Centralize JSON SerDe into helper functions -- _**Thanks @BuzzCutNorman!**_
- [#2525](https://github.com/meltano/sdk/issues/2525) Make `PyJWT` and `cryptography` dependencies optional
- [#2528](https://github.com/meltano/sdk/issues/2528) Moved class-level attributes to the top in REST tap template
- [#2132](https://github.com/meltano/sdk/issues/2132) Limit internal usage of pendulum

### 📚 Documentation Improvements

- [#2557](https://github.com/meltano/sdk/issues/2557) Document that `get_starting_timestamp` requires setting a non-null replication_key
- [#2556](https://github.com/meltano/sdk/issues/2556) Reference state partitioning in stream partitioning page
- [#2536](https://github.com/meltano/sdk/issues/2536) Prepare for RTD addons migration
- [#2535](https://github.com/meltano/sdk/issues/2535) Added more intersphinx links to Python and Faker docs
- [#2530](https://github.com/meltano/sdk/issues/2530) Explained how the request URL is generated from `url_base`, `path` and the sync context
- [#2527](https://github.com/meltano/sdk/issues/2527) Updated the footer
- [#2506](https://github.com/meltano/sdk/issues/2506) Fixed a typo in the stream maps docs

## v0.38.0 (2024-06-17)

### ✨ New

- [#2433](https://github.com/meltano/sdk/issues/2433) Tap developers can now disable HTTP redirects
- [#2426](https://github.com/meltano/sdk/issues/2426) Added an optional GitHub workflow to publish to PyPI with trusted publishers

### 🐛 Fixes

- [#2438](https://github.com/meltano/sdk/issues/2438) Null replication values are now handled when incrementing bookmarks
- [#2431](https://github.com/meltano/sdk/issues/2431) Updated cookiecutter VSCode `launch.json` to use `debugpy`
- [#2421](https://github.com/meltano/sdk/issues/2421) An error message is now logged every time schema validation fails for any record

### ⚙️ Under the Hood

- [#2455](https://github.com/meltano/sdk/issues/2455) Use parent `datetime.datetime` class in type conforming checks
- [#2453](https://github.com/meltano/sdk/issues/2453) Change to return type of `utc_now` from `pendulum.DateTime` to `datetime.datetime`

### 📚 Documentation Improvements

- [#2449](https://github.com/meltano/sdk/issues/2449) Add a short guide on defining a configuration schema
- [#2436](https://github.com/meltano/sdk/issues/2436) Documented how context fields are passed to a child stream
- [#2435](https://github.com/meltano/sdk/issues/2435) Using an empty list for `__key_properties__` to disable a stream primary keys is now recommended as an alternative to `null`

## v0.37.0 (2024-04-29)

### ✨ New

- [#2389](https://github.com/meltano/sdk/issues/2389) JSON schema keyword `allOf` is now supported
- [#1888](https://github.com/meltano/sdk/issues/1888) Added support for glob patterns in source stream names -- _**Thanks @DouweM!**_
- [#2345](https://github.com/meltano/sdk/issues/2345) `PropertiesList` can now behave as an iterable -- _**Thanks @ReubenFrankel!**_

### 🐛 Fixes

- [#2352](https://github.com/meltano/sdk/issues/2352) Removed unnecessary and problematic column caching -- _**Thanks @raulbonet!**_
- [#2375](https://github.com/meltano/sdk/issues/2375) Added `sensitive: true` to password settings in templates
- [#2301](https://github.com/meltano/sdk/issues/2301) Unmapped sub-fields in object-type fields are now no longer dropped when the field declares `additionalProperties`
- [#2348](https://github.com/meltano/sdk/issues/2348) Added a condition to the `No schema for record field` warning -- _**Thanks @tobiascadee!**_
- [#2342](https://github.com/meltano/sdk/issues/2342) Avoid failing if VSCode IDE config is not requested for target and mapper cookiecutter templates -- _**Thanks @ReubenFrankel!**_
- [#2331](https://github.com/meltano/sdk/issues/2331) Allow `importlib-resources` >=6.3.2

### ⚙️ Under the Hood

- [#2205](https://github.com/meltano/sdk/issues/2205) Added a `jwt` package extra, but the `cryptography` and `jwt` dependencies are still installed by default for now

### 📚 Documentation Improvements

- [#2326](https://github.com/meltano/sdk/issues/2326) Documented `BATCH` as a default plugin capability -- _**Thanks @ReubenFrankel!**_

## v0.36.1 (2024-03-13)

### 🐛 Fixes

- [#2310](https://github.com/meltano/sdk/issues/2310) Limited `importlib-resources` to < 6.2 due to breaking changes
- [#2288](https://github.com/meltano/sdk/issues/2288) Bumped min joblib dependency to `>=1.3.0` and replaced deprecated `parallel_backend` with `parallel_config` -- _**Thanks @BuzzCutNorman!**_
- [#2281](https://github.com/meltano/sdk/issues/2281) The `state_partition_context` dictionary is now correctly interpolated in the error message when duplicate partitions/contexts are detected in the input state
- [#2274](https://github.com/meltano/sdk/issues/2274) Test workflow now fails for any Python matrix job failure in cookiecutter template -- _**Thanks @ReubenFrankel!**_

## v0.36.0 (2024-02-26)

### ✨ New

- [#2241](https://github.com/meltano/sdk/issues/2241) JSON schema keywords such as `maxLength` are now supported in `StringType`, `IntegerType` and `NumberType` JSON schema helpers
- [#2263](https://github.com/meltano/sdk/issues/2263) Nested settings are now documented in the output of `--about --format=markdown`
- [#2248](https://github.com/meltano/sdk/issues/2248) Targets now accept a `batch_size_rows` setting to configure how many rows are loaded in each record batch -- _**Thanks @BuzzCutNorman!**_

### 🐛 Fixes

- [#2258](https://github.com/meltano/sdk/issues/2258) Database disconnects are now handled via SQLAlchemy `pool_pre_ping` parameter

### ⚙️ Under the Hood

- [#2220](https://github.com/meltano/sdk/issues/2220) Deprecated `singer_sdk.authenticators.BasicAuthenticator` in favor of `requests.auth.HTTPBasicAuth`

## v0.35.2 (2024-02-19)

### 🐛 Fixes

- [#2252](https://github.com/meltano/sdk/issues/2252) Null type is now correctly appended as `{"type": "null"}` to `oneOf` types

## v0.35.1 (2024-02-15)

### 🐛 Fixes

- [#2243](https://github.com/meltano/sdk/issues/2243) Flattening level of record is now forced to match the provided flattened schema -- _**Thanks @joaopamaral!**_
- [#2245](https://github.com/meltano/sdk/issues/2245) Instances of `oneOf` are now handled by null-appending logic
- [#2242](https://github.com/meltano/sdk/issues/2242) Hard and soft deletes for handling `ACTIVATE_VERSION` messages now use the same `WHERE` clause -- _**Thanks @vitoravancini!**_
- [#2232](https://github.com/meltano/sdk/issues/2232) Test workflow job now fails for unsupported Python versions in cookiecutter templates -- _**Thanks @ReubenFrankel!**_
- [#2225](https://github.com/meltano/sdk/issues/2225) SQL columns that are non-nullable but not required (i.e. not part of a primary key) are now not included in the `"required": [...]` array of the discovered JSON schema

### 📚 Documentation Improvements

- [#2239](https://github.com/meltano/sdk/issues/2239) Linked reference docs to source code
- [#2231](https://github.com/meltano/sdk/issues/2231) Added an example implementation of JSON schema validation that uses `fastjsonschema`
- [#2219](https://github.com/meltano/sdk/issues/2219) Added reference docs for tap & target testing helpers

## v0.35.0 (2024-02-02)

### ✨ New

- [#2208](https://github.com/meltano/sdk/issues/2208) Allow users to disable schema validation in targets
- [#2170](https://github.com/meltano/sdk/issues/2170) Generate fake data with stream maps -- _**Thanks @ReubenFrankel!**_
- [#937](https://github.com/meltano/sdk/issues/937) Support validating configuration for any tap with a dynamic catalog
- [#2144](https://github.com/meltano/sdk/issues/2144) Support fanning out parent record into multiple child contexts/syncs
- [#1918](https://github.com/meltano/sdk/issues/1918) End RESTStream pagination if an empty page is received

### 🐛 Fixes

- [#2203](https://github.com/meltano/sdk/issues/2203) Fix serialization of arbitrary objects (e.g. `ObjectId` from mongoDB) during flattening -- _**Thanks @dgawlowsky!**_
- [#2200](https://github.com/meltano/sdk/issues/2200) Quote column names in INSERT statement
- [#2195](https://github.com/meltano/sdk/issues/2195) Include empty `schemas` directory in REST tap cookiecutter
- [#2187](https://github.com/meltano/sdk/issues/2187) Replace use of deprecated `jsonschema._RefResolver` with recommended `referencing` library
- [#2184](https://github.com/meltano/sdk/issues/2184) Reduce amount of unnecessary whitespace in Singer output
- [#2183](https://github.com/meltano/sdk/issues/2183) Ensure `.vscode` directory is included when requested in cookiecutters and avoid failing if it does not exist
- [#2180](https://github.com/meltano/sdk/issues/2180) Limit supported Python versions in `--about` output to existing ones
- [#2108](https://github.com/meltano/sdk/issues/2108) Log sink name when an unhandled error occurs during setup
- [#2158](https://github.com/meltano/sdk/issues/2158) Fix pytest plugin declaration so it can be used without requiring defining `pytest_plugins` in `conftest.py`
- [#2105](https://github.com/meltano/sdk/issues/2105) Default handling of `ACTIVATE_VERSION` messages to soft deletes and add new `SQLConnector.delete_old_versions` method

### ⚙️ Under the Hood

- [#2189](https://github.com/meltano/sdk/issues/2189) Use `functools.lru_cache` instead of the stale `memoization` library (#1981)
- [#2188](https://github.com/meltano/sdk/issues/2188) Remove unused `logger` parameter from private catalog helper functions
- [#2143](https://github.com/meltano/sdk/issues/2143) Drop support for Python 3.7
- [#2157](https://github.com/meltano/sdk/issues/2157) Remove `pytz` dependency and use `datetime.timezone.utc` instead of `pytz.UTC` where possible
- [#2136](https://github.com/meltano/sdk/issues/2136) Create interface for schema validation in sinks, and implement it for `python-jsonschema` -- _**Thanks @BuzzCutNorman!**_
- [#2130](https://github.com/meltano/sdk/issues/2130) Allow loading stream schemas from `importlib.resources.abc.Traversable` types

### 📚 Documentation Improvements

- [#2204](https://github.com/meltano/sdk/issues/2204) Document supported package extras
- [#2186](https://github.com/meltano/sdk/issues/2186) Call out minimum recommended `cookiecutter` version
- [#2168](https://github.com/meltano/sdk/issues/2168) Explain `Progress is not resumable if interrupted` in docs FAQ
- [#2140](https://github.com/meltano/sdk/issues/2140) Update auth caching example to use `functools.cached_property`

## v0.34.1 (2023-12-19)

### 🐛 Fixes

- [#2118](https://github.com/meltano/sdk/issues/2118) Output JSONPath expression with match count message -- _**Thanks @mjsqu!**_
- [#2107](https://github.com/meltano/sdk/issues/2107) Respect forced replication method when retrieving state
- [#2094](https://github.com/meltano/sdk/issues/2094) Use `nulls_first` when available to order `NULL` results in incremental SQL streams

### ⚙️ Under the Hood

- [#1733](https://github.com/meltano/sdk/issues/1733) Test with Python 3.12 🐍
- [#2095](https://github.com/meltano/sdk/issues/2095) Use `CursorResult.mappings()` in SQL streams
- [#2092](https://github.com/meltano/sdk/issues/2092) Use `datetime.fromisoformat` in other places
- [#2090](https://github.com/meltano/sdk/issues/2090) Explicitly use `T` iso date separator

### 📚 Documentation Improvements

- [#2111](https://github.com/meltano/sdk/issues/2111) Fix broken requests documentation links -- _**Thanks @mjsqu!**_

## v0.34.0 (2023-12-05)

## v0.34.0rc1 (2023-12-05)

### 🐛 Fixes

- [#2076](https://github.com/meltano/sdk/issues/2076) Make a explicit dependency on `python-dateutil`

## v0.34.0b1 (2023-11-28)

### ✨ New

- [#2044](https://github.com/meltano/sdk/issues/2044) Add Parquet as a batch encoding option -- _**Thanks @jamielxcarter!**_
- [#768](https://github.com/meltano/sdk/issues/768) Better error messages when config validation fails
- [#1854](https://github.com/meltano/sdk/issues/1854) Make stream logger a child of the tap logger

### ⚙️ Under the Hood

- [#2070](https://github.com/meltano/sdk/issues/2070) Parse dates with `datetime.fromisoformat`/`backports.datetime_fromisoformat` -- _**Thanks @BuzzCutNorman!**_
- [#2056](https://github.com/meltano/sdk/issues/2056) Break up `TapTestClassFactory._annotate_test_class` into simpler methods
- [#2058](https://github.com/meltano/sdk/issues/2058) Implement a `SingerWriter` class in `singer_sdk.io_base` and use it to emit Singer messages -- _**Thanks @BuzzCutNorman!**_
- [#2061](https://github.com/meltano/sdk/issues/2061) Simplify target template file names with `post_gen_project.py` hook -- _**Thanks @vicmattos!**_
- [#2060](https://github.com/meltano/sdk/issues/2060) Simplify tap template file names with `post_gen_project.py` hook -- _**Thanks @vicmattos!**_

### 📚 Documentation Improvements

- [#2039](https://github.com/meltano/sdk/issues/2039) Add 404 page with `sphinx-notfound-page`
- [#2037](https://github.com/meltano/sdk/issues/2037) Add flattening configuration examples

## v0.33.1 (2023-11-08)

### 🐛 Fixes

- [#2035](https://github.com/meltano/sdk/issues/2035) Retry all 5xx status codes -- _**Thanks @asamasoma!**_

## v0.33.0 (2023-10-12)

### ✨ New

- [#1999](https://github.com/meltano/sdk/issues/1999) Log JSONPath match count at the INFO level
- [#1779](https://github.com/meltano/sdk/issues/1779) Cache SQL columns and schemas
- [#2003](https://github.com/meltano/sdk/issues/2003) Add ability to do list comprehensions in stream map expressions -- _**Thanks @haleemur!**_
- [#2018](https://github.com/meltano/sdk/issues/2018) Drop Python 3.7 support in cookiecutter templates -- _**Thanks @visch!**_

### 🐛 Fixes

- [#2006](https://github.com/meltano/sdk/issues/2006) Parse record `time_extracted` into `datetime.datetime` instance
- [#1996](https://github.com/meltano/sdk/issues/1996) Respect nullability of leaf properties when flattening schema
- [#1844](https://github.com/meltano/sdk/issues/1844) Safely skip parsing record field as date-time if it is missing in schema
- [#1885](https://github.com/meltano/sdk/issues/1885) Map `record` field to a JSON `object` type
- [#2015](https://github.com/meltano/sdk/issues/2015) Ensure `default` property is passed to SCHEMA messages -- _**Thanks @prakharcode!**_

### 📚 Documentation Improvements

- [#2017](https://github.com/meltano/sdk/issues/2017) Document support for comprehensions in stream maps

## v0.32.0 (2023-09-22)

### ✨ New

- [#1893](https://github.com/meltano/sdk/issues/1893) Standard configurable load methods
- [#1861](https://github.com/meltano/sdk/issues/1861) SQLTap connector instance shared with streams -- _**Thanks @BuzzCutNorman!**_

### 🐛 Fixes

- [#1954](https://github.com/meltano/sdk/issues/1954) Missing begin()s related to SQLAlchemy 2.0 -- _**Thanks @andyoneal!**_
- [#1951](https://github.com/meltano/sdk/issues/1951) Ensure SQL streams are sorted when a replication key is set
- [#1949](https://github.com/meltano/sdk/issues/1949) Retry SQLAlchemy engine creation for adapters without JSON SerDe support
- [#1939](https://github.com/meltano/sdk/issues/1939) Handle `decimal.Decimal` instances in flattening
- [#1927](https://github.com/meltano/sdk/issues/1927) Handle replication key not found in stream schema -- _**Thanks @mjsqu!**_
- [#1977](https://github.com/meltano/sdk/issues/1977) Fix hanging downstream tests in tap-postgres
- [#1970](https://github.com/meltano/sdk/issues/1970) Warn instead of crashing when schema helpers cannot append `null` to types

### ⚡ Performance Improvements

- [#1925](https://github.com/meltano/sdk/issues/1925) Add viztracer command for testing targets -- _**Thanks @mjsqu!**_

- [#1962](https://github.com/meltano/sdk/issues/1962) Ensure `raw_schema` in stream mapper is immutable

## v0.31.1 (2023-08-17)

### ✨ New

- [#1905](https://github.com/meltano/sdk/issues/1905) Add email field and use human-readable questions in templates

### 🐛 Fixes

- [#1913](https://github.com/meltano/sdk/issues/1913) Fix tap tests for multiple test classes with different input catalogs

## v0.31.0 (2023-08-07)

### ✨ New

- [#1892](https://github.com/meltano/sdk/issues/1892) Add a mapper cookiecutter template
- [#1864](https://github.com/meltano/sdk/issues/1864) SQLTarget connector instance shared with sinks -- _**Thanks @BuzzCutNorman!**_
- [#1878](https://github.com/meltano/sdk/issues/1878) Add `_sdc_sync_started_at` metadata column to indicate the start of the target process
- [#1484](https://github.com/meltano/sdk/issues/1484) Bump latest supported sqlalchemy from `1.*` to `2.*`

### 🐛 Fixes

- [#1898](https://github.com/meltano/sdk/issues/1898) Correctly serialize `decimal.Decimal` in JSON fields of SQL targets
- [#1881](https://github.com/meltano/sdk/issues/1881) Expose `add_record_metadata` as a builtin target setting
- [#1880](https://github.com/meltano/sdk/issues/1880) Append batch config if target supports the batch capability
- [#1865](https://github.com/meltano/sdk/issues/1865) Handle missing record properties in SQL sinks
- [#1838](https://github.com/meltano/sdk/issues/1838) Add deprecation warning when importing legacy testing helpers
- [#1842](https://github.com/meltano/sdk/issues/1842) Ensure all expected tap parameters are passed to `SQLTap` initializer
- [#1853](https://github.com/meltano/sdk/issues/1853) Check against the unconformed key properties when validating record keys
- [#1843](https://github.com/meltano/sdk/issues/1843) Target template should not reference `tap_id`
- [#1708](https://github.com/meltano/sdk/issues/1708) Finalize and write last state message with dedupe
- [#1835](https://github.com/meltano/sdk/issues/1835) Avoid setting up mapper in discovery mode

### ⚙️ Under the Hood

- [#1877](https://github.com/meltano/sdk/issues/1877) Use `importlib.resources` instead of `__file__` to retrieve sample Singer output files

### 📚 Documentation Improvements

- [#1852](https://github.com/meltano/sdk/issues/1852) Fix stale `pip_url` example that uses shell script workaround for editable installation

## v0.30.0 (2023-07-10)

### ✨ New

- [#1815](https://github.com/meltano/sdk/issues/1815) Support optional headers for OAuth request -- _**Thanks @s7clarke10!**_
- [#1800](https://github.com/meltano/sdk/issues/1800) Publish supported python versions in `--about`

### 🐛 Fixes

- [#1829](https://github.com/meltano/sdk/issues/1829) Update cookiecutter copyright assignment to cookiecutter user -- _**Thanks @riordan!**_
- [#1826](https://github.com/meltano/sdk/issues/1826) Serialization of `decimal.Decimal`
- [#1827](https://github.com/meltano/sdk/issues/1827) Add explicit dependency on `packaging` library
- [#1820](https://github.com/meltano/sdk/issues/1820) Include SCHEMA message count in target logs

### 📚 Documentation Improvements

- [#1824](https://github.com/meltano/sdk/issues/1824) Document `RESTStream.rest_method`
- [#1818](https://github.com/meltano/sdk/issues/1818) Update testing.md

## v0.29.0 (2023-07-06)

### ✨ New

- [#1769](https://github.com/meltano/sdk/issues/1769) Validate parsed/transformed record against schema message
- [#1525](https://github.com/meltano/sdk/issues/1525) Support union schemas

### 🐛 Fixes

- [#1809](https://github.com/meltano/sdk/issues/1809) Deserialize floats as `decimal.Decimal`
- [#1770](https://github.com/meltano/sdk/issues/1770) Check schema has arrived before record
- [#1796](https://github.com/meltano/sdk/issues/1796) Create batch directory if missing
- [#1688](https://github.com/meltano/sdk/issues/1688) Incremental where clause generation from triggering TypeError -- _**Thanks @BuzzCutNorman!**_
- [#1778](https://github.com/meltano/sdk/issues/1778) Sink schema comparison before adding metadata columns
- [#1698](https://github.com/meltano/sdk/issues/1698) Force stream selection in tests
- [#1775](https://github.com/meltano/sdk/issues/1775) Add tests for SQL type conversion from JSON schemas
- [#1771](https://github.com/meltano/sdk/issues/1771) Add descriptions for `batch_config` properties
- [#1752](https://github.com/meltano/sdk/issues/1752) Change runner scope to function for target tests
- [#1753](https://github.com/meltano/sdk/issues/1753) Always emit a STATE message at the start of the sync process

### ⚙️ Under the Hood

- [#1745](https://github.com/meltano/sdk/issues/1745) Change `SQLStream.schema` into a cached property -- _**Thanks @mjsqu!**_

### 📚 Documentation Improvements

- [#1756](https://github.com/meltano/sdk/issues/1756) Fix invalid JSON in Stream Maps page and add `meltano.yml` tabs -- _**Thanks @mjsqu!**_
- [#1763](https://github.com/meltano/sdk/issues/1763) Add Cloud banner

## v0.28.0 (2023-06-05)

### ✨ New

- [#1728](https://github.com/meltano/sdk/issues/1728) Add an optional Dependabot file to projects generated from templates
- [#1572](https://github.com/meltano/sdk/issues/1572) Add `batch_config` handling in `append_builtin_config()` -- _**Thanks @aaronsteers!**_
- [#1686](https://github.com/meltano/sdk/issues/1686) Log stream errors
- [#1711](https://github.com/meltano/sdk/issues/1711) Validate records against stream schema in standard tap tests
- [#1709](https://github.com/meltano/sdk/issues/1709) Add a default Apache 2.0 license to tap and target templates

### 🐛 Fixes

- [#1742](https://github.com/meltano/sdk/issues/1742) Recommend `meltano run` in target cookiecutter README

### ⚙️ Under the Hood

- [#936](https://github.com/meltano/sdk/issues/936) Use inheritance to construct plugin CLI

### 📚 Documentation Improvements

- [#1721](https://github.com/meltano/sdk/issues/1721) Remove unsupported `previous_token` from HATEOAS example
- [#1703](https://github.com/meltano/sdk/issues/1703) Fix broken docs link for `record_metadata` page -- _**Thanks @menzenski!**_

## v0.27.0 (2023-05-11)

### ✨ New

- [#1681](https://github.com/meltano/sdk/issues/1681) Allow SQL tap developers to leverage `post_process` -- _**Thanks @BuzzCutNorman!**_
- [#1672](https://github.com/meltano/sdk/issues/1672) Support deselecting streams by default
- [#1648](https://github.com/meltano/sdk/issues/1648) Use Ruff to lint projects generated with Cookiecutter templates

### 🐛 Fixes

- [#1680](https://github.com/meltano/sdk/issues/1680) Pin `urllib3` to `<2` to avoid incompatibility issues with botocore
- [#1646](https://github.com/meltano/sdk/issues/1646) Use `get_new_paginator` in REST tap cookiecutter template

### ⚙️ Under the Hood

- [#1668](https://github.com/meltano/sdk/issues/1668) Break out default batch file writer into a separate class

### 📚 Documentation Improvements

- [#1685](https://github.com/meltano/sdk/issues/1685) Add PyCharm debugging tips to docs
- [#1673](https://github.com/meltano/sdk/issues/1673) Fix docs build by specifying OS in RTD config file

## v0.26.0 (2023-05-02)

### ✨ New

- [#1623](https://github.com/meltano/sdk/issues/1623) Explicitly support URL params in string form

## v0.25.0 (2023-04-25)

### ✨ New

- [#1603](https://github.com/meltano/sdk/issues/1603) Allow `allowed_values` and `examples` in any JSON schema type constructor

### ⚙️ Under the Hood

- [#1610](https://github.com/meltano/sdk/issues/1610) Consolidate config parsing for all plugin base classes

## v0.24.0 (2023-04-12)

### ✨ New

- [#1601](https://github.com/meltano/sdk/issues/1601) Allow skipping child streams by returning an empty child context from parent stream
- [#1581](https://github.com/meltano/sdk/issues/1581) Add `pattern`, `contentMediaType`, and `contentEncoding` to Schema data class -- _**Thanks @BuzzCutNorman!**_

### 🐛 Fixes

- [#1587](https://github.com/meltano/sdk/issues/1587) Update cookiecutter tests path

### ⚙️ Under the Hood

- [#1570](https://github.com/meltano/sdk/issues/1570) Move "about" formatting logic into dedicated classes

## v0.23.0 (2023-04-04)

### ✨ New

- [#1563](https://github.com/meltano/sdk/issues/1563) Migrate shell scripts for cookiecutter e2e tests to Nox -- _**Thanks @mkranna!**_

### 🐛 Fixes

- [#1574](https://github.com/meltano/sdk/issues/1574) Conform metric field `type` to Singer spec
- [#1436](https://github.com/meltano/sdk/issues/1436) Handle sync abort, reduce duplicate `STATE` messages, rename `_MAX_RECORD_LIMIT` as `ABORT_AT_RECORD_COUNT`

## v0.22.1 (2023-03-28)

### 🐛 Fixes

- [#1172](https://github.com/meltano/sdk/issues/1172) Handle merging of SQL types when character column lengths are less than the max -- _**Thanks @BuzzCutNorman!**_
- [#1524](https://github.com/meltano/sdk/issues/1524) Preserve `__alias__` when mapping streams with repeated schema messages -- _**Thanks @DanilJr!**_
- [#1526](https://github.com/meltano/sdk/issues/1526) Handle missing `type` value when checking JSON schema types

### 📚 Documentation Improvements

- [#1553](https://github.com/meltano/sdk/issues/1553) Change link color from pink to blue
- [#1544](https://github.com/meltano/sdk/issues/1544) Update branding colors in docs site
- [#1518](https://github.com/meltano/sdk/issues/1518) Fix HATEOAS pagination example

## v0.22.0 (2023-03-14)

### ✨ New

- [#1478](https://github.com/meltano/sdk/issues/1478) Retry some streaming and decoding request errors -- _**Thanks @visch!**_
- [#1480](https://github.com/meltano/sdk/issues/1480) Added `RESTStream.backoff_jitter` to support custom backoff jitter generators -- _**Thanks @visch!**_
- [#1438](https://github.com/meltano/sdk/issues/1438) Cookiecutter target tox ini -- _**Thanks @mkranna!**_

### 🐛 Fixes

- [#1467](https://github.com/meltano/sdk/issues/1467) Move `pyarrow` and `viztracer` extras to main dependencies
- [#1487](https://github.com/meltano/sdk/issues/1487) Address SQLAlchemy 2.0 deprecation warnings
- [#1482](https://github.com/meltano/sdk/issues/1482) Use pipx to run tox in CI template
- [#1454](https://github.com/meltano/sdk/issues/1454) Cookiecutter bearer auth config -- _**Thanks @radbrt!**_
- [#1434](https://github.com/meltano/sdk/issues/1434) Tap template: fix style and docstrings, and add test cases for SQL and "Other" sources -- _**Thanks @flexponsive!**_

### 📚 Documentation Improvements

- [#1492](https://github.com/meltano/sdk/issues/1492) Fix imports in pagination guide
- [#1446](https://github.com/meltano/sdk/issues/1446) Property conformance doc typo fix -- _**Thanks @radbrt!**_

## v0.21.0 (2023-02-21)

### 🐛 Fixes

- [#1410](https://github.com/meltano/sdk/issues/1410) Tap template: fix style, types and imports; and also catch more errors by building from replay files in CI -- _**Thanks @flexponsive!**_
- [#1428](https://github.com/meltano/sdk/issues/1428) Tap template: cover all REST authentication cases, and one GraphQL case -- _**Thanks @flexponsive!**_

## v0.20.0 (2023-02-13)

### ✨ New

- [#1365](https://github.com/meltano/sdk/issues/1365) Add `strptime_to_utc` and `strftime` functions to `_singerlib.utils` -- _**Thanks @menzenski!**_
- [#1394](https://github.com/meltano/sdk/issues/1394) Refactor SQLConnector connection handling -- _**Thanks @qbatten!**_
- [#1241](https://github.com/meltano/sdk/issues/1241) Support declaring variant for use in package name
- [#1109](https://github.com/meltano/sdk/issues/1109) Support `requests.auth` authenticators

### 🐛 Fixes

- [#1380](https://github.com/meltano/sdk/issues/1380) Move tests in cookiecutters to project root to support `pytest_plugins`
- [#1406](https://github.com/meltano/sdk/issues/1406) Use a version of `isort` compatible with Python 3.8
- [#1385](https://github.com/meltano/sdk/issues/1385) SQL Targets ignore collation when evaluating column data types -- _**Thanks @BuzzCutNorman!**_
- [#1342](https://github.com/meltano/sdk/issues/1342) Remove SQLSink snakecase conform in favor of simpler transformations
- [#1364](https://github.com/meltano/sdk/issues/1364) TapDiscoveryTest remove catalog if one is passed

### 📚 Documentation Improvements

- [#1390](https://github.com/meltano/sdk/issues/1390) Add incremental replication example -- _**Thanks @flexponsive!**_

## v0.19.0 (2023-01-30)

### ✨ New

- [#1171](https://github.com/meltano/sdk/issues/1171) Improve included tap and target tests in `singer_sdk.testing`

### 🐛 Fixes

- [#1345](https://github.com/meltano/sdk/issues/1345) Remove tox dependency from tap/target template

### 📚 Documentation Improvements

- [#1358](https://github.com/meltano/sdk/issues/1358) Fix typo in `if __name__ == ` example

## v0.18.0 (2023-01-23)

### ✨ New

- [#1283](https://github.com/meltano/sdk/issues/1283) Automatic catalog selection of replication keys

### 📚 Documentation Improvements

- [#1335](https://github.com/meltano/sdk/issues/1335) Stream maps example for adding property with hardcoded string value

## v0.17.0 (2023-01-06)

### 🐛 Fixes

- [#1308](https://github.com/meltano/sdk/issues/1308) Replace hyphens with underscores when generating expected env var name `<PLUGIN_NAME>_LOGLEVEL` -- _**Thanks @adherr!**_
- [#887](https://github.com/meltano/sdk/issues/887) Make `conform_record_data_types` work on nested objects and arrays -- _**Thanks @Jack-Burnett!**_
- [#1287](https://github.com/meltano/sdk/issues/1287) Targets to fail gracefully when schema message is missing the `properties` key -- _**Thanks @visch!**_

### 📚 Documentation Improvements

- [#1293](https://github.com/meltano/sdk/issues/1293) Add link to the [EDK](https://edk.meltano.com)

## v0.16.0 (2022-12-19)

### ✨ New

- [#1262](https://github.com/meltano/sdk/issues/1262) Support string `"__NULL__"` wherever null values are allowed in stream maps configuration

### 🐛 Fixes

- [#1281](https://github.com/meltano/sdk/issues/1281) Apply Version bump commit file perms with sudo
- [#1280](https://github.com/meltano/sdk/issues/1280) Set repo file perms after checkout in Version bump workflow
- [#1214](https://github.com/meltano/sdk/issues/1214) Avoid duplicate entries in `required` array of JSON schema helpers

## v0.15.0 (2022-12-08)

### ✨ New

- [#1188](https://github.com/meltano/sdk/issues/1188) Support boolean `additional_properties` in JSON schema helper objects
- [#1237](https://github.com/meltano/sdk/issues/1237) Catch and retry `ConnectionResetError` exceptions in HTTP taps
- [#1087](https://github.com/meltano/sdk/issues/1087) S3 batch storage -- _**Thanks @jamielxcarter!**_
- [#1197](https://github.com/meltano/sdk/issues/1197) Support `patternProperties` in JSON schema helpers
- [#1157](https://github.com/meltano/sdk/issues/1157) Built-in handling of `default-target-schema` for SQL Targets -- _**Thanks @BuzzCutNorman!**_

### 🐛 Fixes

- [#1238](https://github.com/meltano/sdk/issues/1238) Ensure metric tags coming from stream context can be JSON-serialized
- [#1233](https://github.com/meltano/sdk/issues/1233) Add level and logger name to default log format
- [#1219](https://github.com/meltano/sdk/issues/1219) Schema passthrough for whitelisted fields
- [#1174](https://github.com/meltano/sdk/issues/1174) Do not emit log message if no record properties were ignored
- [#1192](https://github.com/meltano/sdk/issues/1192) Change max record age for emitting state messages to 5 instead of 30 mins -- _**Thanks @spacecowboy!**_

### ⚡ Performance Improvements

- [#1196](https://github.com/meltano/sdk/issues/1196) Improve performance of record message serialization -- _**Thanks @Jack-Burnett!**_

### 📚 Documentation Improvements

- [#1243](https://github.com/meltano/sdk/issues/1243) Document inherited `PluginBase` attributes and methods
- [#1209](https://github.com/meltano/sdk/issues/1209) Fix argument descriptions for `OAuthAuthenticator`

## v0.14.0 (2022-11-16)

### ✨ New

- [#1175](https://github.com/meltano/sdk/issues/1175) Add `datetime` functions to simpleeval env in stream maps -- _**Thanks @qbatten!**_

### 🐛 Fixes

- [#1182](https://github.com/meltano/sdk/issues/1182) Update `SQLConnector` import for SQL target cookiecutter -- _**Thanks @radbrt!**_
- [#1168](https://github.com/meltano/sdk/issues/1168) `SQLConnector.table_exists()` to use separate `table_name` and `schema_name` instead of fully qualified name -- _**Thanks @BuzzCutNorman!**_
- [#1164](https://github.com/meltano/sdk/issues/1164) Write a valid final state message at the end of each stream sync -- _**Thanks @laurentS!**_

### ⚙️ Under the Hood

- [#1114](https://github.com/meltano/sdk/issues/1114) Make DDL overridable for column `ADD`, `ALTER`, and `RENAME` operations

## v0.13.1 (2022-11-08)

### 🐛 Fixes

- [#1126](https://github.com/meltano/sdk/issues/1126) Resolve failure in `_increment_stream_state()` for cases when `replication_method` is `LOG_BASED`
- [#1111](https://github.com/meltano/sdk/issues/1111) Push `_MAX_RECORDS_LIMIT` down into SQL

### ⚙️ Under the Hood

- [#1091](https://github.com/meltano/sdk/issues/1091) Move SQLConnector into a separate module, for use by both SQLStream and SQLSink

### 📚 Documentation Improvements

- [#1133](https://github.com/meltano/sdk/issues/1133) Fix duplicate `Known Limitations` header
- [#1118](https://github.com/meltano/sdk/issues/1118) Document `BATCH` limitations

## v0.13.0 (2022-10-24)

### ✨ New

- [#1098](https://github.com/meltano/sdk/issues/1098) Add JSON Schema `Property` helpers for `allowed_values` (`enum`) and `examples`
- [#1096](https://github.com/meltano/sdk/issues/1096) Add secrets support for tap and target config, via `Property(..., secret=True)`
- [#1039](https://github.com/meltano/sdk/issues/1039) Support conforming singer property names to target identifier constraints in SQL sinks

### 🐛 Fixes

- [#1093](https://github.com/meltano/sdk/issues/1093) Add environment support to the cookie cutter for `meltano.yml`
- [#1036](https://github.com/meltano/sdk/issues/1036) Create schema and table on `add_sink`

## v0.12.0 (2022-10-17)

### ✨ New

- [#1032](https://github.com/meltano/sdk/issues/1032) Support stream property selection push-down in SQL streams
- [#978](https://github.com/meltano/sdk/issues/978) Allow configuring a dedicated metrics logger

### 🐛 Fixes

- [#1043](https://github.com/meltano/sdk/issues/1043) Batch storage `split_url` to work with Windows paths -- _**Thanks @BuzzCutNorman!**_
- [#826](https://github.com/meltano/sdk/issues/826) Remove Poetry version pin for GitHub Actions -- _**Thanks @visch!**_
- [#1001](https://github.com/meltano/sdk/issues/1001) Use column name in `allow_column_alter` error message

### 📚 Documentation Improvements

- [#1060](https://github.com/meltano/sdk/issues/1060) Add explanation and recommendations for context usage
- [#1074](https://github.com/meltano/sdk/issues/1074) Document an example implementation and usage of `BaseHATEOASPaginator`
- [#1020](https://github.com/meltano/sdk/issues/1020) Fixed typo in `docs/stream_maps.md` -- _**Thanks @spacecowboy!**_
- [#1006](https://github.com/meltano/sdk/issues/1006) Add links to Meltano install/tut

## v0.11.1 (2022-09-27)

### 🐛 Fixes

- [#999](https://github.com/meltano/sdk/issues/999) Absolute file paths created by taps running in BATCH mode can't be processed by the Sink

### 📚 Documentation Improvements

- Change `targetUrl` of semantic PR title check to point to SDK docs

## v0.11.0 (2022-09-23)

### ✨ New

- [#968](https://github.com/meltano/sdk/issues/968) Added cookiecutter support and docs for VSCode debugging
- [#904](https://github.com/meltano/sdk/issues/904) Add support for new `BATCH` message type in taps and targets

### 🐛 Fixes

- [#972](https://github.com/meltano/sdk/issues/972) Resolve issue where TypeError is thrown by SQLConnector cookiecutter implementation due to super() references

### 📚 Documentation Improvements

- [#988](https://github.com/meltano/sdk/issues/988) Add pipe before SDK logo in header
- [#970](https://github.com/meltano/sdk/issues/970) Move cookiecutter TODOs into markdown comments

## v0.10.0 (2022-09-12)

### ✨ New

- [#829](https://github.com/meltano/sdk/issues/829) Add checks for primary keys, replication keys and state partitioning keys to standard tap tests -- _**Thanks @laurentS!**_
- [#732](https://github.com/meltano/sdk/issues/732) Implement reference paginators.

### 🐛 Fixes

- [#898](https://github.com/meltano/sdk/issues/898) Fix SQL type merging for pre-existing target tables -- _**Thanks @BuzzCutNorman!**_
- [#856](https://github.com/meltano/sdk/issues/856) Fix typo RecordsWitoutSchemaException -> RecordsWithoutSchemaException.

### ⚙️ Under the Hood

- Use `__future__.annotations` on `singer_sdk.helpers._singer`

### 📚 Documentation Improvements

- [#950](https://github.com/meltano/sdk/issues/950) Document missing initializers for authentication and pagination helpers.
- [#947](https://github.com/meltano/sdk/issues/947) Remove stale autodoc page for RecordsWitoutSchemaException.
- [#942](https://github.com/meltano/sdk/issues/942) Add docs preview links to PR description.

## v0.9.0 (2022-08-24)

### ✨ New

- [#842](https://github.com/meltano/sdk/issues/842) Allow authenticating more generic requests
- [#919](https://github.com/meltano/sdk/issues/919) add `ConnectionError` to list of backoff exceptions for auto-retry

### 🐛 Fixes

- [#917](https://github.com/meltano/sdk/issues/917) Allow Singer schemas to include the `required` and `enum` fields
- [#759](https://github.com/meltano/sdk/issues/759) Use recent start_date as starting_replication_value

### ⚙️ Under the Hood

- [#908](https://github.com/meltano/sdk/issues/908) Allow overriding the bulk insert statement in `SQLSink`

### 📚 Documentation Improvements

- [#914](https://github.com/meltano/sdk/issues/914) Bump Pygments and update dbt example
- [#900](https://github.com/meltano/sdk/issues/900) Generate documentation for constructor parameters

## v0.8.0 (2022-08-05)

### 🐛 Fixes

- [#784](https://github.com/meltano/sdk/issues/784) Update return type for `backoff_max_tries` to reflect it accepts a callable that returns an integer
- [#874](https://github.com/meltano/sdk/issues/874) Singer metrics are now properly emitted in JSON format --_Thanks, **@Jack-Burnett!**_

### 📚 Documentation Improvements

- [#869](https://github.com/meltano/sdk/issues/869) Cleanup whitespace in backoff code samples

## v0.7.0 (2022-07-21)

### ✨ New

- [#785](https://github.com/meltano/sdk/issues/785) Output full URL path in error messages

### 🐛 Fixes

- [#815](https://github.com/meltano/sdk/issues/815) Generate correct SQL target project from cookiecutter
- [#782](https://github.com/meltano/sdk/issues/782) Allow lists and dictionaries as types for default JSON values

### 📚 Documentation Improvements

- [#823](https://github.com/meltano/sdk/issues/823) Add link to the sdk for README generation regarding Stream Maps
- [#813](https://github.com/meltano/sdk/issues/813) Fix PyPI trove classifiers
- [#783](https://github.com/meltano/sdk/issues/783) Document using pipx inject for nox-poetry

## v0.6.1 (2022-07-01)

### Fix

- Fix missing typing-extensions for Python\<3.10 (#776)

## 0.6.0 - (2022-06-30)

### New

- Tap and Target SDK: Adds the ability to override the [logging level](https://sdk.meltano.com/en/latest/implementation/logging.html) via `LOGLEVEL` environment variables. ([!300](https://gitlab.com/meltano/sdk/-/merge_requests/300)) - Thanks, _**[Eric Boucher](https://gitlab.com/ericboucher)**_!
- Tap SDK: Allow sort checking to be disabled for taps with un-sortable replication keys. ([#729](https://github.com/meltano/sdk/issues/729), [#730](https://github.com/meltano/sdk/pull/730)) - Thanks, _**[Ilkka](https://github.com/ilkkapeltola)**_!
- Tap SDK: Add `Stream.calculate_sync_cost` hook to gather "cost" (in terms of number of requests, etc.) for each stream. ([#348](https://github.com/meltano/sdk/issues/348), [#704](https://github.com/meltano/sdk/pull/704)) - Thanks, _**[Laurent Savaëte](https://github.com/laurentS)**_!
- Target SDK: Add end-of-pipe clean up hooks for `Sink` implementations ([#750](https://github.com/meltano/sdk/pull/750)) - Thanks, _**[Alexander Butler](https://github.com/z3z1ma)**_!

### Changes

- Tap SDK: Bump minimum version of `PyJWT` to `2.4` ([#396](https://gitlab.com/meltano/sdk/-/issues/396), [!302](https://gitlab.com/meltano/sdk/-/merge_requests/302)).
- Tap SDK: Compare replication key values when incrementing state, only if the `check_sorted` flag is set to True ([#736](https://github.com/meltano/sdk/issues/736), [#737](https://github.com/meltano/sdk/pull/737)).

### Fixes

- Tap and Target SDK: Resolves an issue where SQLAlchemy logs would be printed to `STDOUT`. ([!303](https://gitlab.com/meltano/sdk/-/merge_requests/303)) - Thanks, _**[Andrey Tatarinov](https://gitlab.com/elephantum)**_!
- Tap SDK: Reduces number of log lines printed when unmapped properties are ignored from the source API ([!300](https://gitlab.com/meltano/sdk/-/merge_requests/300)) - Thanks, _**[Eric Boucher](https://gitlab.com/ericboucher)**_!
- Tap and Target SDK: Remove trailing parenthesis from logged version ([#766](https://github.com/meltano/sdk/issues/766), [#767](https://github.com/meltano/sdk/pull/767)).

## 0.5.0 - (2022-05-19)

### New

- Tap and Target SDK: The `--config=ENV` option now also considers environment variables from a
  dotenv (`.env`) file if present ([#384](https://gitlab.com/meltano/sdk/-/issues/384), [!293](https://gitlab.com/meltano/sdk/-/merge_requests/293)).

### Changes

- Target SDK: Use generic SQLALchemy markers for parameterized queries in SQL targets ([#376](https://gitlab.com/meltano/sdk/-/issues/376), [!287](https://gitlab.com/meltano/sdk/-/merge_requests/287)) - _Thanks, **[Thomas Briggs](https://gitlab.com/tbriggs2)**_!

- Target SDK: Explicitly specify column names when inserting rows in SQL targets ([#385](https://gitlab.com/meltano/sdk/-/issues/385), [!294](https://gitlab.com/meltano/sdk/-/merge_requests/294)) - _Thanks, **[Thomas Briggs](https://gitlab.com/tbriggs2)**_!

### Fixes

- Target SDK: Fixes bug where an `activate_version` message caused an error when destination table does not exist ([#372](https://gitlab.com/meltano/sdk/-/issues/372), [!285](https://gitlab.com/meltano/sdk/-/merge_requests/285)) - _Thanks, **[Thomas Briggs](https://gitlab.com/tbriggs2)**_!

- Tap and Target SDK: Do not fail `--about` option if tap or target is not configured ([#379](https://gitlab.com/meltano/sdk/-/issues/379), [!291](https://gitlab.com/meltano/sdk/-/merge_requests/291)).

## 0.4.9 - (2022-05-12)

### New

- Tap SDK: Improved helpers for handling rate limits, backoff and retries ([#137](https://gitlab.com/meltano/sdk/-/issues/137), [#140](https://gitlab.com/meltano/sdk/-/issues/140), [!277](https://gitlab.com/meltano/sdk/-/merge_requests/277)) - _Thanks, **[Fred O'Loughlin](https://gitlab.com/fred-oloughlin-fl)**_!

### Changes

- Remove "errors" from non-error log line to improve log searchability ([!279](https://gitlab.com/meltano/sdk/-/merge_requests/279/diffs)) - _Thanks, **[Laurent Savaëte](https://gitlab.com/LaurentS)**_!

### Fixes

- Tap and Target SDK: Fixed a bug where setting stream map property to `null` did not remove it from SCHEMA message ([#370](https://gitlab.com/meltano/sdk/-/issues/370), [!286](https://gitlab.com/meltano/sdk/-/merge_requests/286)) - _Thanks, **[Ryan Whitten](https://gitlab.com/rwhitten577)**_!
- Tap and Target SDK: Fixed a bug where flattening resulted in an invalid SCHEMA message ([!286](https://gitlab.com/meltano/sdk/-/merge_requests/286)) - _Thanks, **[Ryan Whitten](https://gitlab.com/rwhitten577)**_!

## 0.4.8 - (2022-05-05)

### Fixes

- Target SDK: Use `maxLength` in SQL targets for string fields if the schema provides it ([#371](https://gitlab.com/meltano/sdk/-/issues/371), [!284](https://gitlab.com/meltano/sdk/-/merge_requests/284)) - _Thanks, **[Thomas Briggs](https://gitlab.com/tbriggs2)**_!

## 0.4.7 - (2022-04-28)

### Fixes

- Tap Cookiecutter: Fixed a bug where the wrong key was used to select the appropriate `Tap` class for SQL taps ([#353](https://gitlab.com/meltano/sdk/-/issues/353), [!275](https://gitlab.com/meltano/sdk/-/merge_requests/275)) - _Thanks, **[Dan Norman](https://gitlab.com/BuzzCutNorman)**_!
- Tap Cookiecutter: Fixed a bug where `client.py` for SQL taps was overwritten during initialization ([#354](https://gitlab.com/meltano/sdk/-/issues/354), [!276](https://gitlab.com/meltano/sdk/-/merge_requests/276)) - _Thanks, **[Dan Norman](https://gitlab.com/BuzzCutNorman)**_!
- Tap SDK: Fixed a bug where a parent stream emitted schema messages when it's not selected, but at least one of its child streams is ([#366](https://gitlab.com/meltano/sdk/-/issues/366), [!280](https://gitlab.com/meltano/sdk/-/merge_requests/280))
- Tap SDK: Bump `pyjwt` dependency to `~=2.3` ([!281](https://gitlab.com/meltano/sdk/-/merge_requests/281)) - _Thanks, **[Eric Boucher](https://gitlab.com/ericboucher)**_!

## 0.4.6 - (2022-04-21)

### Fixes

- Raise more descriptive exceptions when wrapped JSON typing classes needs to be instantiated ([#55](https://gitlab.com/meltano/sdk/-/issues/55), [#360](https://gitlab.com/meltano/sdk/-/issues/360), [!270](https://gitlab.com/meltano/sdk/-/merge_requests/270)).
- Support JSONPath extensions in `records_jsonpath` and `next_page_token_jsonpath` ([#361](https://gitlab.com/meltano/sdk/-/issues/361), [!271](https://gitlab.com/meltano/sdk/-/merge_requests/271)).

## 0.4.5 - (2022-04-08)

### Fixes

- Fixed a bug where setting a stream map property to null did not remove the property ([#352](https://gitlab.com/meltano/sdk/-/issues/352), [!263](https://gitlab.com/meltano/sdk/-/merge_requests/263)).
- Avoid SQLAlchemy deprecation warning caused by using `Engine.has_table()` ([#341](https://gitlab.com/meltano/sdk/-/issues/341), [!264](https://gitlab.com/meltano/sdk/-/merge_requests/264))
- Resolve issue where "falsey" defaults like '0', '', and 'False' would not be properly applied to tap settings config. ([#357](https://gitlab.com/meltano/sdk/-/issues/357), [!265](https://gitlab.com/meltano/sdk/-/merge_requests/265))
- Return to stable `poetry-core` version in cookiecutter templates ([#338](https://gitlab.com/meltano/sdk/-/issues/338), [!260](https://gitlab.com/meltano/sdk/-/merge_requests/260))

## 0.4.4 - (2022-03-03)

### New

- Define all built-in JSON Schema string formats as separate types ([#336](https://gitlab.com/meltano/sdk/-/issues/336), [!250](https://gitlab.com/meltano/sdk/-/merge_requests/250)) - _Thanks, **[Reuben Frankel](https://gitlab.com/ReubenFrankel)**_!

## 0.4.3 - (2022-02-18)

### New

- Enable JSONPath for GraphQL record extraction ([#327](https://gitlab.com/meltano/sdk/-/issues/327), [!247](https://gitlab.com/meltano/sdk/-/merge_requests/247)) - _Thanks, **[Fred O'Loughlin](https://gitlab.com/fred-oloughlin-fl)**_!

### Changes

- Deprecate Python 3.6 ([#316](https://gitlab.com/meltano/sdk/-/issues/316), [!246](https://gitlab.com/meltano/sdk/-/merge_requests/246))

## 0.4.2 - (2022-02-04)

### New

- Add record and schema flattening in Stream Maps ([!236](https://gitlab.com/meltano/sdk/-/merge_requests/236)),

### Fixes

- Resolve issues when aliasing stream maps using the keywords `__alias__`, `__source__`, or `__else__` ([#301](https://gitlab.com/meltano/sdk/-/issues/301), [#302](https://gitlab.com/meltano/sdk/-/issues/302), [!243](https://gitlab.com/meltano/sdk/-/merge_requests/243))

## 0.4.1 - (2022-01-27)

### Changes

- Always sync one record per stream when invoking with `--test` or `--test=all` ([#311](https://gitlab.com/meltano/sdk/-/issues/311), [!241](https://gitlab.com/meltano/sdk/-/merge_requests/241))
- Add `--test=schema` option to emit tap SCHEMA messages only ([!218](https://gitlab.com/meltano/sdk/-/merge_requests/218)) - _Thanks, **[Laurent Savaëte](https://gitlab.com/LaurentS)**_!

## 0.4.0 - (2022-01-21)

### New

- Add support for SQL Taps ([#74](https://gitlab.com/meltano/sdk/-/issues/74), [!44](https://gitlab.com/meltano/sdk/-/merge_requests/44))
- Add support for SQL Targets ([#263](https://gitlab.com/meltano/sdk/-/issues/263), [!44](https://gitlab.com/meltano/sdk/-/merge_requests/44), [!200](https://gitlab.com/meltano/sdk/-/merge_requests/200), [!239](https://gitlab.com/meltano/sdk/-/merge_requests/239))
- Added Licence tracking to SDK GitLab Project ([#166](https://gitlab.com/meltano/sdk/-/issues/166), [!237](https://gitlab.com/meltano/sdk/-/merge_requests/237))

## 0.3.18 - (2022-01-13)

### New

- Inline Mapper SDK: Support for creation of inline mapper plugins ([#257](https://gitlab.com/meltano/sdk/-/issues/257), [!234](https://gitlab.com/meltano/sdk/-/merge_requests/234))
- Tap and Target Cookiecutter: Support editable pip installs (`pip install -e .`) with [PEP 660](https://www.python.org/dev/peps/pep-0660/) ([#238](https://gitlab.com/meltano/sdk/-/issues/238), [!231](https://gitlab.com/meltano/sdk/-/merge_requests/231))

### Fixes

- Tap Cookiecutter: Add output directory for `target-jsonl` ([!228](https://gitlab.com/meltano/sdk/-/merge_requests/228)) -- _Thanks, **[Niall Woodward](https://gitlab.com/NiallRees)**!_
- Tap SDK: Make the `expires_in` property optional in OAuth response ([#297](https://gitlab.com/meltano/sdk/-/issues/297), [!232](https://gitlab.com/meltano/sdk/-/merge_requests/232)) -- _Thanks, **[Daniel Ferguson](https://gitlab.com/daniel-ferguson)**!_

## 0.3.17 - (2021-12-16)

### New

- Tap SDK: Add configurable timeout for HTTP requests ([#287](https://gitlab.com/meltano/sdk/-/issues/287), [!217](https://gitlab.com/meltano/sdk/-/merge_requests/217), [!225](https://gitlab.com/meltano/sdk/-/merge_requests/225)) -- _Thanks, **[Josh Lloyd](https://gitlab.com/jlloyd3)**!_
- Tap and Target SDK: Adds support for Python 3.10 ([#293](https://gitlab.com/meltano/sdk/-/issues/293), [!224](https://gitlab.com/meltano/sdk/-/merge_requests/224))

### Fixes

- Resolve lint errors when ArrayType is used to wrap other types ([!223](https://gitlab.com/meltano/sdk/-/merge_requests/223)) -- _Thanks, **[David Wallace](https://gitlab.com/dwallace0723)**!_

## 0.3.16 - (2021-12-09)

### Fixes

- Tap SDK: Fix datelike type parsing bug with nested schemas ([#283](https://gitlab.com/meltano/sdk/-/issues/283), [!219](https://gitlab.com/meltano/sdk/-/merge_requests/219))
- Tap SDK: Resolved bug in `--test` which caused child streams to not use record limiting ([#268](https://gitlab.com/meltano/sdk/-/issues/268), [!204](https://gitlab.com/meltano/sdk/-/merge_requests/204), [!220](https://gitlab.com/meltano/sdk/-/merge_requests/220)) -- _Thanks, **[Derek Visch](https://gitlab.com/vischous)**!_

## 0.3.15 - (2021-12-03)

### Fixes

- Tap SDK: Fixed mapped `__key_properties__` not being passed to the emitted schema message ([#281](https://gitlab.com/meltano/sdk/-/issues/281), [!209](https://gitlab.com/meltano/sdk/-/merge_requests/209))
- Tap SDK: Fixed missing schema during development causing sync to fail [#284](https://gitlab.com/meltano/sdk/-/issues/284), [!212](https://gitlab.com/meltano/sdk/-/merge_requests/212) -- _Thanks, **[Fred Reimer](https://gitlab.com/freimer)**!_

## 0.3.14 - (2021-11-18)

### New

- Tap SDK: New method `RESTStream.validate_response` for custom validation of HTTP responses ([#207](https://gitlab.com/meltano/sdk/-/issues/207), [!195](https://gitlab.com/meltano/sdk/-/merge_requests/195))
- Tap SDK: New method `RESTStream.request_decorator` for custom back-off and retry parameters ([#137](https://gitlab.com/meltano/sdk/-/issues/137), [!195](https://gitlab.com/meltano/sdk/-/merge_requests/195))

### Changes

- Target SDK: Split sink classes into separate modules ([#264](https://gitlab.com/meltano/sdk/-/issues/264), [!201](https://gitlab.com/meltano/sdk/-/merge_requests/201))

### Fixes

- Target SDK: Document options for the target CLI and accept multiple config files as input ([!183](https://gitlab.com/meltano/sdk/-/merge_requests/183))

## 0.3.13 - (2021-10-28)

### New

- Target SDK: CLI flag for targets to read messages from a file instead of stdin ([#249](https://gitlab.com/meltano/sdk/-/issues/249), [!190](https://gitlab.com/meltano/sdk/-/merge_requests/190)) -- _Thanks, **[Charles Julian Knight](https://gitlab.com/rabidaudio)**!_
- Target SDK: Add target mock classes and tap-to-target scenario tests ([#198](https://gitlab.com/meltano/sdk/-/issues/198), [!138](https://gitlab.com/meltano/sdk/-/merge_requests/138))
- Tap and Target SDK: Create expanded list of capabilities ([#186](https://gitlab.com/meltano/sdk/-/issues/186), [!141](https://gitlab.com/meltano/sdk/-/merge_requests/141))

## 0.3.12 - (2021-10-21)

### Fixes

- Tap and Target SDK: Fix markdown table formatting in `--about` for multi-line settings descriptions ([#240](https://gitlab.com/meltano/sdk/-/issues/240), [!185](https://gitlab.com/meltano/sdk/-/merge_requests/185))
- Tap SDK: Clarify undocumented feature of filtering `None` from `post_process()` ([#233](https://gitlab.com/meltano/sdk/-/issues/233), [!187](https://gitlab.com/meltano/sdk/-/merge_requests/187))
- Tap and Target SDK: Add `dataclasses` as an explicit third-party dependency for Python 3.6 ([#245](https://gitlab.com/meltano/sdk/-/issues/245), [!189](https://gitlab.com/meltano/sdk/-/merge_requests/189))
- Tap and Target SDK: Allows `--discover` and `--about` execution without requiring settings validation ([#235](https://gitlab.com/meltano/sdk/-/issues/235), [!188](https://gitlab.com/meltano/sdk/-/merge_requests/188))

## 0.3.11 - (2021-10-07)

### New

- Tap and Target SDK: Adds capability to print markdown docs with `--about --format=markdown` ([!172](https://gitlab.com/meltano/sdk/-/merge_requests/172), [!180](https://gitlab.com/meltano/sdk/-/merge_requests/180)) -- _Thanks, **[Nick Müller](https://gitlab.com/muellernick1994)**!_

### Changes

- Tap and Target SDK: Autogenerated docstrings for arguments, return types, and exceptions raised ([!166](https://gitlab.com/meltano/sdk/-/merge_requests/166)).
- Tap and Target SDK: Support Black by default by bumping min Python version to 3.6.2. (#224, !169)

### Fixes

- Fixes a bug where tox invocations after initial setup failed ([!179](https://gitlab.com/meltano/sdk/-/merge_requests/179)) -- _Thanks, **[Jon Watson](https://gitlab.com/jawats)**!_.
- Tap SDK: Fixes a bug in `Stream.get_starting_timestamp()` and `Stream.get_starting_replication_key_value()` calls where results where not cached breaking stream sorting ([!157](https://gitlab.com/meltano/sdk/-/merge_requests/157))

## 0.3.10 - (2021-09-30)

### Changes

- Tap and Target SDK: Prevents the leaking of sensitive configuration values when JSON schema validation fails ([!173](https://gitlab.com/meltano/sdk/-/merge_requests/173)) -- _Thanks, **[Kevin Mullins](https://gitlab.com/zyzil)**!_.

## 0.3.9 - (2021-09-23)

### New

- Add description attribute to `Property` class for JSON schemas ([#159](https://gitlab.com/meltano/sdk/-/issues/159), [!164](https://gitlab.com/meltano/sdk/-/merge_requests/164)) -- _Thanks, **[Stephen Bailey](https://gitlab.com/stkbailey)**!_

### Changes

- Tap SDK: Set `key_properties = []` instead of `null` per the Singer spec ([!160](https://gitlab.com/meltano/sdk/-/merge_requests/160)) -- _Thanks, **[Niall Woodward](https://gitlab.com/NiallRees)**!_

### Fixes

- Tap SDK: Fixes issue where stream map schema generation fails when overriding the value of an existing property. ([#196](https://gitlab.com/meltano/sdk/-/issues/196), [!165](https://gitlab.com/meltano/sdk/-/merge_requests/165))

## 0.3.8 - (2021-09-16)

### Fixes

- Tap and Target SDK: Resolves `2to3` compatibility issues when installed with `setuptools>=58.0`.
- Resolve issue preventing repo from being cloned on Windows.

## 0.3.7 - (2021-09-09)

### New

- Tap and Target SDK: Added compatibility with [PEP 561](https://www.python.org/dev/peps/pep-0561/) and `mypy` type checking ([#212](https://gitlab.com/meltano/sdk/-/issues/212), [!150](https://gitlab.com/meltano/sdk/-/merge_requests/150)) -- _Thanks, **[Laurent Savaëte](https://gitlab.com/LaurentS)**!_

### Changes

- Tap SDK: Improved record parsing and validation performance, especially with large record objects ([#161](https://gitlab.com/meltano/sdk/-/issues/161), [!146](https://gitlab.com/meltano/sdk/-/merge_requests/146))
- Tap SDK: Changed the signature of `Stream.apply_catalog` to reflect new catalog parsing flow ([#161](https://gitlab.com/meltano/sdk/-/issues/161), [!146](https://gitlab.com/meltano/sdk/-/merge_requests/146))

## 0.3.6 - (2021-08-26)

### New

- Tap and Target SDK: Adds support for Python 3.9 (#66, !38)
- Tap SDK: Added support for new authenticator classes: `BasicAuthenticator`, `BearerTokenAuthenticator`, and `APIKeyAuthenticator` (#185, !128) -- _Thanks, **[Stephen Bailey](https://gitlab.com/stkbailey)**!_

### Changes

- Tap and Target SDK: Bumps `click` library version to 8.0 (#178, !140).
- Target SDK: Improves `BatchSink` performance by reducing the frequency by which batches are processed. (#172, !137)

### Fixes

- Tap SDK: Improves CLI `--help` output (#177, !140).
- Tap SDK: Fixes a bug in state tracking where timezone-aware timestamps are appended again with `+0:00` (#176, !142) -- _Thanks, **[Joshua Adeyemi](https://gitlab.com/joshua.a.adeyemi)**!_
- Tap SDK: Improve performance by reusing a single authenticator instance (#168, #173, !136)

## 0.3.5 - (2021-08-17)

### Fixes

- Tap SDK: Fixed a bug where not using a catalog file resulted in all streams being selected but all properties being removed from the schema and records (#190, !132)

## v0.3.4

### New

- Tap SDK: Added full support for selection metadata as specified by the [Singer Spec](https://hub.meltano.com/singer/spec#metadata), including metadata for `selected`, `selected-by-default`, and `inclusion` (!121)

### Changes

- Target SDK: Improved performance for Batch Sinks by skipping extra drain operations when newly received STATE messages are unchanged from the prior received STATE (#172, !125) -- _Thanks, **[Pat Nadolny](https://gitlab.com/pnadolny13)**!_

### Fixes

- Target SDK: Fixed a bug where would emit an invalid STATE payload (#188, !130) -- _Thanks, **[Pat Nadolny](https://gitlab.com/pnadolny13)**!_
- Tap SDK: Fixed a bug where replication key signposts were not correctly applied for streams which defined them (#180, !129)

## v0.3.3

### New

- Added JSONPath for taps to handle record extraction from API responses (!77)

### Fixes

- Resolve batch `context` not being reset between batches (#164, !117)

### Removes

- Removed unused `DEFAULT_BATCH_SIZE_ROWS` in favor of `max_size` for `BatchSink` implementations (#163, !118)

## v0.3.2

### Fixes

- Resolve stream map duplicates not aliased correctly (#154, !114)

## v0.3.1

### New

- Added target support for `add_record_metadata` config (#157, !111)

### Fixes

- Resolve target failures when dates are parsed prior to JSON Schema validation (#156, !110)
- Resolve target failures when `default_sink_class` is not used (#153, !109)
- Improved tap log messages when child property's selection metadata defaults to the parent's (#131, !91)

## v0.3.0

### New

- Added Stream Map feature for inline transformation and filtering capabilities (#63, !4, !92, !103)
- Added Target SDK, components and templates for building Singer targets (#96, !4)

### Breaks

- Removed methods deprecated in v0.2.0: `get_partition_state()` and `get_stream_or_partition_state()`. Affected developers should replace these with references to `get_context_state()`. (#152, !107)

## v0.2.0

### New

- Added support for parent-child streams (#97, !79)
- Added support for configurable metrics logging (#91, !79)
- Added ability to use fewer state bookmarks by setting `Stream.state_partitioning_keys` to a
  subset of available context keys (!79)

### Changes

- Renamed the optional `partition` dictionary arg in method signatures to the more generic `context` (!79)

### Deprecates

- The methods `Stream.get_partition_state()` and `Stream.get_stream_or_partition_state()`
  have been deprecated in favor of the new and simpler `get_context_state()` (!79)

### Improves

- Code coverage is now tracked and available as a tool for SDK contributors to further
  improve overall stability and help prioritize unit test development. (#39, !89)

## v0.1.6

Stability and bugfix release. No breaking changes.

### Fixes

- Resolved excessive logging during selection filtering. (#125, !83)
- Resolved issue where deselected sub-fields were incorrectly included in stream records. (#126, !85) -- _Thanks, **[Alex Levene](https://gitlab.com/alex.levene)**!_

### Improves

- Added improved type hints for developers, including mypy code compliance for improved stability. (#127, !86)

## v0.1.5

Bugfix release. No breaking changes.

### Fixes

- Resolved tap failure when a sorted stream has non-unique replication keys. (#120, !82)

## v0.1.4

Significant release with newly added features. No breaking changes.

### New

- Added support for GraphQL query variables (#115, !78)
- Added selection rules support for record and schema messages (#7, !26)

### Changes

- Improved cookiecutter template coverage, resolved readability issues. (#116, #119, !75)

### Fixes

- Resolved tap failure when a stream is missing from the input catalog. (#105, !80)
- Resolved bug where unsorted streams did not properly advance state bookmarks for incremental streams. (#118, !74)

## v0.1.3

Significant release with newly added features. No breaking changes.

### New

- Added `is_sorted` stream property, which enables long-running incremental streams to be
  resumed if interrupted. (!61)
- Added signpost feature to prevent bookmarks from advancing beyond the point where all
  records have been streamed. (!61)
- Added `get_replication_key_signpost()` stream method which defaults to the current time
  for timestamp-based replication keys. (!61)

### Fixes

- Fixed a scenario where _unsorted_ incremental streams would generate incorrect STATE bookmarks. (!61) -- _Thanks, **[Egi Gjevori](https://gitlab.com/egi-gjevori)**!_
- Fixed a problem where CI pipelines would fail when run from a fork. (!71) -- _Thanks, **[Derek Visch](https://gitlab.com/vischous)**!_
- Fixed fatal error when running from the cookiecutter shell script (#102, !64)

## v0.1.2

Fixes bug in state handling, adds improvements to documentation.

### Documentation

- Streamlined Dev Guide (!56)
- Added Code Samples page, including dynamic schema discovery examples (#33, !56)
- Added links to external sdk-based taps (#32, !56)
- Added static/dynamic property documentation (#86, !56)
- Added "implementation" docs for debugging and troubleshooting (#71, !41)

### Fixes

- Fixes bug in `Stream.get_starting_timestamp()` using incorrect state key (#94, !58)

## v0.1.1

Documentation and cookiecutter template improvements.

## New

- Added 'admin_name' field in cookiecutter, streamline poetry setup (!25)
- Added meltano integration and testing options (#47, !52)
- Added new cookiecutter `.sh` script to ease testing during development (!52)

### Changes

- Improved cookiecutter readme template with examples (#76, !53)

## v0.1.0

First official SDK release. Numerous changes and improvements implemented, with the goal of stabilizing the SDK
and making it broadly available to the community.

### New

- Added this CHANGELOG.md file (#68, !43)
- Added standardized tap tests (!36, #78, !46)
- Added SDK testing matrix for python versions 3.6, 3.7, 3.8 (#61, !33)
- Added support for multiple `--config=` inputs, combining one or more config.json files (#53, !27)
- Added new CLI `--test` option to perform connection test on all defined streams (#14, !28)
- Added default value support for plugin configs (!12) -- _Contributed by: **[Ken Payne](https://gitlab.com/kgpayne)**_

### Changes

- Promote `singer_sdk.helpers.typing` to `singer_sdk.typing` (#84)
- Modified environment variable parsing logic for arrays (#82)
- Renamed `http_headers` in `Authenticator` class to `auth_headers` (#75, !47)
- Expect environment variables in all caps (`<PLUGIN>_<SETTING>`) (#59, !34)
- Parse environment variables only if `--config=ENV` is passed (#53, !27)

### Fixes

- OAuth no longer applies `client_email` automatically if `client_id` is missing (#83)
- Resolved issue on Python 3.6: `cannot import 'metadata' from 'importlib'` (#58)
- Fixed issue reading from JSON file (!11) -- _Contributed by: **[Edgar R. Mondragón](https://gitlab.com/edgarrmondragon)**_
- Look only for valid plugin settings in environment variables (!21) -- _Contributed by: **[Edgar R. Mondragón](https://gitlab.com/edgarrmondragon)**_
- Fixed bug in `STATE` handling (!13) -- _Contributed by: **[Ken Payne](https://gitlab.com/kgpayne)**_

### Removes

- Remove parquet sample (#81,!48)

## v0.0.1-devx

Initial prerelease version for review and prototyping.
