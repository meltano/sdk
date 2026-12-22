"""Target abstract class."""

from __future__ import annotations

__lazy_modules__ = {
    "click",
    "collections.abc",
    "copy",
    "joblib",
    "pathlib",
    "singer_sdk.configuration._dict_config",
    "singer_sdk.exceptions",
    "singer_sdk.helpers._batch",
    "singer_sdk.helpers._compat",
    "singer_sdk.mapper",
    "singer_sdk.singerlib.encoding.base",
    "singer_sdk.singerlib.json",
    "singer_sdk.singerlib.types",
    "singer_sdk.sinks",
    "singer_sdk.sql",
    "types",
    "warnings",
}

import abc
import copy
import sys
import time
import typing as t
import warnings

import click
from joblib import Parallel, delayed, parallel_config

from singer_sdk.configuration._dict_config import merge_missing_config_jsonschema
from singer_sdk.exceptions import RecordsWithoutSchemaException
from singer_sdk.helpers._batch import BaseBatchFileEncoding
from singer_sdk.helpers._compat import SingerSDKDeprecationWarning
from singer_sdk.helpers.capabilities import (
    PluginCapabilities,
    TargetCapabilities,
    target_config_for_capabilities,
)
from singer_sdk.io_base import SingerReader
from singer_sdk.plugin_base import BaseSingerReader, _ConfigInput
from singer_sdk.singerlib.json import deserialize_json, serialize_json

if sys.version_info >= (3, 12):
    from typing import override  # noqa: ICN003
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import PurePath
    from types import FrameType

    from singer_sdk.helpers.capabilities import CapabilitiesEnum
    from singer_sdk.mapper import PluginMapper
    from singer_sdk.singerlib.encoding.base import GenericSingerReader
    from singer_sdk.singerlib.types import KeyProperties
    from singer_sdk.sinks import Sink
    from singer_sdk.sql import SQLTarget  # noqa: F401

_MAX_PARALLELISM = 8


def _merge_state(stored: dict, new: dict) -> dict:
    """Merge a new state onto a stored state, in place.

    Objects merge key by key. Any other value of the new state replaces the stored
    value.

    Args:
        stored: The stored state, which this function changes.
        new: The new state.

    Returns:
        The stored state, with the new state merged onto it.
    """
    for key, value in new.items():
        if isinstance(value, dict) and isinstance(stored.get(key), dict):
            _merge_state(stored[key], value)
        else:
            stored[key] = value
    return stored


class Target(BaseSingerReader, abc.ABC):
    """Abstract base class for targets.

    The `Target` class manages config information and is responsible for processing the
    incoming Singer data stream and orchestrating any needed target `Sink` objects. As
    messages are received from the tap, the `Target` class will automatically create
    any needed target `Sink` objects and send records along to the appropriate `Sink`
    object for that record.
    """

    _MAX_RECORD_AGE_IN_MINUTES: float = 5.0

    # Default class to use for creating new sink objects.
    # Required if `Target.get_sink_class()` is not defined.
    default_sink_class: type[Sink]

    message_reader_class: type[GenericSingerReader] = SingerReader
    """The message reader class to use for reading messages."""

    #: A list of plugin capabilities supported by this target.
    capabilities: t.ClassVar[t.Sequence[CapabilitiesEnum]] = [
        PluginCapabilities.ABOUT,
        PluginCapabilities.STREAM_MAPS,
        PluginCapabilities.FLATTENING,
        PluginCapabilities.STRUCTURED_LOGGING,
        TargetCapabilities.VALIDATE_RECORDS,
    ]

    def __init__(
        self,
        *,
        config: dict | PurePath | str | list[PurePath | str] | None = None,
        parse_env_config: bool = False,
        validate_config: bool = True,
        setup_mapper: bool = True,
        message_reader: GenericSingerReader | None = None,
        state_id: str | None = None,
        state_namespace: str | None = None,
        merge_state: bool = False,
    ) -> None:
        """Initialize the target.

        Args:
            config: Target configuration. Can be a dictionary, a single path to a
                configuration file, or a list of paths to multiple configuration
                files.
            parse_env_config: Whether to look for configuration values in environment
                variables.
            validate_config: True to require validation of config settings.
            setup_mapper: True to setup the mapper. Set to False if you want to
            message_reader: The message reader to use for reading messages.
            state_id: The ID of the state that the target writes to the destination
                after each drain.
            state_namespace: The namespace in the destination that holds the state,
                such as a database schema.
            merge_state: Whether the target merges the latest state onto the state
                of ``state_id`` that the destination held before the load.
        """
        super().__init__(
            config=config,
            parse_env_config=parse_env_config,
            validate_config=validate_config,
            message_reader=message_reader,
        )

        self.state_id = state_id
        self.state_namespace = state_namespace
        self.merge_state = merge_state
        self._latest_state: dict[str, dict] | None = None
        self._stored_state: dict | None = None
        self._drained_state: dict[str, dict] = {}
        self._sinks_active: dict[str, Sink] = {}
        self._sinks_to_clear: list[Sink] = []
        self._max_parallelism: int | None = _MAX_PARALLELISM

        # Approximated for max record age enforcement
        self._last_full_drain_at: float = time.time()

        self._mapper: PluginMapper | None = None

        if setup_mapper:
            self.setup_mapper()

    @property
    def max_parallelism(self) -> int:
        """Maximum number of sinks that can be drained in parallel.

        The default is 8 if not overridden.
        """
        if self._max_parallelism is not None:
            return self._max_parallelism

        return _MAX_PARALLELISM

    @max_parallelism.setter
    def max_parallelism(self, new_value: int) -> None:
        """Override the default (max) parallelism.

        The default is 8 if not overridden.

        Args:
            new_value: The new max degree of parallelism for this target.
        """
        self._max_parallelism = new_value

    def get_sink(
        self,
        stream_name: str,
        *,
        record: dict | None = None,
        schema: dict | None = None,
        key_properties: KeyProperties | None = None,
    ) -> Sink:
        """Return a sink for the given stream name.

        A new sink will be created if `schema` is provided and if either `schema` or
        `key_properties` has changed. If so, the old sink becomes archived and held
        until the next drain_all() operation.

        Developers only need to override this method if they want to provide a different
        sink depending on the values within the `record` object. Otherwise, please see
        `default_sink_class` property and/or the `get_sink_class()` method.

        Raises :class:`singer_sdk.exceptions.RecordsWithoutSchemaException` if sink does
        not exist and schema is not sent.

        Args:
            stream_name: Name of the stream.
            record: Record being processed.
            schema: Stream schema.
            key_properties: Primary key of the stream.

        Returns:
            The sink used for this target.
        """
        _ = record  # Custom implementations may use record in sink selection.
        if schema is None:
            return self._sinks_active[stream_name]

        existing_sink = self._sinks_active.get(stream_name, None)
        if not existing_sink:
            return self.add_sink(stream_name, schema, key_properties)

        if (
            existing_sink.original_schema != schema
            or existing_sink.key_properties != key_properties
        ):
            self.logger.info(
                "Schema or key properties for '%s' stream have changed. "
                "Initializing a new '%s' sink...",
                stream_name,
                stream_name,
            )
            self._sinks_to_clear.append(self._sinks_active.pop(stream_name))
            return self.add_sink(stream_name, schema, key_properties)

        return existing_sink

    def get_sink_class(self, stream_name: str) -> type[Sink]:
        """Get sink for a stream.

        Developers can override this method to return a custom Sink type depending
        on the value of `stream_name`. Optional when `default_sink_class` is set.

        Args:
            stream_name: Name of the stream.

        Returns:
            The sink class to be used with the stream.

        Raises:
            ValueError: If no :class:`singer_sdk.sinks.Sink` class is defined.
        """
        if self.default_sink_class:
            return self.default_sink_class

        msg = (
            f"No sink class defined for '{stream_name}' and no default sink class "
            "available."
        )
        raise ValueError(msg)

    def sink_exists(self, stream_name: str) -> bool:
        """Check sink for a stream.

        This method is internal to the SDK and should not need to be overridden.

        Args:
            stream_name: Name of the stream

        Returns:
            True if a sink has been initialized.
        """
        return stream_name in self._sinks_active

    def create_sink(
        self,
        *,
        stream_name: str,
        schema: dict,
        key_properties: KeyProperties | None = None,
    ) -> Sink:
        """Instantiate a new sink object for the given stream.

        Override this method to customize how sinks are constructed — for example,
        to inject a shared resource (a database connection, an auth token, a thread
        pool) at construction time without requiring sinks to reach back into the
        target at runtime.

        Args:
            stream_name: Name of the stream.
            schema: Schema of the stream.
            key_properties: Primary key of the stream.

        Returns:
            A new sink instance for the stream.
        """
        sink_class = self.get_sink_class(stream_name=stream_name)
        return sink_class(
            target=self,
            stream_name=stream_name,
            schema=schema,
            key_properties=key_properties,
        )

    @t.final
    def add_sink(
        self,
        stream_name: str,
        schema: dict,
        key_properties: KeyProperties | None = None,
    ) -> Sink:
        """Create a sink and register it.

        This method is internal to the SDK and should not need to be overridden.

        Args:
            stream_name: Name of the stream.
            schema: Schema of the stream.
            key_properties: Primary key of the stream.

        Returns:
            A new sink for the stream.
        """
        self.logger.debug("Initializing target sink '%s'...", self.name)
        sink = self.create_sink(
            stream_name=stream_name,
            schema=schema,
            key_properties=key_properties,
        )

        try:
            sink.setup()
        except Exception:  # pragma: no cover
            self.logger.error("Error initializing target sink '%s'", self.name)  # noqa: TRY400
            raise

        self._sinks_active[stream_name] = sink
        return sink

    def _assert_sink_exists(self, stream_name: str) -> None:
        """Raise a RecordsWithoutSchemaException exception if stream doesn't exist.

        Args:
            stream_name: TODO

        Raises:
            RecordsWithoutSchemaException: If sink does not exist and schema
                is not sent.
        """
        if not self.sink_exists(stream_name):
            msg = (
                f"A record for stream '{stream_name}' was encountered before a "
                "corresponding schema. Check that the Tap correctly implements "
                "the Singer spec."
            )
            raise RecordsWithoutSchemaException(msg)

    # Message handling

    def _handle_max_record_age(self) -> None:
        """Check if _MAX_RECORD_AGE_IN_MINUTES reached, and if so trigger drain."""
        if self._max_record_age_in_minutes > self._MAX_RECORD_AGE_IN_MINUTES:
            self.logger.info(
                "One or more records have exceeded the max age of %d minutes. "
                "Draining all sinks.",
                self._MAX_RECORD_AGE_IN_MINUTES,
            )
            self.drain_all()

    @override
    def process_endofpipe(self) -> None:
        """Called after all input lines have been read."""
        self.drain_all(is_endofpipe=True)

    @override
    def _process_record_message(self, message_dict: dict) -> None:
        """Process a RECORD message.

        Args:
            message_dict: TODO
        """
        self._assert_line_requires(message_dict, requires={"stream", "record"})

        stream_name = message_dict["stream"]
        if stream_name not in self.mapper.stream_maps:
            self._assert_sink_exists(stream_name)

        for stream_map in self.mapper.stream_maps[stream_name]:
            raw_record = copy.copy(message_dict["record"])
            transformed_record = stream_map.transform(raw_record)
            if transformed_record is None:
                # Record was filtered out by the map transform
                continue

            self._assert_sink_exists(stream_map.stream_alias)
            sink = self.get_sink(stream_map.stream_alias, record=transformed_record)
            context = sink._get_context(transformed_record)  # noqa: SLF001
            if sink.include_sdc_metadata_properties:
                sink._add_sdc_metadata_to_record(  # noqa: SLF001
                    transformed_record,
                    message_dict,
                    context,
                )
            else:
                sink._remove_sdc_metadata_from_record(transformed_record)  # noqa: SLF001

            sink._validate_and_parse(transformed_record)  # noqa: SLF001
            transformed_record = sink.preprocess_record(transformed_record, context)
            sink._singer_validate_message(transformed_record)  # noqa: SLF001

            sink.tally_record_read()
            sink.process_record(transformed_record, context)
            sink._after_process_record(context)  # noqa: SLF001

            if sink.is_full:
                self.logger.info(
                    "Target sink for '%s' is full. Current size is '%s'. Draining...",
                    sink.stream_name,
                    sink.current_size,
                )
                self.drain_one(sink)

        self._handle_max_record_age()

    @override
    def _process_schema_message(self, message_dict: dict) -> None:
        """Process a SCHEMA messages.

        Args:
            message_dict: The newly received schema message.
        """
        self._assert_line_requires(message_dict, requires={"stream", "schema"})
        self._assert_line_requires(message_dict["schema"], requires={"properties"})

        stream_name = message_dict["stream"]
        schema = message_dict["schema"]
        key_properties = message_dict.get("key_properties")
        do_registration = False
        if stream_name not in self.mapper.stream_maps:
            do_registration = True
        elif self.mapper.stream_maps[stream_name][0].raw_schema != schema:
            self.logger.info(
                "Schema has changed for stream '%s'. "
                "Mapping definitions will be reset.",
                stream_name,
            )
            do_registration = True
        elif (
            self.mapper.stream_maps[stream_name][0].raw_key_properties != key_properties
        ):
            self.logger.info(
                "Key properties have changed for stream '%s'. "
                "Mapping definitions will be reset.",
                stream_name,
            )
            do_registration = True

        if not do_registration:
            self.logger.debug(
                "No changes detected in SCHEMA message for stream '%s'. Ignoring.",
                stream_name,
            )
            return

        self.mapper.register_raw_stream_schema(
            stream_name,
            schema,
            key_properties,
        )
        for stream_map in self.mapper.stream_maps[stream_name]:
            _ = self.get_sink(
                stream_map.stream_alias,
                schema=stream_map.transformed_schema,
                key_properties=stream_map.transformed_key_properties,
            )

    @property
    def _max_record_age_in_minutes(self) -> float:
        return (time.time() - self._last_full_drain_at) / 60

    def _reset_max_record_age(self) -> None:
        self._last_full_drain_at = time.time()

    @override
    def _process_state_message(self, message_dict: dict) -> None:
        """Process a state message. drain sinks if needed.

        If state is unchanged, no actions will be taken.

        Args:
            message_dict: TODO
        """
        self._assert_line_requires(message_dict, requires={"value"})
        state = message_dict["value"]
        if self._latest_state == state:
            return
        self._latest_state = state

    @override
    def _process_activate_version_message(self, message_dict: dict) -> None:
        """Handle the optional ACTIVATE_VERSION message extension.

        Args:
            message_dict: TODO
        """
        stream_name = message_dict["stream"]

        for stream_map in self.mapper.stream_maps[stream_name]:
            sink = self.get_sink(stream_map.stream_alias)
            if not sink.process_activate_version_messages:
                self.logger.warning(
                    "`ACTIVATE_VERSION` messages are not enabled for '%s'. Ignoring.",
                    stream_map.stream_alias,
                )
                continue
            if not sink.include_sdc_metadata_properties:
                self.logger.warning(
                    "The `ACTIVATE_VERSION` feature uses the `_sdc_deleted_at` and "
                    "`_sdc_deleted_at` metadata properties so they will be added to "
                    "the schema for '%s' even though `add_record_metadata` is "
                    "disabled.",
                    sink.stream_name,
                )
            sink.activate_version(message_dict["version"])

    @override
    def _process_batch_message(self, message_dict: dict) -> None:
        """Handle the optional BATCH message extension.

        Args:
            message_dict: TODO
        """
        stream_name = message_dict["stream"]
        encoding = BaseBatchFileEncoding.from_dict(message_dict["encoding"])

        for stream_map in self.mapper.stream_maps[stream_name]:
            sink = self.get_sink(stream_map.stream_alias)
            sink.process_batch_files(
                encoding,
                message_dict["manifest"],
            )
            self._handle_max_record_age()

    # Sink drain methods

    @t.final
    def drain_all(self, *, is_endofpipe: bool = False) -> None:
        """Drains all sinks, starting with those cleared due to changed schema.

        This method is internal to the SDK and should not need to be overridden.

        Args:
            is_endofpipe: This is called after the target instance has finished
                listening to the stdin.
        """
        self._drain_all(self._sinks_to_clear, 1)
        if is_endofpipe:
            for sink in self._sinks_to_clear:
                sink._clean_up()  # ruff:ignore[private-member-access]
        self._sinks_to_clear = []
        self._drain_all(self._sinks_active.values(), self.max_parallelism)
        if is_endofpipe:
            for sink in self._sinks_active.values():
                sink._clean_up()  # ruff:ignore[private-member-access]

        if self._latest_state:
            if self.state_id is not None:
                state = copy.deepcopy(self._latest_state)
                if self.merge_state:
                    if self._stored_state is None:
                        self._stored_state = self.read_state().get(self.state_id, {})
                    state = _merge_state(copy.deepcopy(self._stored_state), state)
                self.write_state(self.state_id, state)
            self._write_state_message(copy.deepcopy(self._latest_state))

        self._reset_max_record_age()

    @t.final
    def drain_one(self, sink: Sink) -> None:  # noqa: PLR6301
        """Drain a specific sink.

        This method is internal to the SDK and should not need to be overridden.

        Args:
            sink: Sink to be drained.
        """
        if sink.current_size == 0:
            return

        draining_status = sink.start_drain()
        with sink.batch_processing_timer:
            sink.process_batch(draining_status)
        sink.mark_drained()

    def _drain_all(self, sink_list: Iterable[Sink], parallelism: int) -> None:
        if parallelism == 1:
            for sink in sink_list:
                self.drain_one(sink)
            return

        def _drain_sink(sink: Sink) -> None:
            self.drain_one(sink)

        with parallel_config(backend="threading", n_jobs=parallelism):
            Parallel()(delayed(_drain_sink)(sink=sink) for sink in sink_list)

    def read_state(self) -> dict[str, dict]:  # noqa: PLR6301
        """Read the states from the destination.

        The default implementation stores no state, so it returns no states.
        Override it in a target that declares
        :attr:`~singer_sdk.helpers.capabilities.PluginCapabilities.STATE`.

        Returns:
            The state that :meth:`write_state` last wrote for each state ID, keyed
            by the state ID.
        """
        return {}

    def write_state(self, state_id: str, state: dict) -> None:
        """Write the state to the destination.

        When the target runs with ``--state-id``, it calls this method after all
        sinks drain, and before it emits the state to stdout. A load skips an empty
        state. With ``--merge-state``, the state is the latest state merged onto the
        state of the ID that :meth:`read_state` returned before the first write:
        objects merge key by key, and any other value replaces the stored value.
        With ``--write-state``, it calls this method once for each state in
        the file, and an empty state deletes the state of the ID. The default
        implementation does nothing. Override it in a target that declares
        :attr:`~singer_sdk.helpers.capabilities.PluginCapabilities.STATE`.

        Args:
            state_id: The ID of the state.
            state: The state to store. In a load, it is the latest state, which is
                safe to persist because all records that it covers are drained.
        """

    def _write_state_message(self, state: dict) -> None:
        """Emit the stream's latest state.

        Args:
            state: TODO
        """
        state_json = serialize_json(state)
        self.logger.debug("Emitting completed target state %s", state_json)
        sys.stdout.write(f"{state_json}\n")
        sys.stdout.flush()

    # CLI handler

    @override
    def _handle_termination(  # pragma: no cover
        self,
        signum: int,
        frame: FrameType | None,
    ) -> None:
        """Handle termination signals.

        Args:
            signum: Signal number.
            frame: Frame object.
        """
        if self._is_terminating:
            # Duplicate signal, e.g. delivered both directly by the OS and
            # forwarded by an orchestrator such as Meltano. Let the in-flight
            # drain finish.
            return
        self._is_terminating = True
        self.logger.info(
            "Received termination signal %d, draining all sinks...",
            signum,
        )
        try:
            self.drain_all(is_endofpipe=True)
        finally:
            self._terminate()

    @classmethod
    @override
    def invoke(  # type: ignore[override]
        cls,
        *,
        about: bool = False,
        about_format: str | None = None,
        config: _ConfigInput | None = None,
        file_input: t.IO[str] | None = None,
        state_id: str | None = None,
        state_namespace: str | None = None,
        read_state: bool = False,
        write_state: t.IO[str] | None = None,
        merge_state: bool = False,
    ) -> None:  # ty:ignore[incompatible-method-override]
        """Invoke the target.

        Args:
            about: Display package metadata and settings.
            about_format: Specify output style for `--about`.
            config: Configuration file location or 'ENV' to use environment
                variables. Accepts multiple inputs as a tuple.
            file_input: Optional file to read input from.
            state_id: The ID of the state that a load writes to the destination.
            state_namespace: The namespace in the destination that holds the state.
            read_state: Print the states from the destination instead of a load.
            write_state: A file that maps state IDs to the states to write to the
                destination instead of a load.
            merge_state: Merge the latest state of a load onto the stored state of
                ``state_id``.

        Raises:
            UsageError: If ``--read-state`` and ``--write-state`` are used together,
                or if ``--merge-state`` is used without ``--state-id``.
        """
        if read_state and write_state is not None:
            msg = "--read-state and --write-state cannot be used together."
            raise click.UsageError(msg)
        if merge_state and state_id is None:
            msg = "--merge-state needs --state-id."
            raise click.UsageError(msg)

        super().invoke(about=about, about_format=about_format)
        cls.print_version(print_fn=cls.logger.info)
        config = config or _ConfigInput()

        target = cls(
            config=config.config,
            validate_config=True,
            parse_env_config=config.parse_env,
        )
        target.state_id = state_id
        target.state_namespace = state_namespace
        target.merge_state = merge_state
        if read_state:
            click.echo(serialize_json(target.read_state()))
            return

        if write_state is None:
            target.listen(file_input)
            return

        for written_state_id, state in deserialize_json(write_state.read()).items():
            target.write_state(written_state_id, state)

    @classmethod
    @override
    def get_singer_command(cls) -> click.Command:
        """Execute standard CLI handler for taps.

        Returns:
            A click.Command object.
        """
        command = super().get_singer_command()
        command.help = "Execute the Singer target."
        command.params.extend(
            [
                click.Option(
                    ["--input", "file_input"],
                    help="A path to read messages from instead of from standard in.",
                    type=click.File("r"),
                ),
            ],
        )
        if PluginCapabilities.STATE in cls.capabilities:
            command.params.extend([
                click.Option(
                    ["--state-id"],
                    help=(
                        "The ID of the state in the destination. A load writes "
                        "the latest state as the state of this ID after each "
                        "drain."
                    ),
                ),
                click.Option(
                    ["--state-namespace"],
                    help=(
                        "The namespace in the destination that holds the state, "
                        "such as a database schema."
                    ),
                ),
                click.Option(
                    ["--read-state"],
                    is_flag=True,
                    help=(
                        "Print the stored states as a JSON object that maps each "
                        "state ID to its state, then exit without a load."
                    ),
                ),
                click.Option(
                    ["--write-state"],
                    type=click.File(),
                    help=(
                        "Write the states in this JSON file, which maps each "
                        "state ID to its state, then exit without a load. An "
                        "empty state deletes the state of its ID."
                    ),
                ),
                click.Option(
                    ["--merge-state"],
                    is_flag=True,
                    help=(
                        "Merge the latest state of a load onto the state that the "
                        "destination held for --state-id before the load, instead "
                        "of replacing it."
                    ),
                ),
            ])

        return command

    @classmethod
    @override
    def append_builtin_config(cls, config_jsonschema: dict) -> None:
        """Appends built-in config to `config_jsonschema` if not already set.

        To customize or disable this behavior, developers may either override this class
        method or override the `capabilities` property to disabled any unwanted
        built-in capabilities.

        For all except very advanced use cases, we recommend leaving these
        implementations "as-is", since this provides the most choice to users and is
        the most "future proof" in terms of taking advantage of built-in capabilities
        which may be added in the future.

        Args:
            config_jsonschema: [description]
        """
        merge_missing_config_jsonschema(
            target_config_for_capabilities(cls.capabilities),
            config_jsonschema,
        )


def __getattr__(name: str) -> t.Any:  # noqa: ANN401
    """Provide backward compatibility for moved SQL classes.

    Args:
        name: The name of the attribute to import.

    Returns:
        The imported attribute.

    Raises:
        AttributeError: If the attribute is not found.
    """
    if name == "SQLTarget":
        warnings.warn(
            f"Importing {name} from singer_sdk.target_base is deprecated. "
            f"Please import from singer_sdk.sql instead: "
            f"from singer_sdk.sql import {name}",
            SingerSDKDeprecationWarning,
            stacklevel=2,
        )
        from singer_sdk.sql import SQLTarget  # noqa: PLC0415

        return SQLTarget

    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
