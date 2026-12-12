"""Stream abstract class."""

from __future__ import annotations

__lazy_modules__ = {
    "collections",
    "copy",
    "datetime",
    "json",
    "pathlib",
    "pyarrow",
    "singer_sdk.batch",
    "singer_sdk.exceptions",
    "singer_sdk.helpers",
    "singer_sdk.helpers._batch",
    "singer_sdk.helpers._catalog",
    "singer_sdk.helpers._compat",
    "singer_sdk.helpers._flattening",
    "singer_sdk.helpers._typing",
    "singer_sdk.helpers._util",
    "singer_sdk.mapper",
    "singer_sdk.singerlib",
    "singer_sdk.singerlib.catalog",
    "singer_sdk.singerlib.types",
    "singer_sdk.streams._state",
    "singer_sdk.tap_base",
    "types",
    "warnings",
}

import abc
import copy
import datetime as dt
import json
import logging
import typing as t
import warnings
from collections import Counter
from functools import cached_property
from os import PathLike
from pathlib import Path
from types import MappingProxyType

import singer_sdk.singerlib as singer
from singer_sdk import metrics
from singer_sdk.batch import Batcher, import_batch_dependency
from singer_sdk.exceptions import (
    AbortedSyncFailedException,
    AbortedSyncPausedException,
    DiscoveryError,
    InvalidReplicationKeyException,
    InvalidStreamSortException,
    MaxRecordsLimitException,
)
from singer_sdk.helpers._batch import BatchConfig, SDKBatchMessage
from singer_sdk.helpers._catalog import pop_deselected_record_properties
from singer_sdk.helpers._compat import (
    SingerSDKDeprecationWarning,
    datetime_fromisoformat,
)
from singer_sdk.helpers._flattening import get_flattening_options
from singer_sdk.helpers._typing import (
    _warn_unmapped_properties,
    conform_record_data_types,
    is_datetime_type,
)
from singer_sdk.helpers._util import utc_now
from singer_sdk.helpers.conform import TypeConformanceLevel
from singer_sdk.mapper import RemoveRecordTransform, SameRecordTransform
from singer_sdk.singerlib.catalog import (
    REPLICATION_FULL_TABLE,
    REPLICATION_INCREMENTAL,
    REPLICATION_LOG_BASED,  # noqa: F401
)
from singer_sdk.streams._state import StreamStateManager

if t.TYPE_CHECKING:
    import pyarrow as pa

    from singer_sdk.helpers import types
    from singer_sdk.helpers._batch import BaseBatchFileEncoding
    from singer_sdk.helpers._compat import Traversable
    from singer_sdk.mapper import StreamMap
    from singer_sdk.singerlib.catalog import StreamMetadata
    from singer_sdk.singerlib.types import KeyProperties
    from singer_sdk.tap_base import Tap


class Stream(abc.ABC):  # noqa: PLR0904
    """Abstract base class for tap streams.

    :ivar context: Stream partition or context dictionary. This is a read-only
        (frozen) dictionary. To modify the context before it is used, override
        the :meth:`~singer_sdk.Stream.preprocess_context` method.

    .. versionadded:: 0.39.0
       The ``context`` attribute.
    """

    STATE_MSG_FREQUENCY = 10000
    """Number of records between state messages."""

    ABORT_AT_RECORD_COUNT: int | None = None
    """
    If set, raise `MaxRecordsLimitException` if the limit is exceeded.
    """

    TYPE_CONFORMANCE_LEVEL = TypeConformanceLevel.RECURSIVE
    """Type conformance level for this stream.

    Field types in the schema are used to convert record field values to the correct
    type.

    Available options are:

    - ``TypeConformanceLevel.NONE``: No conformance is performed.
    - ``TypeConformanceLevel.RECURSIVE``: Conformance is performed recursively through
      all nested levels in the record.
    - ``TypeConformanceLevel.ROOT_ONLY``: Conformance is performed only on the
      root level.
    """

    # Used for nested stream relationships
    parent_stream_type: type[Stream] | None = None
    """Parent stream type for this stream. If this stream is a child stream, this should
    be set to the parent stream class.
    """

    ignore_parent_replication_key: bool = False
    """Set to `True` if the parent stream's replication key are not updated when child
    items are changed.

    This is used to indicate that a child stream should be synced regardless of the
    parent stream's state.
    """

    selected_by_default: bool = True
    """Whether this stream is selected by default in the catalog."""

    def __init__(
        self,
        tap: Tap,
        schema: types.StrPath | dict[str, t.Any] | singer.Schema | None = None,
        name: str | None = None,
    ) -> None:
        """Init tap stream.

        Args:
            tap: Singer Tap this stream belongs to.
            schema: JSON schema for records in this stream.
            name: Name of this stream.

        Raises:
            ValueError: If the stream name is not provided.
            ValueError: If an unsupported schema type is provided.
            FileNotFoundError: If the schema does not exist at the provided filepath.
        """
        if name:
            self.name: str = name
        if not self.name:
            msg = "Missing argument or class variable 'name'."
            raise ValueError(msg)

        self._logger = logging.LoggerAdapter(
            tap.logger.getChild(self.name),
            extra={"stream_name": self.name},
        )
        self.metrics_logger = tap.metrics_logger
        self.tap_name: str = tap.name
        self.context: types.Context | None = None

        self._config: dict = dict(tap.config)
        self._tap = tap
        self._tap_state = tap.state
        self._stream_version: int | None = None

        # Epoch timestamp in milliseconds
        self._initialized_at: int = tap.initialized_at

        self._tap_input_catalog: singer.Catalog | None = None
        self._input_schema: dict | None = None
        self._stream_maps: list[StreamMap] | None = None
        self.forced_replication_method: str | None = None
        self._replication_key: str | None = None
        self._primary_keys: KeyProperties | None = None
        self._state_partitioning_keys: t.Sequence[str] | None = None
        self._schema_filepath: Path | Traversable | None = None
        self._metadata: singer.MetadataMapping | None = None
        self._mask: singer.SelectionMask | None = None
        self._schema: dict | None = None
        self._sync_costs: Counter[str] = Counter()
        self._state_manager: StreamStateManager | None = None
        self._warned_unsupported_start_date = False
        self.child_streams: list[Stream] = []

        if schema:
            if isinstance(schema, (PathLike, str)):
                if not Path(schema).is_file():
                    msg = f"Could not find schema file '{self.schema_filepath}'."
                    raise FileNotFoundError(msg)

                self._schema_filepath = Path(schema)
                warnings.warn(
                    "Passing a schema filepath is deprecated. Please pass a schema "
                    "dictionary or a Singer Schema object instead.",
                    SingerSDKDeprecationWarning,
                    stacklevel=2,
                )
            elif isinstance(schema, dict):
                self._schema = schema
            elif isinstance(schema, singer.Schema):
                self._schema = schema.to_dict()
            else:
                msg = f"Unexpected type {type(schema).__name__} for arg 'schema'."  # type: ignore[unreachable]
                raise ValueError(msg)

        if self.schema_filepath:  # pragma: no cover
            warnings.warn(
                "Passing a schema filepath is deprecated. Use the `StreamSchema` "
                "descriptor with a `SchemaDirectory` source instead.",
                SingerSDKDeprecationWarning,
                stacklevel=2,
            )
            self._schema = json.loads(self.schema_filepath.read_text())

    @property
    def logger(self) -> logging.LoggerAdapter:
        """Stream logger."""
        return self._logger

    @property
    def state_manager(self) -> StreamStateManager:
        """Stream state manager."""
        if self._state_manager is None:
            self._state_manager = StreamStateManager(
                tap_name=self.tap_name,
                stream_name=self.name,
                tap_state=self._tap_state,
                state_partitioning_keys=self.state_partitioning_keys,
                is_sorted=self.is_sorted,
                check_sorted=self.check_sorted,
            )
        return self._state_manager

    def log(
        self,
        message: str,
        *args: t.Any,
        level: int = logging.INFO,
        **kwargs: t.Any,
    ) -> None:
        """Log a message."""
        self._logger.log(level, message, *args, **kwargs)

    @property
    def stream_maps(self) -> list[StreamMap]:
        """A list of one or more map transformations for this stream.

        The 0th item is the primary stream map. List should not be empty.
        """
        if self._stream_maps:
            return self._stream_maps

        if self._tap.mapper is not None:
            self._stream_maps = self._tap.mapper.stream_maps[self.name]
            self.log(
                "Tap has custom mapper. Using %d provided map(s).",
                len(self.stream_maps),
                level=logging.DEBUG,
            )

        # TODO: A tap mapper is always registered so this code is unreachable.
        # Consider removing it.
        # https://github.com/meltano/sdk/blob/c6672eb70002c7430f5db30fba05bb21cf9f0c11/singer_sdk/mapper.py#L768-L778
        else:  # pragma: no cover
            self.log(  # type: ignore[unreachable]
                "No custom mapper provided for '%s'. Using SameRecordTransform.",
                self.name,
                level=logging.DEBUG,
            )
            self._stream_maps = [
                SameRecordTransform(
                    stream_alias=self.name,
                    raw_schema=self.schema,
                    key_properties=self.primary_keys,
                    flattening_options=get_flattening_options(self.config),
                ),
            ]
        return self._stream_maps

    @property
    def is_timestamp_replication_key(self) -> bool:
        """Check is replication key is a timestamp.

        Developers can override to `True` in order to force this value, although this
        should not be required in most use cases since the type can generally be
        accurately detected from the JSON Schema.

        Returns:
            True if the stream uses a timestamp-based replication key.

        Raises:
            InvalidReplicationKeyException: If the schema does not contain the
                replication key.
        """
        if not self.replication_key:
            return False

        schema = self.effective_schema
        type_dict = schema.get("properties", {}).get(self.replication_key)

        if type_dict is None:
            msg = f"Field '{self.replication_key}' is not in schema for stream '{self.name}'"  # noqa: E501
            raise InvalidReplicationKeyException(msg)

        return is_datetime_type(type_dict)

    @cached_property
    def supports_start_date(self) -> bool:
        """Whether ``start_date`` can seed this stream's replication key.

        Returns:
            Whether the stream supports using ``start_date`` as its initial
            replication bookmark.
        """
        return self._supports_start_date()

    def _supports_start_date(self) -> bool:  # noqa: PLR6301
        """Determine whether ``start_date`` can seed this stream's replication key.

        Override this method for streams with custom replication-key formats that
        cannot use ``start_date`` as their initial replication bookmark.

        Returns:
            Whether the stream supports using ``start_date`` as its initial
            replication bookmark.
        """
        return True

    def get_starting_replication_key_value(
        self,
        context: types.Context | None,
    ) -> t.Any | None:  # noqa: ANN401
        """Get starting replication key.

        Will return the value of the stream's replication key when `--state` is passed.
        If no prior state exists, will return `None`.

        Developers should use this method to seed incremental processing for
        non-datetime replication keys. For datetime and date replication keys, use
        :meth:`~singer_sdk.Stream.get_starting_timestamp()`

        Args:
            context: Stream partition or context dictionary.

        Returns:
            Starting replication value.

        .. note::

           This method requires :attr:`~singer_sdk.Stream.replication_key` to be set
           to a non-null value, indicating the stream should be synced incrementally.
        """
        return self.state_manager.get_starting_replication_value(
            context,
            self.replication_method,
        )

    def get_starting_timestamp(
        self,
        context: types.Context | None,
    ) -> dt.datetime | None:
        """Get starting replication timestamp.

        Will return the value of the stream's replication key when `--state` is passed.
        If no state exists, will return `start_date` if set, or `None` if neither
        the stream state nor `start_date` is set.

        Developers should use this method to seed incremental processing for date
        and datetime replication keys. For non-datetime replication keys, use
        :meth:`~singer_sdk.Stream.get_starting_replication_key_value()`

        .. note::

           This method requires :attr:`~singer_sdk.Stream.replication_key` to be set
           to a non-null value, indicating the stream should be synced incrementally.

        Args:
            context: Stream partition or context dictionary.

        Returns:
            `start_date` from config, or state value if using timestamp replication.

        Raises:
            ValueError: If the replication value is not a valid timestamp.
        """
        value = self.get_starting_replication_key_value(context)

        if value is None:
            return None

        if not self.is_timestamp_replication_key:
            msg = f"The replication key {self.replication_key} is not of timestamp type"
            raise ValueError(msg)

        result = datetime_fromisoformat(value)
        return result if result.tzinfo else result.replace(tzinfo=dt.timezone.utc)

    @property
    def selected(self) -> bool:
        """Check if stream is selected.

        Returns:
            True if the stream is selected.
        """
        return self.mask.get((), True)

    @selected.setter
    def selected(self, value: bool | None) -> None:
        """Set stream selection.

        Args:
            value: True if the stream is selected.
        """
        self.metadata.root.selected = value
        self._mask = self.metadata.resolve_selection()

    @t.final
    @property
    def has_selected_descendents(self) -> bool:
        """Check descendents.

        Returns:
            True if any child streams are selected, recursively.
        """
        return any(
            child.selected or child.has_selected_descendents
            for child in self.child_streams or []
        )

    @t.final
    @property
    def descendent_streams(self) -> list[Stream]:
        """List of child streams, added recursively."""
        result: list[Stream] = [*self.child_streams]
        for child in self.child_streams:
            result += child.descendent_streams or []
        return result

    @property
    def effective_schema(self) -> dict:
        """The schema used to prune deselected properties and conform types.

        If an input schema is provided, it will be used instead of the stream's
        schema.

        Override this ONLY if you need to unconditionally apply changes on top of,
        or ignore, the input schema.

        Returns:
            JSON Schema dictionary for this stream.
        """
        return self._input_schema if self._input_schema is not None else self.schema

    def _write_replication_key_signpost(
        self,
        context: types.Context | None,
        value: dt.datetime | str | float | None,
    ) -> None:
        """Write the signpost value, if available.

        Args:
            context: Stream partition or context dictionary.
            value: TODO
        """
        self.state_manager.write_replication_key_signpost(value, context=context)

    def _parse_datetime(self, value: str) -> dt.datetime:  # noqa: PLR6301
        """Parse a datetime string.

        Args:
            value: The datetime string.

        Returns:
            The parsed datetime, timezone-aware preferred.
        """
        result = datetime_fromisoformat(value)

        # Ensure datetime is timezone-aware
        if not result.tzinfo:
            result = result.replace(tzinfo=dt.timezone.utc)

        return result

    def compare_start_date(self, value: str, start_date_value: str) -> str:
        """Compare a bookmark value to a start date and return the most recent value.

        If the replication key is a datetime-formatted string, this method will parse
        the value and compare it to the start date. Otherwise, the bookmark value is
        returned.

        If the tap uses a non-datetime replication key (e.g. an UNIX timestamp), the
        developer is encouraged to override this method to provide custom logic for
        comparing the bookmark value to the start date.

        Args:
            value: The replication key value.
            start_date_value: The start date value from the config.

        Returns:
            The most recent value between the bookmark and start date.
        """
        if self.is_timestamp_replication_key:
            return max(value, start_date_value, key=self._parse_datetime)

        return value

    def _write_starting_replication_value(self, context: types.Context | None) -> None:
        """Write the starting replication value, if available.

        Args:
            context: Stream partition or context dictionary.
        """
        config = dict(self.config)
        if "start_date" in config and not self.supports_start_date:
            if not self._warned_unsupported_start_date:
                self.logger.warning(
                    "`start_date` for stream '%s' is not supported",
                    self.name,
                )
                self._warned_unsupported_start_date = True
            config.pop("start_date")

        self.state_manager.write_starting_replication_value(
            context=context,
            replication_method=self.replication_method,
            replication_key=self.replication_key,
            config=config,
            compare_start_date_fn=self.compare_start_date,
        )

    def get_replication_key_signpost(
        self,
        context: types.Context | None = None,  # noqa: ARG002
    ) -> dt.datetime | t.Any | None:  # noqa: ANN401
        """Get the replication signpost.

        For timestamp-based replication keys, this defaults to `utc_now()`. For
        non-timestamp replication keys, default to `None`. For consistency in subsequent
        calls, the value will be frozen (cached) at its initially called state, per
        partition argument if applicable.

        Developers may optionally override this method in advanced use cases such
        as unsorted incremental streams or complex hierarchical stream scenarios.
        For more info: :doc:`/implementation/state`

        Args:
            context: Stream partition or context dictionary.

        Returns:
            Max allowable bookmark value for this stream's replication key.
        """
        return (
            dt.datetime.fromtimestamp(
                self._initialized_at / 1000.0,
                tz=dt.timezone.utc,
            )
            if self.is_timestamp_replication_key
            else None
        )

    @property
    def schema_filepath(self) -> Path | Traversable | None:
        """Path to a schema file for the stream or `None` if n/a."""
        return self._schema_filepath

    @property
    def schema(self) -> dict:
        """JSON Schema dictionary for this stream.

        Raises:
            DiscoveryError: If the schema was not provided.
        """
        if self._schema is None:
            msg = f"The schema for stream '{self.name}' was not provided"
            raise DiscoveryError(msg)
        return self._schema

    @property
    def primary_keys(self) -> KeyProperties:
        """Primary keys."""
        return self._primary_keys or []

    @primary_keys.setter
    def primary_keys(self, new_value: KeyProperties) -> None:
        """Set primary key(s) for the stream.

        Args:
            new_value: A list or tuple of primary key(s) for the stream.
        """
        self._primary_keys = new_value

    @property
    def state_partitioning_keys(self) -> t.Sequence[str] | None:
        """State partition keys.

        If not set, a default partitioning will be inherited from the stream's context.
        If an empty list or tuple is set, state will be held in one bookmark per stream.
        """
        return self._state_partitioning_keys

    @state_partitioning_keys.setter
    def state_partitioning_keys(self, new_value: t.Sequence[str] | None) -> None:
        """Set partition keys for the stream state bookmarks.

        If not set, a default partitioning will be inherited from the stream's context.
        If an empty list or tuple is set, state will be held in one bookmark per stream.

        Args:
            new_value: the new list of keys
        """
        self._state_partitioning_keys = new_value

    @property
    def replication_key(self) -> str | None:
        """Stream replication key."""
        return self._replication_key or None

    @replication_key.setter
    def replication_key(self, new_value: str | None) -> None:
        """Set replication key for the stream.

        Args:
            new_value: TODO
        """
        self._replication_key = new_value

    @property
    def is_sorted(self) -> bool:
        """Expect stream to be sorted.

        When `True`, incremental streams will attempt to resume if unexpectedly
        interrupted.

        Returns:
            `True` if stream is sorted. Defaults to `False`.
        """
        return False

    @property
    def check_sorted(self) -> bool:
        """Check if stream is sorted.

        This setting enables additional checks which may trigger
        `InvalidStreamSortException` if records are found which are unsorted.

        Returns:
            `True` if sorting is checked. Defaults to `True`.
        """
        return True

    @property
    def metadata(self) -> singer.MetadataMapping:
        """A mapping from property breadcrumbs to metadata objects.

        Metadata attributes (`inclusion`, `selected`, etc.) are part of the Singer spec.

        Metadata from an input catalog will override standard metadata.

        """
        if self._metadata is not None:
            return self._metadata

        if self._tap_input_catalog:
            catalog_entry = self._tap_input_catalog.get_stream(self.tap_stream_id)
            if catalog_entry:
                self._metadata = catalog_entry.metadata
                return self._metadata

        self._metadata = singer.MetadataMapping.get_standard_metadata(
            schema=self.schema,
            replication_method=self.forced_replication_method,
            key_properties=self.primary_keys or [],
            valid_replication_keys=(
                [self.replication_key] if self.replication_key else None
            ),
            schema_name=None,
            selected_by_default=self.selected_by_default,
        )

        # If there's no input catalog, select all streams
        self._metadata.root.selected = (
            self._tap_input_catalog is None and self.selected_by_default
        )

        return self._metadata

    @property
    def _singer_catalog_entry(self) -> singer.CatalogEntry:
        """Catalog entry as specified by the Singer catalog spec."""
        return singer.CatalogEntry(
            tap_stream_id=self.tap_stream_id,
            stream=self.name,
            schema=singer.Schema.from_dict(self.schema),
            metadata=self.metadata,
            key_properties=self.primary_keys or [],
            replication_key=self.replication_key,
            replication_method=self.replication_method,
            is_view=None,
            database=None,
            table=None,
            row_count=None,
            stream_alias=None,
        )

    @property
    def _singer_catalog(self) -> singer.Catalog:
        """TODO.

        Returns:
            TODO
        """
        return singer.Catalog([(self.tap_stream_id, self._singer_catalog_entry)])

    @property
    def config(self) -> t.Mapping[str, t.Any]:
        """Stream configuration dictionary."""
        return MappingProxyType(self._config)

    @property
    def tap_stream_id(self) -> str:
        """A unique stream ID.

        Default implementations will return `self.name` but this behavior may be
        overridden if required by the developer.
        """
        return self.name

    @property
    def replication_method(self) -> str:
        """The stream replication method."""
        if self.forced_replication_method:
            return str(self.forced_replication_method)
        if self.replication_key:
            return REPLICATION_INCREMENTAL
        return REPLICATION_FULL_TABLE

    @property
    def emit_activate_version_messages(self) -> bool:
        """Whether to emit `ACTIVATE_VERSION` messages."""
        return self.config.get("emit_activate_version_messages", False)  # type: ignore[no-any-return]

    # State properties:

    @property
    def tap_state(self) -> types.TapState:
        """A writeable state dict for the entire tap.

        Note: This dictionary is shared (and writable) across all streams.

        This method is internal to the SDK and should not need to be overridden.
        Developers may access this property but this is not recommended except in
        advanced use cases. Instead, developers should access the latest stream
        replication key values using :meth:`~singer_sdk.Stream.get_starting_timestamp()`
        for timestamp keys, or
        :meth:`~singer_sdk.Stream.get_starting_replication_key_value()` for
        non-timestamp keys.
        """
        return self._tap_state

    def get_context_state(self, context: types.Context | None) -> dict:
        """Return a writable state dict for the given context.

        Gives a partitioned context state if applicable; else returns stream state.
        A blank state will be created in none exists.

        This method is internal to the SDK and should not need to be overridden.
        Developers may access this property but this is not recommended except in
        advanced use cases. Instead, developers should access the latest stream
        replication key values using
        :meth:`~singer_sdk.Stream.get_starting_timestamp()` for timestamp keys, or
        :meth:`~singer_sdk.Stream.get_starting_replication_key_value()` for
        non-timestamp keys.

        Partition level may be overridden by
        :attr:`~singer_sdk.Stream.state_partitioning_keys` if set.

        Args:
            context: Stream partition or context dictionary.

        Returns:
            A partitioned context state if applicable; else returns stream state.
            A blank state will be created in none exists.
        """
        return self.state_manager.get_context_state(context)

    @property
    def stream_state(self) -> dict:
        """Writable state dictionary for this stream.

        This method is internal to the SDK and should not need to be overridden.
        Developers may access this property but this is not recommended except in
        advanced use cases. Instead, developers should access the latest stream
        replication key values using :meth:`~singer_sdk.Stream.get_starting_timestamp()`
        for timestamp keys, or
        :meth:`~singer_sdk.Stream.get_starting_replication_key_value()` for
        non-timestamp keys.

        A blank state entry will be created if one doesn't already exist.
        """
        return self.state_manager.stream_state

    # Partitions

    @property
    def partitions(self) -> list[dict] | None:
        """A list of partition key dicts (if applicable), otherwise `None`.

        Developers may override this property to provide a default partitions list.

        By default, this method returns a list of any partitions which are already
        defined in state, otherwise None.
        """
        result: list[dict] = [
            partition_state["context"]
            for partition_state in (self.state_manager.get_state_partitions() or [])
        ]
        return result or None

    # Private bookmarking methods

    def _increment_stream_state(
        self,
        latest_record: types.Record,
        *,
        context: types.Context | None = None,
    ) -> None:
        """Update state of stream or partition with data from the provided record.

        Raises `InvalidStreamSortException` is `self.is_sorted = True` and unsorted data
        is detected.

        Note: The default implementation does not advance any bookmarks unless
        `self.replication_method == 'INCREMENTAL'.

        Args:
            latest_record: TODO
            context: Stream partition or context dictionary.

        Raises:
            ValueError: TODO
        """
        # Advance state bookmark values if applicable
        if latest_record and self.replication_method == REPLICATION_INCREMENTAL:
            if not self.replication_key:
                msg = (
                    f"Could not detect replication key for '{self.name}' "
                    f"stream(replication method={self.replication_method})"
                )
                raise ValueError(msg)

            self.state_manager.increment_state(
                latest_record,
                context=context,
                replication_key=self.replication_key,
            )

    # Private message authoring methods:

    def _write_state_message(self) -> None:
        """Write out a STATE message with the latest state."""
        if not self.state_manager.is_flushed:
            # Ensure stream state entry exists before writing
            _ = self.stream_state
            self._tap.state_writer.write_state(self.tap_state)
            self.state_manager.is_flushed = True

    def _write_activate_version_message(self, full_table_version: int) -> None:
        """Write out an ACTIVATE_VERSION message."""
        for stream_map in self.stream_maps:
            if isinstance(stream_map, RemoveRecordTransform):
                continue

            self._tap.write_message(
                singer.ActivateVersionMessage(
                    stream=stream_map.stream_alias,
                    version=full_table_version,
                )
            )

    def _generate_schema_messages(
        self,
    ) -> t.Generator[singer.SchemaMessage, None, None]:
        """Generate schema messages from stream maps.

        Yields:
            Schema message objects.
        """
        bookmark_keys = [self.replication_key] if self.replication_key else None
        for stream_map in self.stream_maps:
            if isinstance(stream_map, RemoveRecordTransform):
                # Don't emit schema if the stream's records are all ignored.
                continue

            yield singer.SchemaMessage(
                stream_map.stream_alias,
                stream_map.transformed_schema,
                stream_map.transformed_key_properties,
                bookmark_keys,
            )

    def _write_schema_message(self) -> None:
        """Write out a SCHEMA message with the stream schema."""
        for schema_message in self._generate_schema_messages():
            self._tap.write_message(schema_message)

    @property
    def mask(self) -> singer.SelectionMask:
        """A boolean mask for stream and property selection.

        A mapping of breadcrumbs to boolean values, representing stream and field
        selection.
        """
        if self._mask is None:
            self._mask = self.metadata.resolve_selection()
        return self._mask

    def _generate_record_messages(
        self,
        record: types.Record,
    ) -> t.Generator[singer.RecordMessage, None, None]:
        """Write out a RECORD message.

        Args:
            record: A single stream record.

        Yields:
            Record message objects.
        """
        schema = self.effective_schema
        pop_deselected_record_properties(record, self.schema, self.mask)
        record = conform_record_data_types(
            stream_name=self.name,
            record=record,
            schema=schema,
            level=self.TYPE_CONFORMANCE_LEVEL,
            logger=self.logger,
        )
        time_extracted = utc_now()
        for stream_map in self.stream_maps:
            mapped_record = stream_map.transform(record)
            # Emit record if not filtered
            if mapped_record is not None:
                yield singer.RecordMessage(
                    stream=stream_map.stream_alias,
                    record=mapped_record,
                    version=self._stream_version,
                    time_extracted=time_extracted,
                )

    def _generate_batch_messages(
        self,
        encoding: BaseBatchFileEncoding,
        manifest: list[str],
    ) -> t.Generator[SDKBatchMessage, None, None]:
        """Write out a BATCH message.

        Args:
            encoding: The encoding to use for the batch.
            manifest: A list of filenames for the batch.

        Yields:
            Batch message objects.
        """
        for stream_map in self.stream_maps:
            yield SDKBatchMessage(
                stream=stream_map.stream_alias,
                encoding=encoding,
                manifest=manifest,
            )

    def _write_record_message(self, record: types.Record) -> None:
        """Write out a RECORD message.

        Args:
            record: A single stream record.
        """
        for record_message in self._generate_record_messages(record):
            self._tap.write_message(record_message)

        self.state_manager.is_flushed = False

    def _write_batch_message(
        self,
        encoding: BaseBatchFileEncoding,
        manifest: list[str],
    ) -> None:
        """Write out a BATCH message.

        Args:
            encoding: The encoding to use for the batch.
            manifest: A list of filenames for the batch.
        """
        for batch_message in self._generate_batch_messages(encoding, manifest):
            self._tap.write_message(batch_message)

        self.state_manager.is_flushed = False

    def _log_metric(self, point: metrics.Point) -> None:
        """Log a single measurement.

        Args:
            point: A single measurement value.
        """
        metrics.log(self.metrics_logger, point=point)

    def log_sync_costs(self) -> None:
        """Log a summary of Sync costs.

        The costs are calculated via `calculate_sync_cost`.
        This method can be overridden to log results in a custom
        format. It is only called once at the end of the life of
        the stream.
        """
        if len(self._sync_costs) > 0:
            self.log(
                f"Total Sync costs for stream {self.name}: {dict(self._sync_costs)}"
            )

    def get_record_counter(
        self,
        *,
        endpoint: str | None = None,
        log_interval: float = metrics.DEFAULT_LOG_INTERVAL,
    ) -> metrics.Counter:
        """Get a counter for counting records retrieved from the source.

        This method can be overridden to customize the record counter, for example
        to add custom tags or modify the logging behavior.

        Args:
            endpoint: The endpoint name to include in metrics.
            log_interval: The interval at which to log the count.

        Returns:
            A counter for counting records.

        .. versionadded:: 0.51.0
        """
        return metrics.record_counter(
            self.name,
            endpoint=endpoint,
            log_interval=log_interval,
        )

    def get_batch_counter(self) -> metrics.Counter:
        """Get a counter for counting batches sent to the target.

        This method can be overridden to customize the batch counter, for example
        to add custom tags or modify the logging behavior.

        Returns:
            A counter for counting batches.

        .. versionadded:: 0.51.0
        """
        return metrics.batch_counter(self.name)

    def get_sync_timer(self) -> metrics.Timer:
        """Get a timer for timing the sync of this stream.

        This method can be overridden to customize the sync timer, for example
        to add custom tags or modify the logging behavior.

        Returns:
            A timer for timing the sync of this stream.

        .. versionadded:: 0.51.0
        """
        return metrics.sync_timer(self.name)

    def _check_max_record_limit(self, current_record_index: int) -> None:
        """Raise an exception if dry run record limit exceeded.

        Raised if we find dry run record limit exceeded,
        aka `current_record_index > self.ABORT_AT_RECORD_COUNT - 1`.

        Args:
            current_record_index: The zero-based index of the current record.
        """
        if (
            self.ABORT_AT_RECORD_COUNT is not None
            and current_record_index > self.ABORT_AT_RECORD_COUNT - 1
        ):
            self._abort_sync(
                abort_reason=MaxRecordsLimitException(
                    "Stream prematurely aborted due to the stream's max dry run "
                    f"record limit ({self.ABORT_AT_RECORD_COUNT}) being reached.",
                ),
            )

    def _abort_sync(self, abort_reason: Exception) -> None:
        """Handle a sync operation being aborted.

        This method will attempt to close out the sync operation as gracefully as
        possible - for instance, if a max runtime or record count is reached. This can
        also be called for `SIGTERM` and KeyboardInterrupt events.

        If a state message is pending, we will attempt to write it to STDOUT before
        shutting down.

        If the stream can reach a valid resumable state, then we will raise
        `AbortedSyncPausedException`. Otherwise, `AbortedSyncFailedException` will be
        raised.

        Args:
            abort_reason: The exception that triggered the sync to be aborted.

        Raises:
            AbortedSyncFailedException: Raised if sync could not reach a valid state.
            AbortedSyncPausedException: Raised if sync was able to be transitioned into
                a valid state without data loss or corruption.
        """
        self._write_state_message()  # Write out state message if pending.

        if self.replication_method == REPLICATION_FULL_TABLE:
            msg = "Sync operation aborted for stream in 'FULL_TABLE' replication mode."
            raise AbortedSyncFailedException(msg) from abort_reason

        if self.state_manager.is_state_non_resumable():
            msg = "Sync operation aborted and state is not in a resumable state."
            raise AbortedSyncFailedException(msg) from abort_reason

        # Else, the sync operation can be assumed to be in a valid resumable state.
        raise AbortedSyncPausedException from abort_reason

    # Handle interim stream state
    def _finalize_state(self, state: dict | None = None) -> None:
        """Reset progress markers and state flushed flag to ensure state is written.

        Args:
            state: State object to promote progress markers with.
        """
        self.state_manager.finalize_state(state)

    def finalize_state_progress_markers(self, state: dict | None = None) -> None:
        """Reset progress markers and emit state message if necessary.

        This method is internal to the SDK and should not need to be overridden.

        Args:
            state: State object to promote progress markers with.
        """
        if state is None or state == {}:
            for child_stream in self.child_streams or []:
                if child_stream.selected:
                    child_stream.finalize_state_progress_markers()

            if not self.selected:
                return

            self.state_manager.finalize_progress_markers(
                state=state,
                partitions=self.partitions,
            )
        else:
            self._finalize_state(state)

        self._write_state_message()

    # Private sync methods:

    def _process_record(
        self,
        record: types.Record,
        child_context: types.Context | None = None,
        partition_context: types.Context | None = None,
    ) -> None:
        """Process a record.

        Args:
            record: The record to process.
            child_context: The child context.
            partition_context: The partition context.
        """
        partition_context = partition_context or {}
        for key, val in partition_context.items():
            # Add state context to records if not already present
            record.setdefault(key, val)

        for context in self.generate_child_contexts(
            record=record,
            context=child_context,
        ):
            # Sync children, except when primary mapper filters out the record
            if self.stream_maps[0].get_filter_result(record):
                self._sync_children(copy.copy(context))

    def _sync_records(  # noqa: C901
        self,
        context: types.Context | None = None,
        *,
        write_messages: bool = True,
    ) -> t.Generator[dict, t.Any, t.Any]:
        """Sync records, emitting RECORD and STATE messages.

        Args:
            context: Stream partition or context dictionary.
            write_messages: Whether to write Singer messages to stdout.

        Yields:
            Each record from the source.

        Raises:
            InvalidStreamSortException: Raised if sorting errors are found while
                syncing the records.
        """
        # Type definitions
        context_element: types.Context | None
        record: types.Record | None
        context_list: list[types.Context] | list[dict] | None

        # Initialize metrics
        record_counter = self.get_record_counter()
        timer = self.get_sync_timer()

        record_index = 0
        context_list = [context] if context is not None else self.partitions
        selected = self.selected

        with record_counter, timer:
            for context_element in context_list or [{}]:
                record_counter.with_context(context_element)
                timer.with_context(context_element)

                current_context = context_element or None
                state_partition_context = self._get_state_partition_context(
                    current_context,
                )
                self._write_starting_replication_value(current_context)

                child_context: types.Context | None = (
                    None if current_context is None else copy.copy(current_context)
                )

                for idx, record_result in enumerate(self.get_records(current_context)):
                    self._check_max_record_limit(current_record_index=record_index)

                    if isinstance(record_result, tuple):  # pragma: no cover
                        # Tuple items should be the record and the child context
                        warnings.warn(
                            "Yielding a tuple of (record, child_context) is "
                            "deprecated and will be removed in version 0.49 "
                            "at the earliest. "
                            "Please yield a single item instead.",
                            SingerSDKDeprecationWarning,
                            stacklevel=2,
                        )
                        record, child_context = record_result
                    else:
                        record = record_result

                    record = self.post_process(record, current_context)
                    if record is None:
                        continue

                    try:
                        self._process_record(
                            record,
                            child_context=child_context,
                            partition_context=state_partition_context,
                        )
                    except InvalidStreamSortException as ex:  # pragma: no cover
                        self.state_manager.log_sort_error(
                            ex=ex,
                            record_count=record_index + 1,
                            partition_record_count=idx + 1,
                            current_context=current_context,
                        )
                        raise

                    if selected:
                        if write_messages:
                            self._write_record_message(record)

                        self._increment_stream_state(record, context=current_context)
                        if (
                            record_index + 1
                        ) % self.STATE_MSG_FREQUENCY == 0 and write_messages:
                            self._write_state_message()

                        record_counter.increment()
                        yield record

                    record_index += 1

                if (
                    current_context == state_partition_context
                    and self.replication_method != REPLICATION_FULL_TABLE
                ):
                    # Finalize per-partition state only if 1:1 with context.
                    # FULL_TABLE streams never write bookmarks, so skip creating
                    # an empty state entry for the partition.
                    state = self.get_context_state(current_context)
                    self._finalize_state(state)

        if not context:
            # Finalize total stream only if we have the full context.
            # Otherwise will be finalized by tap at end of sync.
            self._finalize_state(self.stream_state)

        if write_messages:
            # Write final state message if we haven't already
            self._write_state_message()

    def _sync_batches(
        self,
        batch_config: BatchConfig,
        context: types.Context | None = None,
    ) -> None:
        """Sync batches, emitting BATCH messages.

        Args:
            batch_config: The batch configuration.
            context: Stream partition or context dictionary.
        """
        with self.get_batch_counter() as counter:
            for encoding, manifest in self.get_batches(batch_config, context):
                counter.increment()
                self._write_batch_message(encoding=encoding, manifest=manifest)
                self._write_state_message()

    # Public methods ("final", not recommended to be overridden)

    @t.final
    def sync(self, context: types.Context | None = None) -> None:
        """Sync this stream.

        This method is internal to the SDK and should not need to be overridden.

        Args:
            context: Stream partition or context dictionary.
        """
        # Preprocess context before it's frozen
        context = self.preprocess_context(context) if context else None

        log_msg = "Beginning sync of '%s' in %s mode"
        log_args: list[t.Any] = [self.name, self.replication_method.lower()]
        if context:
            log_msg += " with context keys: %s"
            log_args.append(tuple(sorted(context.keys())))

        self.log(log_msg, *log_args)

        self.context = MappingProxyType(context) if context else None

        # Use a replication signpost, if available
        if signpost := self.get_replication_key_signpost(context):
            self._write_replication_key_signpost(context, signpost)

        # Send a SCHEMA message to the downstream target:
        if self.selected:
            self._write_schema_message()

        if (
            self.selected
            and self.replication_method == REPLICATION_FULL_TABLE
            and self.emit_activate_version_messages
        ):
            self._stream_version = self._initialized_at // 1000
            self._write_activate_version_message(self._stream_version)

        try:
            batch_config = self.get_batch_config(self.config)
            if batch_config:
                self._sync_batches(batch_config, context=context)
            else:
                # Sync the records themselves:
                for _ in self._sync_records(context=context):
                    pass
        except Exception:
            self.log(
                "An unhandled error occurred while syncing '%s'",
                self.name,
                level=logging.ERROR,
            )
            raise

    def _sync_children(self, child_context: types.Context | None) -> None:
        if child_context is None:
            self.log(
                "Context for child streams of '%s' is null, "
                "skipping sync of any child streams",
                self.name,
                level=logging.WARNING,
            )
            return

        for child_stream in self.child_streams:
            if child_stream.selected or child_stream.has_selected_descendents:
                try:
                    child_stream.sync(context=child_context)
                except (AbortedSyncFailedException, AbortedSyncPausedException):
                    # Child stream was interrupted, continue with remaining children
                    continue

    # Overridable Methods

    def apply_catalog(self, catalog: singer.Catalog) -> None:
        """Apply a catalog dict, updating any settings overridden within the catalog.

        Developers may override this method in order to introduce advanced catalog
        parsing, or to explicitly fail on advanced catalog customizations which
        are not supported by the tap.

        Args:
            catalog: Catalog object passed to the tap. Defines schema, primary and
                replication keys, as well as selection metadata.
        """
        self._tap_input_catalog = catalog

        if entry := catalog.get_stream(self.name):
            stream_metadata: StreamMetadata | None
            if stream_metadata := entry.metadata.get(()):  # type: ignore[assignment]  # ty:ignore[invalid-assignment]
                table_key_properties = stream_metadata.table_key_properties
                table_replication_key = stream_metadata.replication_key
                table_replication_method = stream_metadata.forced_replication_method
            else:
                table_key_properties = None
                table_replication_key = None
                table_replication_method = None

            self.primary_keys = entry.key_properties or table_key_properties or ()
            self.replication_key = entry.replication_key or table_replication_key

            replication_method = entry.replication_method or table_replication_method
            if replication_method:
                self.forced_replication_method = replication_method

            self._input_schema = entry.schema.to_dict()

    def _get_state_partition_context(
        self,
        context: types.Context | None,
    ) -> types.Context | None:
        """Override state handling if Stream.state_partitioning_keys is specified.

        Args:
            context: Stream partition or context dictionary.

        Returns:
            TODO
        """
        return self.state_manager.get_state_partition_context(context)

    def get_child_context(
        self,
        record: types.Record,
        context: types.Context | None,
    ) -> types.Context | None:
        """Return a child context object from the record and optional provided context.

        By default, will return context if provided and otherwise the record dict.

        Developers may override this behavior to send specific information to child
        streams for context.

        Return ``None`` if no child streams should be synced, for example if the
        parent record was deleted and the child records can no longer be synced.

        Args:
            record: Individual record in the stream.
            context: Stream partition or context dictionary.

        Returns:
            A dictionary with context values for a child stream, or None if no child
            streams should be synced.

        Raises:
            NotImplementedError: If the stream has children but this method is not
                overridden.
        """
        if context is None:
            for child_stream in self.child_streams:
                if child_stream.state_partitioning_keys is None:
                    parent_type = type(self).__name__
                    child_type = type(child_stream).__name__
                    msg = (
                        "No child context behavior was defined between parent stream "
                        f"'{self.name}' and child stream '{child_stream.name}'. "
                        f"The parent stream must define "
                        f"`{parent_type}.get_child_context()` and/or the child stream "
                        f"must define `{child_type}.state_partitioning_keys`."
                    )
                    raise NotImplementedError(msg)

        return context or record

    def generate_child_contexts(
        self,
        record: types.Record,
        context: types.Context | None,
    ) -> t.Iterable[types.Context | None]:
        """Generate child contexts.

        Args:
            record: Individual record in the stream.
            context: Stream partition or context dictionary.

        Yields:
            A child context for each child stream.
        """
        yield self.get_child_context(record=record, context=context)

    # Abstract Methods

    @abc.abstractmethod
    def get_records(
        self,
        context: types.Context | None,
    ) -> t.Iterable[types.Record | tuple[dict, dict | None]]:
        """Abstract record generator function. Must be overridden by the child class.

        Each record emitted should be a dictionary of property names to their values.
        Returns either a record dict or a tuple: (record_dict, child_context)

        A method which should retrieve data from the source and return records
        incrementally using the python `yield` operator.

        Only custom stream types need to define this method. REST and GraphQL streams
        should instead use the class-specific methods for REST or GraphQL, respectively.

        This method takes an optional `context` argument, which can be safely ignored
        unless the stream is a child stream or requires partitioning.
        More info: :doc:`/partitioning`.

        Parent streams can optionally return a tuple, in which
        case the second item in the tuple being a `child_context` dictionary for the
        stream's `context`.

        If the child context object in the tuple is ``None``, the child streams will
        be skipped. This is useful for cases where the parent record was deleted and
        the child records can no longer be synced.

        More info: :doc:`/parent_streams`

        .. versionchanged:: 0.47.0
           Deprecated support for returning a tuple of (record, child_context).

        Args:
            context: Stream partition or context dictionary.
        """

    def get_batch_config(self, config: t.Mapping) -> BatchConfig | None:
        """Return the batch config for this stream.

        Args:
            config: Tap configuration dictionary.

        Returns:
            Batch config for this stream.
        """
        raw = config.get("batch_config")
        if not raw:
            return None

        if not raw.get("encoding"):
            # Settings managers may send a partial `batch_config` (e.g. only default
            # values for `storage` or `batch_size`) to users who never enabled BATCH.
            self.logger.warning(
                "Ignoring `batch_config` because it has no `encoding`. "
                "Set `batch_config.encoding.format` to emit BATCH messages.",
            )
            return None

        return BatchConfig.from_dict(raw)

    def get_batches(
        self,
        batch_config: BatchConfig,
        context: types.Context | None = None,
    ) -> t.Iterable[tuple[BaseBatchFileEncoding, list[str]]]:
        """Batch generator function.

        Developers are encouraged to override this method to customize batching
        behavior for databases, bulk APIs, etc.

        Args:
            batch_config: Batch config for this stream.
            context: Stream partition or context dictionary.

        Yields:
            A tuple of (encoding, manifest) for each batch.
        """
        # Only get_records() can produce child contexts, and a deselected stream is
        # only synced to drive its selected children, so both use the record path.
        # Tap.sync_all() skips streams that are neither selected nor have selected
        # descendants, so the child check alone covers deselected streams there.
        # `self.selected` states the intent, and still guards a deselected stream
        # when sync() is called directly.
        if (
            batch_config.encoding.format == "arrow"
            and self.selected
            and not self.child_streams
        ):
            # Iterate partitions the same way _sync_records() does
            context_list = [context] if context is not None else self.partitions
            rows_written = 0  # Counted across partitions, like _sync_records()
            for index, context_element in enumerate(context_list or [{}]):
                current_context = context_element or None
                # Lets get_record_batches() call get_starting_replication_key_value()
                self._write_starting_replication_value(current_context)
                tables = self.get_record_batches(current_context)
                if tables is None and index == 0:
                    break  # The stream doesn't produce Arrow data
                for encoding, manifest, rows in self._get_arrow_batches(
                    tables or (),
                    batch_config,
                    current_context,
                    rows_written=rows_written,
                ):
                    rows_written += rows
                    yield encoding, manifest
            else:
                return

        batcher = Batcher(
            tap_name=self.tap_name,
            stream_name=self.name,
            batch_config=batch_config,
        )
        records = self._sync_records(context, write_messages=False)
        for manifest in batcher.get_batches(records=records):
            yield batch_config.encoding, manifest

    def get_record_batches(  # noqa: PLR6301
        self,
        context: types.Context | None,  # noqa: ARG002
    ) -> t.Iterable[pa.Table | pa.RecordBatch] | None:
        """Return the stream's data as native Arrow tables or record batches.

        Override this method when the source can produce Arrow data directly, e.g.
        with an ADBC driver, ``fetch_arrow_batches()`` or ``pymongoarrow``. When the
        ``arrow`` batch encoding is configured, the SDK then writes these tables to
        Arrow IPC batch files of ``batch_size`` rows without converting each row to
        a Python dictionary. The SDK:

        - re-slices the tables to the configured ``batch_size``,
        - drops columns for deselected top-level properties,
        - advances the replication key bookmark from each batch file's data, and
          emits a STATE message once the file is written.

        The tables must contain one column per schema property, already conformed
        to the stream schema, and rows must be ordered by the replication key if
        :attr:`is_sorted` is ``True``. Unlike RECORD mode, the SDK only checks that
        order between batch files, not between the rows inside one, so the source
        query must guarantee it. Stream maps and :meth:`post_process` are not
        applied.

        Streams with child streams, and deselected streams synced only for their
        children, are batched from :meth:`get_records` instead, since only records
        can produce child contexts.

        For a partitioned stream, this is called once per partition, like
        :meth:`get_records`, and each partition's bookmark advances separately.
        Return ``None`` for every partition to batch from :meth:`get_records`. If
        the first partition returns Arrow data, a later partition that returns
        ``None`` is treated as having no rows.

        Args:
            context: Stream partition or context dictionary.

        Returns:
            An iterable of Arrow tables or record batches, or ``None`` (the
            default) to batch the records from :meth:`get_records` instead.

        .. versionadded:: 0.55.0
        """
        return None

    def _get_arrow_batches(
        self,
        tables: t.Iterable[pa.Table | pa.RecordBatch],
        batch_config: BatchConfig,
        context: types.Context | None,
        *,
        rows_written: int,
    ) -> t.Iterator[tuple[BaseBatchFileEncoding, list[str], int]]:
        """Write native Arrow data to batch files, advancing state after each one.

        Args:
            tables: Arrow tables or record batches from :meth:`get_record_batches`.
            batch_config: Batch config for this stream.
            context: Stream partition or context dictionary.
            rows_written: Rows already written by this sync, for the record limit.

        Yields:
            A tuple of (encoding, manifest, number of rows) for each batch.
        """
        pc = import_batch_dependency(
            "pyarrow.compute",
            feature="Writing Arrow batch files",
            install="pyarrow",
        )

        from singer_sdk.contrib.batch_encoder_arrow import (  # noqa: PLC0415
            ArrowBatcher,
            rechunk_tables,
        )

        batcher = ArrowBatcher(
            tap_name=self.tap_name,
            stream_name=self.name,
            batch_config=batch_config,
        )
        properties = self.schema.get("properties", {})
        # Same rule as conform_record_data_types() in RECORD mode
        keep_undeclared = self.TYPE_CONFORMANCE_LEVEL == TypeConformanceLevel.NONE or (
            bool(self.schema.get("additionalProperties"))
        )

        with self.get_record_counter() as record_counter:
            record_counter.with_context(context)
            for table in rechunk_tables(tables, batch_config.batch_size):
                # Abort before writing past the limit, like _sync_records()
                self._check_max_record_limit(current_record_index=rows_written)
                limit = self.ABORT_AT_RECORD_COUNT
                truncated = False
                if limit is not None and rows_written + table.num_rows > limit:
                    # Before the bookmark, so it never covers rows left unwritten
                    table = table.slice(0, limit - rows_written)  # noqa: PLW2901
                    truncated = True

                if self.replication_key in table.column_names:
                    # The max, not the last value: the state manager treats streams
                    # with custom state partitioning as unsorted, and max skips nulls
                    latest = pc.max(table[self.replication_key])
                    latest_record = {self.replication_key: latest.as_py()}
                else:
                    latest_record = {}

                undeclared = [n for n in table.column_names if n not in properties]
                if undeclared and not keep_undeclared:
                    _warn_unmapped_properties(self.name, tuple(undeclared), self.logger)
                columns = [
                    name
                    for name in table.column_names
                    if self.mask["properties", name]
                    and (name in properties or keep_undeclared)
                ]
                if len(columns) < table.num_columns:
                    table = table.select(columns)  # noqa: PLW2901

                manifest = batcher.write_table(table)
                record_counter.increment(table.num_rows)
                # Only advance the bookmark once the batch file is written
                self._increment_stream_state(latest_record, context=context)
                yield batch_config.encoding, manifest, table.num_rows

                rows_written += table.num_rows
                if truncated:  # Rows past the limit were dropped, so abort now
                    self._check_max_record_limit(current_record_index=rows_written)

    def preprocess_context(  # noqa: PLR6301
        self,
        context: types.Context,
    ) -> types.Context:
        """Preprocess the context dictionary before it is used during sync operations.

        This method provides an opportunity to clean, transform, or reduce the context
        dictionary before it is frozen and used throughout the stream's sync lifecycle.
        Common use cases include:

        - Removing large data payloads from parent streams that are not needed
        - Extracting only the necessary keys from parent context
        - Transforming context values to a more convenient format
        - Validating or sanitizing context values

        This is the **only** appropriate place to modify the context dictionary. Once
        this method returns, the context will be frozen (immutable) for the remainder
        of the sync operation.

        .. important::
           The context object must not contain sensitive information such as API keys
           or secrets, as it is sent to the target, stored in the state file, and
           logged to the console.

        Args:
            context: Stream partition or context dictionary from the parent stream.

        Returns:
            The preprocessed context dictionary.

        .. versionadded:: 0.52.0
        """
        return context

    def post_process(  # noqa: PLR6301
        self,
        row: types.Record,
        context: types.Context | None = None,  # noqa: ARG002
    ) -> types.Record | None:
        """Process individual records after extraction from the source.

        This method provides an opportunity to clean, transform, or validate records
        before they are emitted. Common use cases include:

        - Cleaning or normalizing field values
        - Renaming fields to match expected schema
        - Adding computed or derived fields
        - Filtering out invalid or unwanted records

        Developers may return `None` from this method to exclude records from the
        stream output.

        .. versionchanged:: 0.47.0
           This method is now automatically executed for all stream types during
           record processing. You should not call this method directly in custom
           `get_records` implementations.

        Args:
            row: Individual record from the stream.
            context: Stream partition or context dictionary.

        Returns:
            The processed record dict, or `None` to exclude the record.
        """
        return row
