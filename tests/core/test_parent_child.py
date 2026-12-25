from __future__ import annotations

import copy
import datetime as dt
import io
import json
import logging
import sys
import typing as t
from collections import defaultdict
from contextlib import redirect_stdout

import pytest
import time_machine

from singer_sdk import Stream, Tap
from singer_sdk.exceptions import DiscoveryError

if sys.version_info >= (3, 12):
    from typing import override  # noqa: ICN003
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from pytest_snapshot.plugin import Snapshot

    from singer_sdk.helpers.types import Context, Record

DATETIME = dt.datetime(2022, 1, 1, tzinfo=dt.timezone.utc)


class Parent(Stream):
    """A parent stream."""

    name = "parent"
    schema: t.ClassVar[dict] = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
        },
    }

    @override
    def get_child_context(
        self,
        record: Record,
        context: Context | None,
    ) -> Context | None:
        """Create context for children streams."""
        return {
            "pid": record["id"],
        }

    @override
    def get_records(self, context: Context | None):
        """Get dummy records."""
        yield {"id": 1}
        yield {"id": 2}
        yield {"id": 3}


class Child(Stream):
    """A child stream."""

    name = "child"
    schema: t.ClassVar[dict] = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "pid": {"type": "integer"},
        },
    }
    parent_stream_type = Parent

    @override
    def get_records(self, context: Context | None):
        """Get dummy records."""
        yield {"id": 1}
        yield {"id": 2}
        yield {"id": 3}


class MyTap(Tap):
    """A tap with streams having a parent-child relationship."""

    name = "my-tap"

    @override
    def discover_streams(self):
        """Discover streams."""
        return [
            Parent(self),
            Child(self),
        ]


@pytest.fixture
@time_machine.travel(DATETIME, tick=False)
def tap():
    """A tap with streams having a parent-child relationship."""
    return MyTap()


@pytest.fixture
def tap_with_deselected_parent(tap: MyTap):
    """A tap with a parent stream deselected."""
    stream_metadata = tap.catalog["parent"].metadata.root
    original = stream_metadata.selected
    stream_metadata.selected = False
    yield tap
    stream_metadata.selected = original


@pytest.fixture
def tap_with_deselected_child(tap: MyTap):
    """A tap with a child stream deselected."""
    stream_metadata = tap.catalog["child"].metadata.root
    original = stream_metadata.selected
    stream_metadata.selected = False
    yield tap
    stream_metadata.selected = original


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_parent_context_fields_in_child(
    tap: MyTap,
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Test that parent context fields are available in child streams."""
    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap.name)),
    ):
        tap.sync_all()

    buf.seek(0)
    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


@pytest.mark.snapshot
def test_skip_deleted_parent_child_streams(
    tap: MyTap,
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Test tap output with parent stream deselected."""
    parent_stream = tap.streams["parent"]

    buf = io.StringIO()
    with redirect_stdout(buf), caplog.at_level("WARNING"):
        parent_stream._sync_children(None)

    buf.seek(0)

    assert not buf.read().splitlines()
    snapshot.assert_match(caplog.text, "stderr.log")


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_child_deselected_parent(
    tap_with_deselected_parent: MyTap,
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Test tap output with parent stream deselected."""
    parent_stream = tap_with_deselected_parent.streams["parent"]

    assert not parent_stream.selected
    assert parent_stream.has_selected_descendents

    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap_with_deselected_parent.name)),
    ):
        tap_with_deselected_parent.sync_all()

    buf.seek(0)

    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_deselected_child(
    tap_with_deselected_child: MyTap,
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Test tap output when a child stream is deselected."""
    child_stream = tap_with_deselected_child.streams["child"]

    assert not child_stream.selected

    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap_with_deselected_child.name)),
    ):
        tap_with_deselected_child.sync_all()

    buf.seek(0)

    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_one_parent_many_children(
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Test tap output with parent stream deselected."""

    class ParentMany(Stream):
        """A parent stream."""

        name = "parent_many"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "children": {"type": "array", "items": {"type": "integer"}},
            },
        }

        @override
        def get_records(
            self,
            context: Context | None,
        ) -> t.Iterable[dict | tuple[dict, dict | None]]:
            yield {"id": "1", "children": [1, 2, 3]}

        @override
        def generate_child_contexts(
            self,
            record: Record,
            context: Context | None,
        ) -> t.Iterable[dict | None]:
            for child_id in record["children"]:
                yield {"child_id": child_id, "pid": record["id"]}

    class ChildMany(Stream):
        """A child stream."""

        name = "child_many"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "pid": {"type": "integer"},
            },
        }
        parent_stream_type = ParentMany

        @override
        def get_records(self, context: Context | None):
            """Get dummy records."""
            assert context is not None

            yield {
                "id": context["child_id"],
                "composite_id": f"{context['pid']}-{context['child_id']}",
            }

    class MyTapMany(Tap):
        """A tap with streams having a parent-child relationship."""

        name = "my-tap-many"

        @override
        def discover_streams(self) -> list[Stream]:
            """Discover streams."""
            return [
                ParentMany(self),
                ChildMany(self),
            ]

    tap = MyTapMany()

    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap.name)),
    ):
        tap.sync_all()

    buf.seek(0)

    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_preprocess_context_removes_large_payload(
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Test that preprocess_context can remove large payloads from parent context."""

    class ParentWithLargePayload(Stream):
        """A parent stream that passes large data in context."""

        name = "parent_large"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": "string"},
            },
        }

        @override
        def get_child_context(
            self,
            record: Record,
            context: Context | None,
        ) -> dict | None:
            """Create context with large payload for child streams."""
            return {
                "parent_id": record["id"],
                "parent_name": record["name"],
                # Simulate large payload that should be removed
                "large_payload": list(range(1, 1001)),
            }

        @override
        def get_records(self, context: Context | None):
            """Get dummy records."""
            yield {"id": 1, "name": "Parent A"}
            yield {"id": 2, "name": "Parent B"}

    class ChildWithPreprocess(Stream):
        """A child stream that preprocesses context to remove large payloads."""

        name = "child_preprocessed"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "parent_id": {"type": "integer"},
                "parent_name": {"type": "string"},
                "sum": {"type": "integer"},
            },
        }
        parent_stream_type = ParentWithLargePayload

        def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
            super().__init__(*args, **kwargs)
            self._numbers = []

        def set_numbers(self, numbers: list[int]) -> None:
            self._numbers = numbers

        @override
        def preprocess_context(self, context: Context) -> Context:
            """Remove large payload from parent context."""
            self.set_numbers(context.pop("large_payload", []))  # ty:ignore[missing-attribute]
            return context

        @override
        def get_records(self, context: Context | None):
            """Get dummy records."""
            # Verify that large_payload was removed
            assert context is not None
            assert "large_payload" not in context
            assert "parent_id" in context
            assert "parent_name" in context

            yield {
                "id": 1,
                "parent_id": context["parent_id"],
                "parent_name": context["parent_name"],
                "sum": sum(self._numbers),
            }

    class TapWithPreprocess(Tap):
        """A tap testing preprocess_context functionality."""

        name = "tap-preprocess"

        @override
        def discover_streams(self) -> list[Stream]:
            """Discover streams."""
            return [
                ParentWithLargePayload(self),
                ChildWithPreprocess(self),
            ]

    tap = TapWithPreprocess()

    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap.name)),
    ):
        tap.sync_all()

    buf.seek(0)

    output = buf.read()

    # Verify that large_payload doesn't appear in the output
    assert "large_payload" not in output
    assert '"data": "xxx' not in output

    snapshot.assert_match(output, "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


def test_parent_records_emitted_when_child_hits_record_limit():
    """Parent records are written before child sync so they appear even if a child
    stream aborts after reaching max_records_limit (dry-run record cap)."""

    class ParentStream(Stream):
        name = "parent_limited"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {"id": {"type": "integer"}},
        }

        @override
        def get_child_context(
            self,
            record: Record,
            context: Context | None,
        ) -> Context | None:
            return {"pid": record["id"]}

        @override
        def get_records(self, context: Context | None):
            yield {"id": 1}
            yield {"id": 2}

    class ChildStream(Stream):
        name = "child_limited"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "pid": {"type": "integer"},
            },
        }
        parent_stream_type = ParentStream

        @override
        def get_records(self, context: Context | None):
            # More records than the dry-run limit (3 > 2)
            yield {"id": 1}
            yield {"id": 2}
            yield {"id": 3}

    class SiblingStream(Stream):
        name = "sibling"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "pid": {"type": "integer"},
            },
        }
        parent_stream_type = ParentStream

        @override
        def get_records(self, context: Context | None):
            for i in range(10):
                yield {"id": i + 1}

    class TapLimited(Tap):
        name = "tap-limited"

        @override
        def discover_streams(self) -> list[Stream]:
            return [ParentStream(self), ChildStream(self), SiblingStream(self)]

    tap = TapLimited()
    buf = io.StringIO()
    with redirect_stdout(buf):
        # Limit child to 2 records; the 3rd would trigger AbortedSyncPausedException
        tap.run_sync_dry_run(dry_run_record_limit=2)

    buf.seek(0)
    messages = [json.loads(line) for line in buf.read().splitlines() if line]

    tally: dict[str, int] = defaultdict(int)
    for m in messages:
        if m["type"] == "RECORD":
            tally[m["stream"]] += 1

    msg = "At least one parent record must be emitted even when the child stream hits its dry-run record limit."  # noqa: E501
    assert tally["parent_limited"] >= 1, msg

    msg = "Only 2 (for each parent) child records should be emitted"
    assert tally["child_limited"] == 4, msg

    msg = "Sibling records should also be emitted"
    assert tally["sibling"] == 4, msg


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_child_state_partitioning_keys_empty(
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Regression test for GH-3631: class-level state_partitioning_keys=[] is honored.

    When a child stream declares state_partitioning_keys=[] as a class attribute,
    the STATE messages must use a single flat bookmark shared across all parent
    contexts rather than one partition entry per parent record.
    """

    class ParentStream(Stream):
        name = "parent_3631"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {"id": {"type": "integer"}},
        }

        @override
        def get_child_context(
            self,
            record: Record,
            context: Context | None,
        ) -> Context | None:
            return {"pid": record["id"]}

        @override
        def get_records(self, context: Context | None):
            yield {"id": 1}
            yield {"id": 2}
            yield {"id": 3}

    class ChildStream(Stream):
        name = "child_3631"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "pid": {"type": "integer"},
            },
        }
        parent_stream_type = ParentStream
        # Collapse all parent-context partitions into a single shared bookmark.
        state_partitioning_keys: t.ClassVar[list[str]] = []

        @override
        def get_records(self, context: Context | None):
            assert context is not None
            yield {"id": context["pid"]}

    class MyTap3631(Tap):
        name = "my-tap-3631"

        @override
        def discover_streams(self):
            return [ParentStream(self), ChildStream(self)]

    tap = MyTap3631()
    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap.name)),
    ):
        tap.sync_all()

    buf.seek(0)
    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_emit_activate_version_messages(
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Full-table stream emits ACTIVATE_VERSION.

    The message must appear after SCHEMA and before the first RECORD, and the version
    number must be derived from the tap's initialization timestamp.
    """

    class VersionedStream(Stream):
        name = "versioned"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {"id": {"type": "integer"}},
        }

        @override
        def get_records(self, context: Context | None):
            yield {"id": 1}
            yield {"id": 2}

    class VersionedTap(Tap):
        name = "my-tap-versioned"

        @override
        def discover_streams(self):
            return [VersionedStream(self)]

    tap = VersionedTap(config={"emit_activate_version_messages": True})
    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap.name)),
    ):
        tap.sync_all()

    buf.seek(0)
    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_incremental_child_stream(
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Child stream with replication_key produces per-partition incremental bookmarks.

    The STATE messages must contain partitioned bookmarks that include
    replication_key and replication_key_value entries — distinct from the
    empty-context bookmarks produced by full-table children.
    """

    class ParentStream(Stream):
        name = "parent_incr"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {"id": {"type": "integer"}},
        }

        @override
        def get_child_context(
            self,
            record: Record,
            context: Context | None,
        ) -> Context | None:
            return {"pid": record["id"]}

        @override
        def get_records(self, context: Context | None):
            yield {"id": 1}
            yield {"id": 2}

    class ChildStream(Stream):
        name = "child_incr"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "pid": {"type": "integer"},
                "updated_at": {"type": "string", "format": "date-time"},
            },
        }
        parent_stream_type = ParentStream
        replication_key = "updated_at"

        @override
        def get_records(self, context: Context | None):
            assert context is not None
            pid = context["pid"]
            yield {
                "id": pid * 10,
                "pid": pid,
                # Dates before DATETIME so replication_key_value reflects the
                # record value, not the signpost cap.
                "updated_at": f"2021-0{pid}-01T00:00:00+00:00",
            }

    class IncrementalChildTap(Tap):
        name = "my-tap-incr-child"

        @override
        def discover_streams(self):
            return [ParentStream(self), ChildStream(self)]

    tap = IncrementalChildTap()
    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("INFO"),
        caplog.filtering(logging.Filter(tap.name)),
    ):
        tap.sync_all()

    buf.seek(0)
    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


@time_machine.travel(DATETIME, tick=False)
@pytest.mark.snapshot
def test_ignore_parent_replication_key(
    caplog: pytest.LogCaptureFixture,
    snapshot: Snapshot,
):
    """Child with ignore_parent_replication_key=True forces its parent to FULL_TABLE.

    When a selected child stream sets this flag, _set_compatible_replication_methods
    must clear the parent's replication_key and force FULL_TABLE mode, emitting a
    warning. The parent's Singer output must reflect full_table replication.
    """

    class IncrementalParent(Stream):
        name = "parent_irpk"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "updated_at": {"type": "string", "format": "date-time"},
            },
        }
        replication_key = "updated_at"

        @override
        def get_child_context(
            self,
            record: Record,
            context: Context | None,
        ) -> Context | None:
            return {"pid": record["id"]}

        @override
        def get_records(self, context: Context | None):
            yield {"id": 1, "updated_at": "2022-01-01T00:00:00+00:00"}
            yield {"id": 2, "updated_at": "2022-01-02T00:00:00+00:00"}

    class ChildStream(Stream):
        name = "child_irpk"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "pid": {"type": "integer"},
            },
        }
        parent_stream_type = IncrementalParent
        ignore_parent_replication_key = True

        @override
        def get_records(self, context: Context | None):
            assert context is not None
            yield {"id": context["pid"]}

    class IrpkTap(Tap):
        name = "my-tap-irpk"

        @override
        def discover_streams(self):
            return [IncrementalParent(self), ChildStream(self)]

    tap = IrpkTap()
    buf = io.StringIO()
    with (
        redirect_stdout(buf),
        caplog.at_level("WARNING"),
        caplog.filtering(logging.Filter(tap.name)),
    ):
        tap.sync_all()

    buf.seek(0)
    snapshot.assert_match(buf.read(), "singer.jsonl")
    snapshot.assert_match(caplog.text, "stderr.log")


def test_duplicate_child_stream_names_error():
    """Test that a DiscoveryError is raised for duplicate child stream names."""

    class ChildOverride(Child):
        """A child stream with the same name as Child."""

    class DuplicateChildTap(Tap):
        """A tap with two child streams sharing the same name."""

        name = "my-tap-duplicate-child"

        @override
        def discover_streams(self):
            """Discover streams."""
            return [Parent(self), Child(self), ChildOverride(self)]

    with pytest.raises(DiscoveryError, match="Duplicate stream name 'child'"):
        DuplicateChildTap()


def test_duplicate_top_level_stream_names_error():
    """Test that a DiscoveryError is raised for duplicate top-level names."""

    class Items(Stream):
        """A top-level stream."""

        name = "items"
        schema: t.ClassVar[dict] = {
            "type": "object",
            "properties": {"id": {"type": "integer"}},
        }

        @override
        def get_records(self, context: Context | None):
            """Get dummy records."""
            yield {"id": 1}

    class OtherItems(Items):
        """A top-level stream with the same name as Items."""

    class DuplicateTopLevelTap(Tap):
        """A tap with two top-level streams sharing the same name."""

        name = "my-tap-duplicate-top-level"

        @override
        def discover_streams(self):
            """Discover streams."""
            return [Items(self), OtherItems(self)]

    with pytest.raises(DiscoveryError, match="Duplicate stream name 'items'"):
        _ = DuplicateTopLevelTap().streams

    catalog = {
        "streams": [
            {
                "tap_stream_id": "items",
                "stream": "items",
                "schema": Items.schema,
                "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}],
            },
        ],
    }
    # With an input catalog, the error surfaces when the sync starts.
    tap = DuplicateTopLevelTap(catalog=catalog)
    with pytest.raises(DiscoveryError, match="Duplicate stream name 'items'"):
        tap.sync_all()


def test_same_stream_class_instantiated_twice_error():
    """Test a DiscoveryError is raised when a stream class is added twice."""

    class DuplicateInstanceTap(Tap):
        """A tap that discovers two instances of the same stream class."""

        name = "my-tap-duplicate-instance"

        @override
        def discover_streams(self):
            """Discover streams."""
            return [Parent(self), Child(self), Child(self)]

    with pytest.raises(DiscoveryError, match="Duplicate stream name 'child'"):
        _ = DuplicateInstanceTap().streams


def test_duplicate_stream_name_error_escapes_control_characters():
    """Escape control characters in a duplicate stream name in the error."""

    class ControlCharacterStream(Parent):
        """A stream with a newline and a terminal escape in its name."""

        name = "parent\n\x1b[31m"

    class DuplicateStreamTap(Tap):
        """A tap that discovers the same stream twice."""

        name = "my-tap-duplicate-control-character"

        @override
        def discover_streams(self):
            """Discover streams."""
            return [ControlCharacterStream(self), ControlCharacterStream(self)]

    with pytest.raises(DiscoveryError) as exc_info:
        DuplicateStreamTap()

    message = str(exc_info.value)
    assert r"Duplicate stream name 'parent\n\x1b[31m'" in message
    assert "\n" not in message
    assert "\x1b" not in message


def _capture_messages(func: t.Callable[[], t.Any]) -> list[dict]:
    """Call a function and parse the Singer messages it writes to stdout."""
    buf = io.StringIO()
    with redirect_stdout(buf):
        func()
    return [json.loads(line) for line in buf.getvalue().splitlines()]


def _schema_streams(messages: list[dict]) -> list[str]:
    """Get the stream name of each SCHEMA message."""
    return [msg["stream"] for msg in messages if msg["type"] == "SCHEMA"]


def _record_count(messages: list[dict], stream: str) -> int:
    """Count the RECORD messages of a stream."""
    return sum(msg["type"] == "RECORD" and msg["stream"] == stream for msg in messages)


def test_child_schema_sent_once(tap: MyTap):
    """An unchanged child schema is sent once, not once per parent record."""
    messages = _capture_messages(tap.sync_all)

    assert _schema_streams(messages) == ["parent", "child"]
    assert _record_count(messages, "child") == 9


def test_child_schema_sent_once_dry_run(tap: MyTap):
    """An unchanged child schema is sent once in a dry run."""
    messages = _capture_messages(lambda: tap.run_sync_dry_run(dry_run_record_limit=2))

    assert _schema_streams(messages) == ["parent", "child"]
    assert _record_count(messages, "child") == 4


def test_child_schema_sent_once_per_alias():
    """An unchanged child schema is sent once for each stream map alias."""
    tap = MyTap(
        config={
            "stream_maps": {
                "child": {"__alias__": "renamed"},
                "child_copy": {"__source__": "child", "extra": "id"},
            },
        },
    )
    messages = _capture_messages(tap.sync_all)

    assert _schema_streams(messages) == ["parent", "renamed", "child_copy"]
    assert _record_count(messages, "renamed") == 9
    assert _record_count(messages, "child_copy") == 9


def test_schema_resent_when_streams_share_alias():
    """A schema is sent again if another stream replaced it under the same alias."""
    tap = MyTap(
        config={
            "stream_maps": {
                "parent": {"__alias__": "shared"},
                "child": {"__alias__": "shared"},
            },
        },
    )

    def sync_streams():
        tap.streams["child"].sync({"pid": 1})
        tap.streams["parent"].sync()

    messages = _capture_messages(sync_streams)
    schemas = [
        sorted(msg["schema"]["properties"])
        for msg in messages
        if msg["type"] == "SCHEMA"
    ]

    # The child is synced directly, then again for the first parent record only
    assert schemas == [["id", "pid"], ["id"], ["id", "pid"]]


def test_child_schema_resent_only_when_changed():
    """A child SCHEMA message is sent again only if a part of it changed."""

    class ChangingChild(Child):
        """A child stream with its own copy of the schema."""

        schema: t.ClassVar[dict] = copy.deepcopy(Child.schema)

    class ChangingTap(MyTap):
        """A tap with a changing child stream."""

        @override
        def discover_streams(self):
            return [Parent(self), ChangingChild(self)]

    child = ChangingTap().streams["child"]

    def sync_child():
        child.sync({"pid": 1})
        child.sync({"pid": 2})

        # Modify the schema in place
        schema = child.stream_maps[0].transformed_schema
        schema["properties"]["new"] = {"type": "string"}
        child.sync({"pid": 3})
        child.sync({"pid": 4})

        # Change only the bookmark properties
        child.replication_key = "id"
        child.sync({"pid": 5})
        child.sync({"pid": 6})

    schemas = [
        (sorted(msg["schema"]["properties"]), msg.get("bookmark_properties"))
        for msg in _capture_messages(sync_child)
        if msg["type"] == "SCHEMA"
    ]

    assert schemas == [
        (["id", "pid"], None),
        (["id", "new", "pid"], None),
        (["id", "new", "pid"], ["id"]),
    ]


@pytest.mark.parametrize("method", ["sync_all", "run_sync_dry_run", "write_schemas"])
def test_schemas_sent_again_in_new_run(tap: MyTap, method: str):
    """Each run of the same tap sends its own SCHEMA messages."""
    run = getattr(tap, method)

    assert sorted(_schema_streams(_capture_messages(run))) == ["child", "parent"]
    assert sorted(_schema_streams(_capture_messages(run))) == ["child", "parent"]
