"""Test the plugin testing helpers."""

from __future__ import annotations

import pytest

from singer_sdk import Stream, Tap
from singer_sdk.testing import get_tap_test_class
from singer_sdk.testing.factory import BaseTestClass
from singer_sdk.testing.suites import tap_stream_tests


def test_module_deprecations():
    with pytest.deprecated_call():
        from singer_sdk.testing import get_standard_tap_tests  # noqa: F401, PLC0415

    with pytest.deprecated_call():
        from singer_sdk.testing import get_standard_target_tests  # noqa: F401, PLC0415

    from singer_sdk import testing  # noqa: PLC0415

    with pytest.raises(
        AttributeError,
        match="module singer_sdk\\.testing has no attribute",
    ):
        testing.foo  # noqa: B018


def test_test_class_mro():
    class PluginTestClass(BaseTestClass):
        pass

    PluginTestClass.params["x"] = 1

    class AnotherPluginTestClass(BaseTestClass):
        pass

    AnotherPluginTestClass.params["x"] = 2
    AnotherPluginTestClass.params["y"] = 3

    class SubPluginTestClass(PluginTestClass):
        pass

    assert PluginTestClass.params == {"x": 1}
    assert AnotherPluginTestClass.params == {"x": 2, "y": 3}
    assert SubPluginTestClass.params == {"x": 1}


def test_deselected_streams_are_skipped_by_stream_tests():
    """Streams that are not selected emit no records, so they get no tests."""
    json_schema = {"type": "object", "properties": {"id": {"type": "integer"}}}

    class SelectedStream(Stream):
        name = "selected"
        schema = json_schema

        def get_records(self, context):  # noqa: ARG002
            yield {"id": 1}

    class DeselectedStream(SelectedStream):
        name = "deselected"
        selected_by_default = False

    class MyTap(Tap):
        name = "tap-test"

        def discover_streams(self):
            return [SelectedStream(self), DeselectedStream(self)]

    test_class = get_tap_test_class(MyTap, config={})
    ids = [param.id for params in test_class.params.values() for param in params]
    assert ids
    assert all(i.split(".")[0] == "selected" for i in ids)


def test_all_deselected_streams_register_no_stream_tests():
    """Taps with only deselected streams must not get unparameterized tests."""
    json_schema = {"type": "object", "properties": {"id": {"type": "integer"}}}

    class DeselectedStream(Stream):
        name = "deselected"
        schema = json_schema
        selected_by_default = False

        def get_records(self, context):  # noqa: ARG002
            yield {"id": 1}

    class MyTap(Tap):
        name = "tap-test"

        def discover_streams(self):
            return [DeselectedStream(self)]

    test_class = get_tap_test_class(MyTap, config={})
    assert not [
        name for name in test_class.params if name.startswith("test_tap_stream_")
    ]
    for test in tap_stream_tests.tests:
        assert not hasattr(test_class, f"test_tap_stream_{test().name}")
