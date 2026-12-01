from __future__ import annotations

import json
import logging
import sys
import typing as t
from contextlib import nullcontext

import backoff._sync
import pytest
import requests

from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from singer_sdk.streams.rest import RESTStream

if sys.version_info >= (3, 12):
    from typing import override  # noqa: ICN003
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from contextlib import AbstractContextManager

    import requests_mock


class CustomResponseValidationStream(RESTStream):
    """Stream with non-conventional error response."""

    url_base = "https://badapi.test"
    name = "imabadapi"
    schema: t.ClassVar[dict] = {"type": "object", "properties": {}}
    path = "/dummy"

    class StatusMessage:
        """Possible status messages."""

        OK = "OK"
        ERROR = "ERROR"
        UNAVAILABLE = "UNAVAILABLE"

    @override
    def validate_response(self, response: requests.Response):
        super().validate_response(response)
        data = response.json()
        if data["status"] == self.StatusMessage.ERROR:
            msg = "Error message found :("
            raise FatalAPIError(msg)
        if data["status"] == self.StatusMessage.UNAVAILABLE:
            msg = "API is unavailable"
            raise RetriableAPIError(msg)


class RateLimitedStream(RESTStream):
    """Stream for driving retries through the request decorator."""

    url_base = "https://ratelimited.test"
    name = "ratelimited"
    schema: t.ClassVar[dict] = {"type": "object", "properties": {}}
    path = "/dummy"


@pytest.fixture
def basic_rest_stream(rest_tap):
    """Get a RESTful tap stream."""
    return rest_tap.streams["some_stream"]


@pytest.fixture
def custom_validation_stream(rest_tap):
    """Get a RESTful tap stream with custom response validation."""
    return CustomResponseValidationStream(rest_tap)


@pytest.fixture
def rate_limited_stream(rest_tap):
    """Get a RESTful tap stream with the default authenticator."""
    return RateLimitedStream(rest_tap)


@pytest.mark.parametrize(
    "status_code,reason,content,headers,expectation",
    [
        (
            400,
            "Bad request",
            None,
            {},
            pytest.raises(
                FatalAPIError,
                match=r"400 Client Error: Bad request for path: /dummy",
            ),
        ),
        (
            503,
            "Service Unavailable",
            None,
            {},
            pytest.raises(
                RetriableAPIError,
                match=r"503 Server Error: Service Unavailable for path: /dummy",
            ),
        ),
        (
            521,  # Cloudflare custom status code higher than max(HTTPStatus)
            "Web Server Is Down",
            None,
            {},
            pytest.raises(
                RetriableAPIError,
                match=r"521 Server Error: Web Server Is Down for path: /dummy",
            ),
        ),
        (
            429,
            "Too Many Requests",
            None,
            {},
            pytest.raises(
                RetriableAPIError,
                match=r"429 Client Error: Too Many Requests for path: /dummy",
            ),
        ),
        (
            403,
            "Forbidden",
            b'{"error": "Your token does not have the required scopes"}',
            {},
            pytest.raises(
                FatalAPIError,
                match=(
                    r"403 Client Error: Forbidden for path: /dummy, "
                    r'content is \{\"error": \"Your token does not have the required scopes\"\}'  # noqa: E501
                ),
            ),
        ),
        (
            403,
            "Forbidden",
            b"",
            {},
            pytest.raises(
                FatalAPIError,
                match=r"403 Client Error: Forbidden for path: /dummy",
            ),
        ),
        (
            429,
            "Too Many Requests",
            b"",
            {"Retry-After": "10"},
            pytest.raises(
                RetriableAPIError,
                match=r"429 Client Error: Too Many Requests for path: /dummy, headers: Retry-After",  # noqa: E501
            ),
        ),
        (200, "OK", b"OK", {}, nullcontext()),
    ],
    ids=[
        "client-error",
        "server-error-503",
        "server-error-521",
        "rate-limited",
        "forbidden-with-content",
        "forbidden-empty-content",
        "rate-limited-with-headers",
        "ok",
    ],
)
def test_status_code_validation(
    basic_rest_stream: RESTStream,
    status_code: int,
    reason: str,
    content: bytes | None,
    headers: dict[str, str],
    expectation,
):
    fake_response = requests.Response()
    fake_response.status_code = status_code
    fake_response.reason = reason
    fake_response._content = content
    fake_response.headers.update(headers)

    with expectation:
        basic_rest_stream.validate_response(fake_response)


@pytest.mark.parametrize(
    "message,expectation",
    [
        (
            CustomResponseValidationStream.StatusMessage.ERROR,
            pytest.raises(FatalAPIError),
        ),
        (
            CustomResponseValidationStream.StatusMessage.UNAVAILABLE,
            pytest.raises(RetriableAPIError),
        ),
        (
            CustomResponseValidationStream.StatusMessage.OK,
            nullcontext(),
        ),
    ],
    ids=["fatal", "retriable", "ok"],
)
def test_status_message_api(
    custom_validation_stream: CustomResponseValidationStream,
    message: str,
    expectation: AbstractContextManager,
):
    fake_response = requests.Response()
    fake_response.status_code = 200
    fake_response._content = json.dumps({"status": message}).encode()
    fake_response.url = custom_validation_stream.url_base

    with expectation:
        custom_validation_stream.validate_response(fake_response)


@pytest.mark.parametrize(
    "rate_limit_codes,response_status,expectation",
    [
        (
            CustomResponseValidationStream.extra_retry_statuses,
            429,
            pytest.raises(RetriableAPIError),
        ),
        (
            [429, 403],
            403,
            pytest.raises(RetriableAPIError),
        ),
    ],
    ids=[
        "default",
        "changed",
    ],
)
def test_rate_limiting_status_override(
    basic_rest_stream,
    rate_limit_codes,
    response_status,
    expectation,
):
    fake_response = requests.Response()
    fake_response.status_code = response_status
    basic_rest_stream.extra_retry_statuses = rate_limit_codes

    with expectation:
        basic_rest_stream.validate_response(fake_response)


@pytest.mark.parametrize(
    "headers,expected",
    [
        ({"Retry-After": "30"}, 30),
        ({"Retry-After": "0"}, 0),
        # Other rate-limit headers are left to an override of the hook.
        ({"X-RateLimit-Reset": "45"}, None),
        ({"Retry-After": ""}, None),
        ({}, None),
    ],
    ids=[
        "retry-after-seconds",
        "retry-after-zero",
        "ratelimit-reset-ignored",
        "retry-after-empty",
        "no-headers",
    ],
)
def test_backoff_wait_from_response(
    basic_rest_stream: RESTStream,
    headers: dict[str, str],
    expected: float | None,
):
    response = requests.Response()
    response.status_code = 429
    response.headers.update(headers)

    assert basic_rest_stream.backoff_wait_from_response(response) == expected


@pytest.mark.parametrize("value", ["soon", "2.0"], ids=["text", "decimal"])
def test_backoff_wait_from_response_invalid(
    basic_rest_stream: RESTStream,
    caplog: pytest.LogCaptureFixture,
    value: str,
):
    """An invalid ``Retry-After`` value logs a warning and uses the default."""
    response = requests.Response()
    response.status_code = 429
    response.headers.update({"Retry-After": value})

    with caplog.at_level(logging.WARNING):
        assert basic_rest_stream.backoff_wait_from_response(response) is None

    assert f"Ignoring an invalid Retry-After header: {value}" in caplog.text


def _retriable(headers: dict[str, str] | None) -> RetriableAPIError:
    response = requests.Response()
    response.status_code = 429
    if headers:
        response.headers.update(headers)
    return RetriableAPIError("rate limited", response)


def test_backoff_wait_generator_respects_retry_after_and_falls_back(
    basic_rest_stream: RESTStream,
):
    """Retry-After sets the wait; other errors fall back to exponential backoff."""
    gen = basic_rest_stream.backoff_wait_generator()
    gen.send(None)  # Prime the generator, as backoff does.

    # Retriable error with Retry-After -> the header's wait.
    assert gen.send(_retriable({"Retry-After": "30"})) == 30

    # Connection error has no response -> exponential backoff.
    assert gen.send(requests.exceptions.ConnectionError()) == 2

    # Retriable error without Retry-After -> exponential backoff continues.
    assert gen.send(_retriable(None)) == 4

    # Retriable error without a response -> exponential backoff continues.
    assert gen.send(RetriableAPIError("no response")) == 8


def test_retry_after_zero_through_request_decorator(
    rate_limited_stream: RESTStream,
    requests_mock: requests_mock.Mocker,
    monkeypatch: pytest.MonkeyPatch,
):
    """A 429 with ``Retry-After: 0`` retries before the first exponential wait."""
    sleeps: list[float] = []
    monkeypatch.setattr(backoff._sync.time, "sleep", sleeps.append)
    requests_mock.get(
        "https://ratelimited.test/dummy",
        [
            {"status_code": 429, "headers": {"Retry-After": "0"}},
            {"status_code": 200, "json": [{"id": 1}]},
        ],
    )

    records = list(rate_limited_stream.get_records(None))

    assert records == [{"id": 1}]
    assert requests_mock.call_count == 2
    # The default jitter adds up to 1 second, which stays below the first
    # exponential wait of 2 seconds.
    assert len(sleeps) == 1
    assert 0 <= sleeps[0] < 1


def test_invalid_retry_after_through_request_decorator(
    rate_limited_stream: RESTStream,
    requests_mock: requests_mock.Mocker,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
):
    """An invalid ``Retry-After`` value retries with exponential backoff."""
    sleeps: list[float] = []
    monkeypatch.setattr(backoff._sync.time, "sleep", sleeps.append)
    requests_mock.get(
        "https://ratelimited.test/dummy",
        [
            {"status_code": 429, "headers": {"Retry-After": "2.0"}},
            {"status_code": 200, "json": [{"id": 1}]},
        ],
    )

    with caplog.at_level(logging.WARNING):
        records = list(rate_limited_stream.get_records(None))

    assert records == [{"id": 1}]
    assert requests_mock.call_count == 2
    assert "Ignoring an invalid Retry-After header: 2.0" in caplog.text
    # The first exponential wait is 2 seconds, plus up to 1 second of jitter.
    assert len(sleeps) == 1
    assert 2 <= sleeps[0] < 3


def test_raising_backoff_wait_override_stops_the_sync(
    rate_limited_stream: RESTStream,
    requests_mock: requests_mock.Mocker,
    monkeypatch: pytest.MonkeyPatch,
):
    """An override of the hook that raises is not hidden by the fallback."""
    sleeps: list[float] = []
    monkeypatch.setattr(backoff._sync.time, "sleep", sleeps.append)

    def broken_override(response: requests.Response) -> float | None:  # noqa: ARG001
        msg = "broken override"
        raise ValueError(msg)

    monkeypatch.setattr(
        rate_limited_stream,
        "backoff_wait_from_response",
        broken_override,
    )
    requests_mock.get(
        "https://ratelimited.test/dummy",
        status_code=429,
        headers={"Retry-After": "30"},
    )

    with pytest.raises(ValueError, match="broken override"):
        list(rate_limited_stream.get_records(None))

    assert requests_mock.call_count == 1
    assert sleeps == []
