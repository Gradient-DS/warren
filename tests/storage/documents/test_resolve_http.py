"""Unit tests for the HTTP(S) document resolver."""

import asyncio
import gzip
import zlib
from datetime import UTC, datetime

import httpx
import pytest
from basics.logging_utils import summarize_exception_chain

from warren.storage.documents.fetcher import CachedDocumentFetcher
from warren.storage.documents.interface import (
    DocumentNotFoundError,
    DocumentResolutionError,
    DocumentThrottledError,
    DocumentTooLargeError,
)
from warren.storage.documents.location import DocumentURLLocation
from warren.storage.documents.resolve_http import (
    DEFAULT_MAX_BYTES,
    DEFAULT_MAX_REDIRECTS,
    build_client,
    max_bytes_from_env,
    parse_retry_after,
    resolve_http,
)


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def test_resolve_http_returns_bytes() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"hello")

    loc = DocumentURLLocation(url="https://example.com/doc.pdf")

    async def run() -> bytes:
        async with _client(handler) as client:
            return await resolve_http(loc, client=client)

    assert asyncio.run(run()) == b"hello"


def test_resolve_http_404_raises_not_found() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    loc = DocumentURLLocation(url="https://example.com/missing.pdf")

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(loc, client=client)

    with pytest.raises(DocumentNotFoundError):
        asyncio.run(run())


def test_resolve_http_5xx_propagates() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    loc = DocumentURLLocation(url="https://example.com/flaky.pdf")

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(loc, client=client)

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(run())


def test_resolve_http_follows_redirects_by_default() -> None:
    """A 307 to the real file resolves, rather than failing the document.

    This is the regression that motivated build_client: httpx defaults
    follow_redirects to False, so 91 of 96 download failures in one
    500-document corpus run were 307s and 303s whose redirect target was
    the PDF being asked for.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/permalink":
            return httpx.Response(307, headers={"Location": "https://cdn.example.com/real.pdf"})
        return httpx.Response(200, content=b"%PDF-1.7")

    loc = DocumentURLLocation(url="https://example.com/permalink")

    async def run() -> bytes:
        async with build_client(transport=httpx.MockTransport(handler)) as client:
            return await resolve_http(loc, client=client)

    assert asyncio.run(run()) == b"%PDF-1.7"


def test_build_client_follows_redirects_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("HTTP_FOLLOW_REDIRECTS", raising=False)
    assert build_client().follow_redirects is True


@pytest.mark.parametrize("raw", ["false", "FALSE", "0", "no", "off", " Off "])
def test_build_client_redirects_can_be_disabled(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    monkeypatch.setenv("HTTP_FOLLOW_REDIRECTS", raw)
    assert build_client().follow_redirects is False


@pytest.mark.parametrize("raw", ["true", "TRUE", "1", "yes", "on"])
def test_build_client_redirects_can_be_enabled_explicitly(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    monkeypatch.setenv("HTTP_FOLLOW_REDIRECTS", raw)
    assert build_client().follow_redirects is True


def test_build_client_empty_env_falls_back_to_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_FOLLOW_REDIRECTS", "   ")
    assert build_client().follow_redirects is True


def test_build_client_rejects_an_unparseable_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typo must not read as False and silently drop redirect following."""
    monkeypatch.setenv("HTTP_FOLLOW_REDIRECTS", "flase")
    with pytest.raises(ValueError, match="HTTP_FOLLOW_REDIRECTS"):
        build_client()


def test_build_client_reads_timeout_and_max_redirects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_TIMEOUT_S", "12.5")
    monkeypatch.setenv("HTTP_MAX_REDIRECTS", "3")
    client = build_client()
    assert client.timeout.read == 12.5
    assert client.max_redirects == 3


def test_build_client_arguments_win_over_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_FOLLOW_REDIRECTS", "false")
    assert build_client(follow_redirects=True).follow_redirects is True


def test_resolve_http_surfaces_the_redirect_when_following_is_off() -> None:
    """The old behaviour is still reachable, and still loses the document."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(307, headers={"Location": "https://cdn.example.com/real.pdf"})

    loc = DocumentURLLocation(url="https://example.com/permalink")

    async def run() -> None:
        async with build_client(follow_redirects=False, transport=httpx.MockTransport(handler)) as client:
            await resolve_http(loc, client=client)

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(run())


# ---------------------------------------------------------------------------
# Throttling
# ---------------------------------------------------------------------------


def _resolve(handler, url: str = "https://example.com/doc.pdf"):
    loc = DocumentURLLocation(url=url)

    async def run() -> bytes:
        async with _client(handler) as client:
            return await resolve_http(loc, client=client)

    return asyncio.run(run())


def test_429_raises_throttled_with_retry_after_seconds() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "30"})

    with pytest.raises(DocumentThrottledError) as excinfo:
        _resolve(handler)

    assert excinfo.value.retry_after == 30.0
    assert excinfo.value.status_code == 429


def test_429_without_retry_after_has_none() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429)

    with pytest.raises(DocumentThrottledError) as excinfo:
        _resolve(handler)

    assert excinfo.value.retry_after is None


def test_503_with_retry_after_is_throttled() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, headers={"Retry-After": "120"})

    with pytest.raises(DocumentThrottledError) as excinfo:
        _resolve(handler)

    assert excinfo.value.retry_after == 120.0


def test_503_without_retry_after_stays_a_status_error() -> None:
    """Only an explicit request to slow down is throttling; a bare 503 keeps
    the slot-consuming retry ladder (spec D4).
    """

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    with pytest.raises(httpx.HTTPStatusError):
        _resolve(handler)


def test_parse_retry_after_http_date() -> None:
    now = datetime(2026, 9, 16, 12, 0, 0, tzinfo=UTC)

    assert parse_retry_after("Wed, 16 Sep 2026 12:01:30 GMT", now=now) == 90.0


def test_parse_retry_after_past_date_clamps_to_zero() -> None:
    now = datetime(2026, 9, 16, 12, 0, 0, tzinfo=UTC)

    assert parse_retry_after("Wed, 16 Sep 2026 11:00:00 GMT", now=now) == 0.0


@pytest.mark.parametrize("raw", [None, "", "soon", "-5"])
def test_parse_retry_after_garbage_is_none(raw: str | None) -> None:
    assert parse_retry_after(raw) is None


# ---------------------------------------------------------------------------
# Redirect limit
# ---------------------------------------------------------------------------


def test_build_client_max_redirects_defaults_to_five(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HTTP_MAX_REDIRECTS", raising=False)
    assert DEFAULT_MAX_REDIRECTS == 5
    assert build_client().max_redirects == 5


def test_redirect_chain_longer_than_the_limit_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HTTP_MAX_REDIRECTS", raising=False)

    def handler(request: httpx.Request) -> httpx.Response:
        hop = int(request.url.path.strip("/") or 0)
        return httpx.Response(302, headers={"Location": f"https://example.com/{hop + 1}"})

    loc = DocumentURLLocation(url="https://example.com/0")

    async def run() -> None:
        async with build_client(transport=httpx.MockTransport(handler)) as client:
            await resolve_http(loc, client=client)

    with pytest.raises(httpx.TooManyRedirects):
        asyncio.run(run())


# ---------------------------------------------------------------------------
# Size cap
# ---------------------------------------------------------------------------


class _Body(httpx.AsyncByteStream):
    """A streamed body without Content-Length that counts what was read."""

    def __init__(self, chunk: bytes, count: int) -> None:
        self.chunk = chunk
        self.count = count
        self.sent = 0

    async def __aiter__(self):
        for _ in range(self.count):
            self.sent += 1
            yield self.chunk


def test_body_within_the_cap_is_returned() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"x" * 10)

    loc = DocumentURLLocation(url="https://example.com/doc.pdf")

    async def run() -> bytes:
        async with _client(handler) as client:
            return await resolve_http(loc, client=client, max_bytes=10)

    assert asyncio.run(run()) == b"x" * 10


def test_streamed_body_over_the_cap_stops_reading() -> None:
    body = _Body(b"x" * 4, count=1000)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=body)

    loc = DocumentURLLocation(url="https://example.com/endless")

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(loc, client=client, max_bytes=10)

    with pytest.raises(DocumentTooLargeError):
        asyncio.run(run())
    assert body.sent == 3


def test_declared_content_length_over_the_cap_is_refused_before_reading() -> None:
    body = _Body(b"x", count=1)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Length": "11"}, stream=body)

    loc = DocumentURLLocation(url="https://example.com/big")

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(loc, client=client, max_bytes=10)

    with pytest.raises(DocumentTooLargeError, match="declares 11 bytes"):
        asyncio.run(run())
    assert body.sent == 0


def test_max_bytes_defaults_to_256_mib(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HTTP_MAX_BYTES", raising=False)
    assert DEFAULT_MAX_BYTES == 256 * 1024 * 1024
    assert max_bytes_from_env() == DEFAULT_MAX_BYTES


def test_max_bytes_reads_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTP_MAX_BYTES", "1024")
    assert max_bytes_from_env() == 1024


@pytest.mark.parametrize("raw", ["0", "-1", "lots", "1.5"])
def test_max_bytes_rejects_a_non_positive_or_garbled_value(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    monkeypatch.setenv("HTTP_MAX_BYTES", raw)
    with pytest.raises(ValueError, match="HTTP_MAX_BYTES"):
        max_bytes_from_env()


def test_default_resolvers_bind_the_cap_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    from warren.runtime.runner import create_default_resolvers

    monkeypatch.setenv("HTTP_MAX_BYTES", "2048")
    resolver = create_default_resolvers()["url"]
    assert resolver.keywords["max_bytes"] == 2048


# ---------------------------------------------------------------------------
# URLs in error messages
# ---------------------------------------------------------------------------

_SIGNED = "https://user:pw@example.com:8443/bucket/doc.pdf?X-Amz-Signature=SECRET&X-Amz-Credential=KEY#frag"
_REDACTED = "https://example.com:8443/bucket/doc.pdf"


def _status(code: int, headers: dict[str, str] | None = None):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(code, headers=headers)

    return handler


def _assert_redacted(error: BaseException) -> None:
    rendered = summarize_exception_chain(error)
    for secret in ("SECRET", "KEY", "frag", "pw", "X-Amz"):
        assert secret not in rendered
    assert _REDACTED in rendered


@pytest.mark.parametrize(
    ("handler", "error"),
    [
        (_status(404), DocumentNotFoundError),
        (_status(429), DocumentThrottledError),
        (_status(503), httpx.HTTPStatusError),
        (_status(500), httpx.HTTPStatusError),
        (_status(403), httpx.HTTPStatusError),
        (_status(307, {"Location": "https://cdn.example.com/x?sig=SECRET"}), httpx.HTTPStatusError),
        (_status(200, {"Content-Length": "999"}), DocumentTooLargeError),
    ],
)
def test_error_messages_do_not_carry_the_query_string(handler, error: type[Exception]) -> None:
    loc = DocumentURLLocation(url=_SIGNED)

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(loc, client=client, max_bytes=10)

    with pytest.raises(error) as excinfo:
        asyncio.run(run())
    _assert_redacted(excinfo.value)
    assert excinfo.value.__context__ is None
    assert excinfo.value.__cause__ is None


def test_streamed_size_error_does_not_carry_the_query_string() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=_Body(b"x" * 8, count=4))

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(DocumentURLLocation(url=_SIGNED), client=client, max_bytes=10)

    with pytest.raises(DocumentTooLargeError) as excinfo:
        asyncio.run(run())
    _assert_redacted(excinfo.value)


def test_status_error_wrapped_by_the_fetcher_does_not_carry_the_query_string() -> None:
    """The fetcher wraps a status error in DocumentResolutionError, keeping it as the cause."""
    from functools import partial

    from warren.storage.cache.memory import MemoryCache
    from warren.storage.documents.interface import DocumentResolutionError

    async def run() -> None:
        async with _client(_status(500)) as client:
            fetcher = CachedDocumentFetcher(
                cache=MemoryCache[bytes](), resolvers={"url": partial(resolve_http, client=client)}
            )
            await fetcher("doc-1", DocumentURLLocation(url=_SIGNED))

    with pytest.raises(DocumentResolutionError) as excinfo:
        asyncio.run(run())
    _assert_redacted(excinfo.value)


# ---------------------------------------------------------------------------
# Redirect bodies and compressed bodies count against the cap
# ---------------------------------------------------------------------------


def test_redirect_bodies_are_not_read() -> None:
    redirect_body = _Body(b"r" * 1024, count=100)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/start":
            return httpx.Response(302, headers={"Location": "https://example.com/doc.pdf"}, stream=redirect_body)
        return httpx.Response(200, stream=_Body(b"ok", count=1))

    async def run() -> bytes:
        async with build_client(transport=httpx.MockTransport(handler)) as client:
            return await resolve_http(DocumentURLLocation(url="https://example.com/start"), client=client, max_bytes=10)

    assert asyncio.run(run()) == b"ok"
    assert redirect_body.sent == 0


def test_redirect_limit_still_applies_when_following_by_hand() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        hop = int(request.url.path.strip("/") or 0)
        return httpx.Response(302, headers={"Location": f"https://example.com/{hop + 1}"})

    async def run() -> None:
        async with build_client(max_redirects=2, transport=httpx.MockTransport(handler)) as client:
            await resolve_http(DocumentURLLocation(url="https://example.com/0?sig=SECRET"), client=client)

    with pytest.raises(httpx.TooManyRedirects) as excinfo:
        asyncio.run(run())
    assert "SECRET" not in str(excinfo.value)


def _compressed(payload: bytes, encoding: str) -> bytes:
    if encoding == "gzip":
        return gzip.compress(payload)
    return zlib.compress(payload)


@pytest.mark.parametrize("encoding", ["gzip", "deflate"])
def test_compressed_body_is_decoded(encoding: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Accept-Encoding"] == "gzip, deflate"
        body = _compressed(b"%PDF-1.7 hello", encoding)
        return httpx.Response(200, headers={"Content-Encoding": encoding}, stream=_Body(body, count=1))

    async def run() -> bytes:
        async with _client(handler) as client:
            return await resolve_http(DocumentURLLocation(url="https://example.com/doc.pdf"), client=client)

    assert asyncio.run(run()) == b"%PDF-1.7 hello"


def test_raw_deflate_body_is_decoded() -> None:
    compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)
    body = compressor.compress(b"raw deflate") + compressor.flush()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Encoding": "deflate"}, stream=_Body(body, count=1))

    async def run() -> bytes:
        async with _client(handler) as client:
            return await resolve_http(DocumentURLLocation(url="https://example.com/doc.pdf"), client=client)

    assert asyncio.run(run()) == b"raw deflate"


@pytest.mark.parametrize("encoding", ["gzip", "deflate"])
def test_compression_bomb_is_refused_without_expanding_past_the_cap(
    encoding: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    bomb = _compressed(b"\0" * (16 * 1024 * 1024), encoding)
    largest: list[int] = []
    real = zlib.decompressobj

    class Watching:
        def __init__(self, *args) -> None:
            self._inner = real(*args)

        def decompress(self, data: bytes, max_length: int = 0) -> bytes:
            out = self._inner.decompress(data, max_length)
            largest.append(len(out))
            return out

        def flush(self) -> bytes:
            return self._inner.flush()

        @property
        def unconsumed_tail(self) -> bytes:
            return self._inner.unconsumed_tail

    monkeypatch.setattr(zlib, "decompressobj", Watching)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Encoding": encoding}, stream=_Body(bomb, count=1))

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(
                DocumentURLLocation(url="https://example.com/doc.pdf"), client=client, max_bytes=64 * 1024
            )

    with pytest.raises(DocumentTooLargeError):
        asyncio.run(run())
    assert max(largest) <= 64 * 1024 + 1


def test_unsupported_content_encoding_is_refused() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Encoding": "br"}, stream=_Body(b"\x1b\x00", count=1))

    async def run() -> None:
        async with _client(handler) as client:
            await resolve_http(DocumentURLLocation(url="https://example.com/doc.pdf"), client=client)

    with pytest.raises(DocumentResolutionError, match="Unsupported Content-Encoding"):
        asyncio.run(run())


@pytest.mark.parametrize(
    ("target", "expect_auth"),
    [("https://other.test/doc.pdf", False), ("https://example.com/doc.pdf", True)],
)
def test_client_credentials_do_not_follow_a_cross_origin_redirect(target: str, expect_auth: bool) -> None:
    seen: dict[str, str | None] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/start":
            return httpx.Response(302, headers={"Location": target})
        seen[str(request.url)] = request.headers.get("Authorization")
        return httpx.Response(200, stream=_Body(b"ok", count=1))

    async def run() -> bytes:
        async with httpx.AsyncClient(
            auth=("user", "secret"), follow_redirects=True, transport=httpx.MockTransport(handler)
        ) as client:
            return await resolve_http(DocumentURLLocation(url="https://example.com/start"), client=client)

    assert asyncio.run(run()) == b"ok"
    assert (seen[target] is not None) is expect_auth
