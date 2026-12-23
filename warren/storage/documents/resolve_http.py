"""HTTP(S) document resolver.

Fetches document bytes from an HTTP(S) URL — e.g. a short-lived presigned
GET URL. Follows the same contract as resolve_s3 / resolve_gcs: a standalone
async function, bound to an httpx.AsyncClient via functools.partial at wiring
time.

httpx is an optional dependency (the ``http`` extra). This module is only
imported once httpx is confirmed importable (see runner._create_resolvers),
so httpx is imported at module top level here — mirroring resolve_gcs.

This is the "a file happens to live at a URL" resolver (PDF/XML/office/…),
distinct from WebFetchWorker's browser-crawl path.

``build_client`` owns the client's construction so the redirect and timeout
policy lives beside the resolver that depends on it rather than inline at
the wiring site. Redirects are FOLLOWED BY DEFAULT: httpx defaults
``follow_redirects`` to False, which turns an ordinary 307 into
``raise_for_status`` and then a resolution failure, and document URLs
redirect constantly — repository permalinks to a CDN, DOIs to a publisher,
a landing path to the file itself. Measured on a real corpus, 91 of 96
download failures in one 500-document run were 307s and 303s whose
redirect target was the PDF being asked for.

Environment overrides, read once at wiring time:

===========================  =============  ==================================================
``HTTP_FOLLOW_REDIRECTS``    ``true``       set false to restore httpx's own default
``HTTP_TIMEOUT_S``           ``60``         total request timeout, seconds
``HTTP_MAX_REDIRECTS``       ``5``          redirect hops per request; guards redirect loops
``HTTP_MAX_BYTES``           ``268435456``  response body cap (256 MiB); larger is a hard failure
===========================  =============  ==================================================

The body is streamed and the read stops as soon as it passes the cap, so an
oversized or endless response never has to fit in memory. A
``Content-Length`` above the cap is refused before the body is read.
Redirects are followed here, hop by hop, and a redirect response's body is
never read. Only ``gzip`` and ``deflate`` are accepted as content encodings,
and they are decompressed in steps that never produce more than the cap, so
a small compressed response cannot expand in memory past it.

Which hosts a URL may name is the deploying application's concern: wrap the
client via ``build_client(transport=...)`` to restrict destinations.

Error messages name a URL as ``scheme://host[:port]/path`` only: the query
string of a presigned URL is its credential, and these messages reach logs
and failure envelopes.

A 429, or a 503 that carries ``Retry-After``, raises
``DocumentThrottledError`` so the worker can defer on the server's delay
instead of spending a retry slot. Per-host rate limiting is the pipeline's
concern: wrap the client via ``build_client(transport=...)``.
"""

from typing import cast

import os
import zlib
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx

from warren.storage.documents.interface import (
    DocumentNotFoundError,
    DocumentResolutionError,
    DocumentThrottledError,
    DocumentTooLargeError,
)
from warren.storage.documents.location import (
    DocumentLocation,
    DocumentURLLocation,
)


# Follow by default. See the module docstring: not following is the
# behaviour that silently loses documents whose URL is a permalink.
DEFAULT_FOLLOW_REDIRECTS: bool = True
DEFAULT_TIMEOUT_S: float = 60.0
DEFAULT_MAX_REDIRECTS: int = 5
DEFAULT_MAX_BYTES: int = 256 * 1024 * 1024

_TRUE = frozenset({"1", "true", "yes", "on"})
_FALSE = frozenset({"0", "false", "no", "off"})


def _env_flag(name: str, *, default: bool) -> bool:
    """Read a boolean environment variable, tolerating the usual spellings.

    An unset or empty variable takes ``default``. An unrecognised value is
    a configuration mistake worth failing on rather than silently reading
    as False — ``HTTP_FOLLOW_REDIRECTS=flase`` should not quietly turn
    redirect following off.

    :param name: Environment variable name.
    :param default: Value to use when unset or empty.

    :return: The parsed flag.

    :raises ValueError: If set to something that is not a known spelling.
    """
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    value = raw.strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    msg = f"{name} must be one of {sorted(_TRUE | _FALSE)}; got {raw!r}"
    raise ValueError(msg)


def max_bytes_from_env() -> int:
    """Response body cap from ``HTTP_MAX_BYTES``, else ``DEFAULT_MAX_BYTES``.

    Called once at wiring time and bound into ``resolve_http`` with the client.

    :return: The cap in bytes.

    :raises ValueError: If set to something that is not a positive integer.
    """
    raw = os.environ.get("HTTP_MAX_BYTES")
    if raw is None or not raw.strip():
        return DEFAULT_MAX_BYTES
    try:
        value = int(raw.strip())
    except ValueError:
        value = 0
    if value < 1:
        msg = f"HTTP_MAX_BYTES must be a positive integer; got {raw!r}"
        raise ValueError(msg)
    return value


def _redact_url(url: str | httpx.URL) -> str:
    """Render ``url`` without userinfo, query string or fragment, for messages."""
    try:
        parsed = httpx.URL(url)
    except (httpx.InvalidURL, TypeError):
        return "<invalid URL>"
    port = f":{parsed.port}" if parsed.port is not None else ""
    return f"{parsed.scheme}://{parsed.host}{port}{parsed.path}"


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Seconds asked for by a ``Retry-After`` header (delay-seconds or HTTP-date).

    :param value: Raw header value, or None when the header is absent.
    :param now: Reference instant for an HTTP-date; defaults to the clock.

    :return: Non-negative seconds, or None when absent or unparseable.
    """
    if value is None:
        return None
    text = value.strip()
    if text.isdigit():
        return float(text)
    try:
        when = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    reference = now or datetime.now(UTC)
    return max(0.0, (when - reference).total_seconds())


def build_client(
    *,
    follow_redirects: bool | None = None,
    timeout_s: float | None = None,
    max_redirects: int | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> httpx.AsyncClient:
    """Construct the AsyncClient the URL resolver is bound to.

    Explicit arguments win; anything left as ``None`` falls back to the
    environment, then to the module defaults.

    :param follow_redirects: Override for ``HTTP_FOLLOW_REDIRECTS``.
    :param timeout_s: Override for ``HTTP_TIMEOUT_S``.
    :param max_redirects: Override for ``HTTP_MAX_REDIRECTS``.
    :param transport: Substitute transport. Exists so the redirect policy
        can be exercised against ``httpx.MockTransport`` without a network
        or a reach into httpx's private attributes.

    :return: A configured httpx.AsyncClient.

    :raises ValueError: If an environment override cannot be parsed.
    """
    if follow_redirects is None:
        follow_redirects = _env_flag("HTTP_FOLLOW_REDIRECTS", default=DEFAULT_FOLLOW_REDIRECTS)
    if timeout_s is None:
        timeout_s = float(os.environ.get("HTTP_TIMEOUT_S") or DEFAULT_TIMEOUT_S)
    if max_redirects is None:
        max_redirects = int(os.environ.get("HTTP_MAX_REDIRECTS") or DEFAULT_MAX_REDIRECTS)
    return httpx.AsyncClient(
        timeout=timeout_s,
        follow_redirects=follow_redirects,
        max_redirects=max_redirects,
        transport=transport,
    )


async def resolve_http(
    location: DocumentLocation,
    *,
    client: httpx.AsyncClient,
    max_bytes: int = DEFAULT_MAX_BYTES,
) -> bytes:
    """Read document bytes from an HTTP(S) URL.

    :param location: Must be a DocumentURLLocation.
    :param client: httpx.AsyncClient instance, bound via functools.partial
        at wiring time.
    :param max_bytes: Largest body accepted, counted after content decoding,
        so a compressed response cannot expand past it. Bound at wiring time
        from ``max_bytes_from_env``.

    :return: Raw document bytes.

    :raises DocumentNotFoundError: If the server responds 404 (hard failure).
    :raises DocumentThrottledError: On 429, or 503 carrying Retry-After (soft failure).
    :raises DocumentTooLargeError: If the body is, or declares to be, larger
        than ``max_bytes`` (hard failure).
    """
    url_location = cast("DocumentURLLocation", location)

    safe_url = _redact_url(url_location.url)
    request = client.build_request("GET", url_location.url, headers={"Accept-Encoding": _ACCEPT_ENCODING})
    response = await _send_following_redirects(client, request)
    try:
        _raise_for_response(response, _redact_url(response.url))
        return await _read_capped(response, safe_url, max_bytes)
    finally:
        await response.aclose()


_ACCEPT_ENCODING = "gzip, deflate"


async def _send_following_redirects(client: httpx.AsyncClient, request: httpx.Request) -> httpx.Response:
    """Send ``request`` and follow its redirects without reading their bodies.

    httpx's own redirect handling reads each redirect response in full,
    beyond any size cap. This follows the client's ``follow_redirects`` and
    ``max_redirects`` settings instead, closing each redirect unread, and,
    like httpx, never sends credentials to another origin.

    :return: The final response, open and unread.

    :raises httpx.TooManyRedirects: Past ``client.max_redirects`` hops.
    """
    response = await client.send(request, stream=True, follow_redirects=False)
    hops = 0
    while client.follow_redirects and response.next_request is not None:
        await response.aclose()
        hops += 1
        if hops > client.max_redirects:
            msg = f"Exceeded {client.max_redirects} redirects from {_redact_url(request.url)}"
            raise httpx.TooManyRedirects(msg, request=response.request)
        # auth=None: httpx's next_request already keeps Authorization within
        # the origin and drops it across origins; the client's auth must not
        # be applied again on top, or a redirect could carry it elsewhere.
        response = await client.send(response.next_request, stream=True, follow_redirects=False, auth=None)
    return response


def _raise_for_response(response: httpx.Response, url: str) -> None:
    """Turn an unsuccessful status into the resolver's error contract.

    Not ``response.raise_for_status()``: its message carries the full URL,
    query string included. The error is raised outside any ``except`` block,
    so it has no ``__context__`` that ``summarize_exception_chain`` would
    print either.

    :param url: The URL as messages may show it (see ``_redact_url``).

    :raises DocumentNotFoundError: On 404.
    :raises DocumentThrottledError: On 429, or 503 carrying Retry-After.
    :raises httpx.HTTPStatusError: On any other non-2xx status.
    """
    if response.status_code == httpx.codes.NOT_FOUND:
        msg = f"Document not found at URL: {url}"
        raise DocumentNotFoundError(msg)
    if response.status_code == httpx.codes.TOO_MANY_REQUESTS or (
        response.status_code == httpx.codes.SERVICE_UNAVAILABLE and "Retry-After" in response.headers
    ):
        msg = f"Throttled by {response.url.host} ({response.status_code}): {url}"
        raise DocumentThrottledError(
            msg,
            retry_after=parse_retry_after(response.headers.get("Retry-After")),
            status_code=response.status_code,
        )
    if not response.is_success:
        msg = f"HTTP {response.status_code} {response.reason_phrase} for URL: {url}"
        raise httpx.HTTPStatusError(msg, request=response.request, response=response)


async def _read_capped(response: httpx.Response, url: str, max_bytes: int) -> bytes:
    """Read the body, stopping as soon as it passes ``max_bytes``.

    :raises DocumentTooLargeError: If ``Content-Length`` or the bytes read
        exceed ``max_bytes``.
    """
    declared = response.headers.get("Content-Length", "").strip()
    if declared.isdigit() and int(declared) > max_bytes:
        msg = f"Document at URL declares {declared} bytes, over the {max_bytes}-byte cap: {url}"
        raise DocumentTooLargeError(msg)
    if response.is_stream_consumed:
        # Built with its content already in memory (as httpx.MockTransport
        # can return), so there is no raw stream left and it is decoded.
        content = response.content
        if len(content) > max_bytes:
            msg = f"Document at URL exceeds the {max_bytes}-byte cap: {url}"
            raise DocumentTooLargeError(msg)
        return content
    encoding = response.headers.get("Content-Encoding", "identity").strip().lower()
    decoder = _BoundedDecoder(encoding)
    body = bytearray()
    async for raw in response.aiter_raw():
        body += decoder.decode(raw, max_bytes - len(body) + 1)
        if len(body) > max_bytes:
            msg = f"Document at URL exceeds the {max_bytes}-byte cap: {url}"
            raise DocumentTooLargeError(msg)
    body += decoder.flush(max_bytes - len(body) + 1)
    if len(body) > max_bytes:
        msg = f"Document at URL exceeds the {max_bytes}-byte cap: {url}"
        raise DocumentTooLargeError(msg)
    return bytes(body)


class _BoundedDecoder:
    """Content decoding that never returns more bytes than asked for.

    ``deflate`` is tried as zlib-wrapped first and, as httpx does, falls back
    to raw deflate when the first chunk has no zlib header.

    :raises DocumentResolutionError: On an encoding other than identity,
        gzip or deflate, or a body that does not decode.
    """

    def __init__(self, encoding: str) -> None:
        self._encoding = encoding
        self._first = True
        if encoding in ("", "identity"):
            self._zlib = None
        elif encoding in ("gzip", "x-gzip"):
            self._zlib = zlib.decompressobj(16 + zlib.MAX_WBITS)
        elif encoding == "deflate":
            self._zlib = zlib.decompressobj()
        else:
            msg = f"Unsupported Content-Encoding {encoding!r}; only gzip and deflate are accepted"
            raise DocumentResolutionError(msg)
        self._tail = b""

    def decode(self, data: bytes, limit: int) -> bytes:
        """Decode ``data`` and return at most ``limit`` bytes of output.

        Input left over once ``limit`` is reached is kept; the caller stops
        reading at that point, so it is never decoded.
        """
        if self._zlib is None:
            return data[:limit]
        try:
            out = self._zlib.decompress(self._tail + data, limit)
        except zlib.error:
            if not (self._first and self._encoding == "deflate"):
                raise DocumentResolutionError("Response body does not decode as " + self._encoding) from None
            self._zlib = zlib.decompressobj(-zlib.MAX_WBITS)
            out = self._zlib.decompress(self._tail + data, limit)
        self._first = False
        self._tail = self._zlib.unconsumed_tail
        return out

    def flush(self, limit: int) -> bytes:
        """Return the decoder's remaining output, at most ``limit`` bytes."""
        if self._zlib is None:
            return b""
        out = self._zlib.decompress(self._tail, limit) if self._tail else b""
        return out + self._zlib.flush()[: max(0, limit - len(out))]
