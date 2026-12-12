"""The default S3 resolver forwards S3-compatible endpoint settings."""

import pytest


boto3 = pytest.importorskip("boto3")

from warren.runtime.runner import create_default_resolvers  # noqa: E402


@pytest.fixture
def s3_client_calls(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, object]]:
    """Record ``boto3.client`` calls instead of building a real client."""
    calls: list[dict[str, object]] = []

    def fake_client(service_name: str, **kwargs: object) -> object:
        calls.append({"service_name": service_name, **kwargs})
        return object()

    monkeypatch.setattr(boto3, "client", fake_client)
    return calls


def test_s3_resolver_passes_endpoint_and_region(
    monkeypatch: pytest.MonkeyPatch,
    s3_client_calls: list[dict[str, object]],
) -> None:
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://localhost:9000")
    monkeypatch.setenv("S3_REGION", "us-east-1")

    create_default_resolvers()

    assert s3_client_calls == [
        {
            "service_name": "s3",
            "endpoint_url": "http://localhost:9000",
            "region_name": "us-east-1",
        }
    ]


def test_s3_resolver_leaves_aws_defaults_when_unset(
    monkeypatch: pytest.MonkeyPatch,
    s3_client_calls: list[dict[str, object]],
) -> None:
    monkeypatch.delenv("S3_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("S3_REGION", raising=False)

    create_default_resolvers()

    assert s3_client_calls == [{"service_name": "s3", "endpoint_url": None, "region_name": None}]
