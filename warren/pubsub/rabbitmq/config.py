"""Pure-data configuration models for the RabbitMQ pubsub layer.

These models are intentionally free of any ``aio_pika`` dependency: they
describe *what* a connection, exchange, queue, consumer, or retry policy
should look like, and they can be loaded from YAML, serialized, compared,
or reused (e.g. embedded in ``RuntimeConfig``) without pulling in the
transport library. The behavior of acting on these configs — opening
connections, declaring exchanges and queues — lives in
``connection.py``, ``topology.py``, ``consumer.py``, and ``publisher.py``.

``RetryConfig`` is transport-agnostic (shared with the Kafka backend) and
lives in :mod:`warren.pubsub.common`; it is re-exported here for backwards
compatibility.
"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from warren.pubsub.common import RetryConfig


__all__ = [
    "RMQConnectionConfig",
    "RMQConsumerConfig",
    "RMQConsumerManagerConfig",
    "RMQExchangeConfig",
    "RMQQueueConfig",
    "RetryConfig",
]


class RMQConnectionConfig(BaseModel):
    """Connection-specific parameters for ``aio_pika.connect_robust()``.

    :param heartbeat: AMQP heartbeat timeout in seconds, sent as the
        client's ``Tune-Ok`` value — which RabbitMQ adopts as-is, so this
        setting alone decides the negotiated timeout. ``None`` keeps
        aiormq's default of 60; ``0`` disables heartbeats. The bounds are
        aiormq's own: anything outside ``0 <= v < 65535`` would be read as
        0 (heartbeats off), which is never what a typo means. A long
        timeout also delays aiormq's detection of a silent broker to
        ``(heartbeat + 1) * 3`` seconds.
    """

    model_config = ConfigDict(extra="forbid")

    host: str = "localhost"
    port: int = 5672
    login: str = "guest"
    password: SecretStr = SecretStr("guest")
    virtualhost: str = "/"
    ssl: bool = False
    ssl_options: dict[str, Any] | None = None
    ssl_context: Any | None = None  # ssl.SSLContext
    timeout: float | None = None
    client_properties: dict[str, Any] | None = None
    heartbeat: int | None = Field(default=None, ge=0, lt=65535)


class RMQExchangeConfig(BaseModel):
    """Exchange declaration settings.

    :param passive: Require an existing exchange instead of creating it.
        Applies to publisher and consumer setup, including derived observers.
    """

    name: str
    # "headers" is intentionally unsupported (routes on binding arguments,
    # a different code path from routing keys).
    type: Literal["fanout", "direct", "topic"] = "topic"
    durable: bool = True
    passive: bool = False


class RMQQueueConfig(BaseModel):
    """Queue declaration parameters.

    :param arguments: Extra ``x-`` arguments forwarded verbatim to the
        declaration (queue type, delivery limit, dead-letter exchange, …).
        Not validated here; the broker refuses to re-declare an existing
        queue with different arguments.
    """

    name: str
    durable: bool = True
    exclusive: bool = False
    auto_delete: bool = False
    routing_key: str | None = None
    binding_keys: tuple[str, ...] = ()
    arguments: dict[str, Any] | None = None


class RMQConsumerConfig(BaseModel):
    """Consumer-side settings, one set per worker process.

    :param concurrency: Maximum number of handlers that run at the same
        time. None means ``prefetch_count`` handlers. The channel prefetch
        is raised to ``concurrency`` when ``concurrency`` is larger.
    :param prefetch_count: Unacked deliveries the broker pushes at once.
    :param handler_timeout_seconds: Time limit for one handler call. A
        handler that times out is a soft failure. ``/live`` fails when a
        handler runs for twice this value. None means no limit.
    :param on_shutdown_timeout: Seconds to wait for in-flight work on stop.
    :param max_deliveries: Dead-letter a message after this many broker
        deliveries (the first counts as 1). Every requeue costs one — a
        channel loss mid-flight included — so this is a count of chances.
        Defaults to 10, so a message that keeps crashing its worker is
        dead-lettered instead of redelivered forever. None keeps redelivery
        unbounded. Counting replays each redelivery through the retry worker.
    :param redelivery_delay: Seconds before a counted redelivery is replayed
        through the retry worker. At least 1: a ``retry_after`` of 0 reads
        as "unset" to the retry policy and would fall back to its default.
    :param queue_arguments: Forwarded into ``RMQQueueConfig.arguments`` for
        the worker's queue; None declares the queue as today.
    """

    model_config = ConfigDict(extra="forbid")

    concurrency: int | None = Field(default=None, ge=1)
    prefetch_count: int = 1
    handler_timeout_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    on_shutdown_timeout: float = 30.0
    max_deliveries: int | None = Field(default=10, ge=1)
    redelivery_delay: int = Field(default=5, ge=1)
    queue_arguments: dict[str, Any] | None = None


class RMQConsumerManagerConfig(BaseModel):
    exchange: RMQExchangeConfig
    queue: RMQQueueConfig
    consumer: RMQConsumerConfig
