"""Specification dataclasses for processing-worker runners.

These dataclasses are application-agnostic: they describe a worker type
in terms it can be wired by a runner (pubsub backend and stores), without
knowing what the worker does. Concrete deployments (production or test)
declare a ``PipelineSpec`` whose ``workers`` dict maps a type name to a
``WorkerSpec``; the runner consumes that to build infrastructure.

Extensions (e.g. failure injection for testing) live alongside the
pipeline definition and inherit from ``WorkerSpec`` so the runner can
treat them uniformly.
"""

from collections.abc import Awaitable, Callable
from dataclasses import InitVar, dataclass, field

from pymongo import AsyncMongoClient
from redis.asyncio import Redis

from warren.common import MessageConsumerInterface
from warren.pubsub.common import Route, RouteFunc
from warren.pubsub.rabbitmq.config import RMQExchangeConfig
from warren.storage.document_store.interface import (
    DocumentStoreInterface,
)
from warren.storage.documents.interface import (
    GetDocumentFunc,
)
from warren.storage.results.interface import (
    ResultsStoreInterface,
)
from warren.storage.scoping import ScopedDatabase, get_current_scope


@dataclass(frozen=True)
class WorkerFactoryContext:
    """Bundle of resources the runner hands to each worker factory.

    Workers need different resources: some need a document fetcher,
    some need direct document storage, and a factory can build more
    stores (like ``BinaryResultsStore``) from the raw clients. A single
    context keeps factory signatures stable as more concerns get added.

    :param worker_name: Runner-assigned unique name for this worker.
    :param worker_type: The worker type (its key in ``PipelineSpec.workers``).
        Must be passed to the worker: the runner refuses to start a worker
        whose ``type`` differs. The job-status worker and job-defined routing
        identify a producer by this value in the message ``origin``.
    :param stores: Pre-built ``ResultsStoreInterface`` per role (keys
        come from ``WorkerSpec.collections``). Factories that don't use
        them ignore the dict.
    :param accepts: Declared input ``data_type``s from the spec. Pass to a
        ``CapabilityWorkerBase`` so its ``should_process`` can derive from it.
    :param produces: Declared output ``data_type`` from the spec.
    :param get_document_func: Present when ``needs_document_fetcher``
        is set on the spec. ``None`` otherwise.
    :param document_store: Present when ``needs_document_store`` is
        set. ``None`` otherwise.
    :param mongo_client: Raw async Mongo client, passed through so
        factories can construct additional specialised stores
        (e.g. ``BinaryResultsStore``). Populated by the runner on the
        RabbitMQ and Kafka backends; ``None`` on ``backend: memory``, where
        no MongoDB or Redis exists.
    :param redis_client: Raw async Redis client — same rationale.
    :param database_name: Mongo database name to use for any
        factory-constructed stores.
    """

    worker_name: str
    worker_type: str
    stores: dict[str, ResultsStoreInterface]
    mongo_client: AsyncMongoClient | None
    redis_client: Redis | None
    database_name: str
    accepts: frozenset[str] = frozenset()
    produces: str | None = None
    get_document_func: GetDocumentFunc | None = None
    document_store: DocumentStoreInterface | None = None
    scoped_database: ScopedDatabase | None = None

    @property
    def current_scope(self) -> str | None:
        return get_current_scope()


WorkerFactory = Callable[[WorkerFactoryContext], Awaitable[MessageConsumerInterface]]
"""Async factory callable: receives a context, returns a worker.

Async because factories may need to construct stores whose ``setup()``
is async (index creation, schema validation). Simple factories that
don't need async work can still be ``async def`` with no ``await``
inside.
"""


@dataclass(frozen=True)
class PublishSpec:
    """How a worker publishes its result to the pipeline's exchange.

    The exchange's type decides how the routing key is set: ``fanout`` ignores
    it (leave ``route``/``route_func`` unset); ``direct``/``topic`` require
    exactly one of ``route`` (a static key) or ``route_func`` (computed per
    message, e.g. ``MessageFieldRouter``).

    :param route: Static routing key (direct/topic only).
    :param route_func: Per-message routing function (direct/topic only).
    """

    route: Route | None = None
    route_func: RouteFunc | None = None


@dataclass(frozen=True)
class WorkerSpec:
    """One worker type: how it is wired into the pipeline's exchange.

    :param collections: Maps role ("read", "write") to MongoDB collection
        name. The runner creates a DefaultResultsStore per role.
    :param factory: Callable that creates the worker given a
        ``WorkerFactoryContext``.
    :param binding_keys: Queue binding patterns for direct/topic exchanges.
        Required for direct/topic and ignored on fanout.
    :param binding_key: Backward-compatible constructor alias for one key.
    :param publish: How the worker publishes its result, or ``None`` if it
        publishes nothing downstream (terminal). Job completion does not key
        off this — see ``PipelineSpec.final_data_type``.
    :param accepts: Declared input ``data_type``s this worker can handle.
        Nominal (by-name) capability metadata, used by routing-plan
        validation and by ``CapabilityWorkerBase.should_process``.
    :param produces: Declared output ``data_type`` (None if terminal/none).
    :param needs_document_fetcher: If True, the runner passes a
        GetDocumentFunc to the factory. Otherwise passes None.
    :param needs_document_store: If True, the runner passes a
        DocumentStoreInterface for direct reads/writes against the
        "documents" collection (distinct from the GetDocumentFunc path,
        which fetches bytes via location resolvers). Used by workers
        that read or write document records by ``doc_id``.

    :raises ValueError: If both ``binding_key`` and ``binding_keys`` are
        set.
    """

    collections: dict[str, str]
    factory: WorkerFactory
    binding_key: InitVar[str | None] = None
    publish: PublishSpec | None = None
    accepts: frozenset[str] = frozenset()
    produces: str | None = None
    needs_document_fetcher: bool = False
    needs_document_store: bool = False

    binding_keys: tuple[str, ...] = field(default=(), kw_only=True)

    def __post_init__(self, binding_key: str | None) -> None:
        if binding_key is not None:
            if self.binding_keys:
                msg = "Specify either binding_key or binding_keys, not both"
                raise ValueError(msg)
            object.__setattr__(self, "binding_keys", (binding_key,))


@dataclass(frozen=True)
class PipelineSpec:
    """Full pipeline composition: exchange, workers + completion criteria.

    A pipeline uses a single exchange. Multi-exchange deployments (a worker
    publishing to several exchanges at once) are deferred — see
    ``warren/docs/routing.md``.

    :param workers: Maps worker type name to its WorkerSpec.
    :param exchange: The exchange all workers consume from and publish to.
    :param result_collections: MongoDB collection names of the pipeline
        results, for application use. Warren does not read this field.
    :param reference_collection: A collection name for application use.
        Warren does not read this field.
    :param completion_collection: A collection name for application use.
        Warren does not read this field.
    :param final_data_type: The data_type that marks a document as done.
        Pass it to the job store when you create a job: ``JobStatusWorker``
        reads the copy in the job record, not this field.
    :param publication: Optional routing for the publication worker's document
        messages. Set ``route_func``; static ``route`` is not supported.
        ``None`` preserves exchange-based default routing.
    """

    workers: dict[str, WorkerSpec]
    exchange: RMQExchangeConfig
    result_collections: list[str]
    reference_collection: str
    completion_collection: str
    final_data_type: str
    publication: PublishSpec | None = None
