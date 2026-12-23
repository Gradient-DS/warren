# Warren Runtime — Usage Guide

## What is Warren?

Warren is a message-driven distributed processing framework. You define a pipeline as a set of worker types, each consuming messages from a shared exchange (RabbitMQ, or Kafka for fanout pipelines) and self-selecting which messages to process. Workers run as independent processes — you scale by adding replicas of any worker type. The flagship examples process documents for RAG, but the framework is item-agnostic — any workload of independent items flowing through worker stages fits.

A typical flow: a job enters the pipeline as a message published to a fanout exchange. Every worker type receives a copy of every message in its own queue, but only processes the ones relevant to it — each worker's `should_process()` decides whether to act or discard. When a worker processes a message, it writes its results to a cached storage layer (MongoDB + Redis), then publishes a new message to the same exchange describing the *location* of those results. The cycle repeats: downstream workers pick up the new message, fetch the results they need from storage, process them, and publish their own result locations. This self-selection model means adding a new worker type is purely additive — no routing configuration changes, no upstream modifications.

**Fanout is the default, and the simplest — for many pipelines it's all you need.** Every worker sees every message and self-selects, so building a pipeline is just adding workers; there's no routing to configure. Start here. When a concrete need appears — routing heterogeneous inputs by kind, or letting each job pick its own path through the workers — the same runtime and launcher scripts also support **topic** and **direct** exchanges. See [`warren/docs/routing.md`](../docs/routing.md) for *Choosing an exchange* and the full routing model.

Warren separates the **framework** (worker base classes, storage interfaces, pubsub abstractions) from the **runtime** (concrete infrastructure wiring for RabbitMQ, MongoDB, Redis). The framework interfaces are transport-agnostic; the runtime binds them to a specific stack.

### Infrastructure assumptions

The runtime provided in `warren/runtime/` uses:

- **RabbitMQ** (via `aio_pika`) or **Kafka** (via `aiokafka`) for message passing, selected by `backend:` in the config. RabbitMQ supports all exchange types; Kafka supports fanout pipelines only (see [`warren/docs/kafka.md`](../docs/kafka.md)).
- **MongoDB** (via `pymongo.AsyncMongoClient`) for document storage, job tracking, results, and publishing tracker
- **Redis** (via `redis.asyncio`) for caching (results, document bytes)

The warren library's abstract interfaces (`ConsumerManagerInterface`, `PublisherInterface`, `ResultsStoreInterface`, etc.) don't depend on these choices — `warren/runtime/backends.py` is the single place that switches on the backend, so the runners and launcher scripts are transport-agnostic. MongoDB + Redis are assumed by the runtime shipped today.

## Core concepts

### PipelineSpec

A `PipelineSpec` declares the full pipeline composition: which worker types exist, what stores they use, and how completion is detected. It's a frozen dataclass — pure data, no behavior.

```python
PipelineSpec(
    exchange=RMQExchangeConfig(name="jobs", type="fanout"),
    workers={"parser": WorkerSpec(...), "chunker": WorkerSpec(...), ...},
    result_collections=["parsed_documents", "chunks", "embeddings"],
    reference_collection="chunks",
    completion_collection="embeddings",
    final_data_type="embedded_document",
)
```

- `exchange` is the single `RMQExchangeConfig` (`type` is `fanout`, `topic`, or `direct`) all workers consume from and publish to. It's pipeline topology, so it lives here in the spec — `config.yaml` holds only per-environment infra (hosts, credentials, prefetch). The support workers (job-status, retry, publication) observe the pipeline through it — directly for `fanout`/`topic`, or through a fanout *observer exchange* the framework derives automatically for `direct`, so all three types are supported with no extra wiring. Multi-exchange deployments are deferred — see [`warren/docs/routing.md`](../docs/routing.md).
- `workers` maps a worker type name (string) to its `WorkerSpec`. The type name determines the RabbitMQ queue name (`{exchange}.{worker_type}`).
- `publication` is an optional `PublishSpec` for the publication worker's document routing. The publication launcher forwards its `route_func` to the runner. `None` keeps the exchange-based defaults; static `route` is not supported here.
- `final_data_type` is the message type that signals a document is fully processed. The `JobStatusWorker` uses this to detect completion and mark jobs as done in the job store.
- `result_collections`, `reference_collection`, `completion_collection` — currently used only by the E2E test's `check_completion.py` polling script (count-comparison heuristic). Not used by any framework component. These should be moved out of `PipelineSpec` into E2E-specific config in a future cleanup (see TODOs).

### WorkerSpec

A `WorkerSpec` describes one worker type — what it needs and how to build it:

```python
WorkerSpec(
    collections={"read": "chunks", "write": "embeddings"},
    factory=create_embedder,
    binding_keys=(),  # required for topic/direct, ignored on fanout
    publish=PublishSpec(),  # None = no downstream data (terminal)
    needs_document_fetcher=False,
    needs_document_store=False,
)
```

- `collections` maps roles to MongoDB collection names. Workers typically have a "read" collection (upstream results to consume) and a "write" collection (where this worker stores its own processing results). The runner creates a `DefaultResultsStore` per role and passes them to the factory via `ctx.stores["read"]`, `ctx.stores["write"]`, etc. Some workers have additional roles (e.g. the embedder reads from "chunks", "summaries", and "item_metadata").
- `factory` is an async callable `(WorkerFactoryContext) -> MessageConsumerInterface`. It creates and returns the worker instance. See [Defining a pipeline](#defining-a-pipeline).
- `binding_keys` contains queue binding patterns, for example `("input.*", "retry.#")`. Topic/direct require non-empty keys; fanout ignores them. `binding_key` remains a constructor alias for one key.
- `publish` is a `PublishSpec(route=None, route_func=None)` describing how the worker publishes its result to the pipeline exchange, or `None` if it publishes nothing downstream (terminal — there is no separate `terminal` flag). On `fanout`, leave `route`/`route_func` unset; on `topic`/`direct`, set one (e.g. `route_func=MessageFieldRouter()` to route by `data_type`).
- `needs_document_fetcher` — if `True`, the runner builds a `CachedDocumentFetcher` (with path, GCS, S3, and HTTP(S) resolvers — the claim-check pattern: messages carry a location, workers resolve bytes on demand, Redis caches them) and passes it as `ctx.get_document_func`. (Note: there is an open design question about whether this should be the factory's responsibility instead of the runner's — see TODOs.)
- `needs_document_store` — if `True`, the runner creates a `MongoDBDocumentStore` on the `documents` collection and passes it as `ctx.document_store`. (Same design note as above.)

### WorkerFactoryContext

The runner creates a `WorkerFactoryContext` and passes it to each factory function. It bundles everything the factory might need:

```python
@dataclass(frozen=True)
class WorkerFactoryContext:
    worker_name: str  # unique instance name
    worker_type: str  # the spec key; must be passed to the worker
    stores: dict[str, ResultsStoreInterface]  # pre-built stores per role
    mongo_client: AsyncMongoClient  # for creating additional stores
    redis_client: Redis  # for creating additional stores
    database_name: str  # MongoDB database name
    accepts: frozenset[str]  # declared input data_types (from the spec)
    produces: str | None  # declared output data_type
    get_document_func: GetDocumentFunc | None  # when needs_document_fetcher=True
    document_store: DocumentStoreInterface | None  # when needs_document_store=True
```

The `mongo_client`, `redis_client`, and `database_name` fields are passed through so factories can construct specialised stores (e.g. `BinaryResultsStore` for raw HTML bytes) beyond the standard `DefaultResultsStore` instances that the runner creates from `collections`.

### RuntimeConfig

Infrastructure settings loaded from YAML:

```yaml
rabbitmq:
  # Exchange definitions live in the pipeline spec (topology), not here.
  connection:
    host: localhost
    port: 5672
    login: guest
    password: ${RABBITMQ_PASSWORD}
    heartbeat: 600          # seconds; unset keeps aiormq's 60
  consumer:
    prefetch_count: 4
    on_shutdown_timeout: 30.0
    max_deliveries: 10      # dead-letter after N broker deliveries (default 10); null = unbounded
    redelivery_delay: 5     # seconds before a counted redelivery is replayed
    queue_arguments: null   # e.g. {x-queue-type: quorum}; forwarded verbatim

documents:
  cache_ttl_seconds: 86400
results:
  cache_ttl_seconds: 3600

retry:
  enabled: true
  collection_name: retries
  policy:                   # RetryConfig: defaults and caps for soft-failure retries
    max_delay_cap: 900

health:                     # on by default
  enabled: true
  port: 8080
  consumer_lost_grace_s: 60

mongodb:
  host: localhost
  port: 27017
  database: my_pipeline

redis:
  host: localhost
  port: 6379
```

All fields have sensible defaults. Load via `RuntimeConfig.from_yaml("config.yaml")`.

Optional `retention.job_records_ttl_seconds` and
`retention.job_records_max_age_seconds` control MongoDB job record expiry.
Both default to `null`. See [Job stores](../docs/job_stores.md) for index fields,
setup behavior and custom factory wiring.

The worker serves `GET /ready` (200 while it holds a live consumer on an
unblocked connection, else 503) and `GET /live` (200 while the process runs)
on `health.port`. When the consumer is lost while the connection is alive for
longer than `health.consumer_lost_grace_s`, the worker exits non-zero so the
orchestrator restarts it; a blocked or reconnecting connection is waited out.

## Logging

Every runtime script logs to stderr as text. Two environment variables change that:

- `WARREN_LOG_FORMAT=json` writes one JSON object per line: `ts`, `level`,
  `logger`, `message`, any fields passed with `extra=`, and `error` with the
  exception type and traceback.
- `WARREN_LOG_CONFIG=/path/logging.yaml` applies a standard
  `logging.config.dictConfig` file (JSON or YAML) instead, for a host that
  brings its own formatter. `--debug` then has no effect, and
  `disable_existing_loggers` defaults to false so warren's loggers keep writing.

Keep secrets in environment variables. `from_yaml` expands `${VAR}` in string
values, including lists, after parsing YAML. An unset variable raises an error
naming it. Expansion is not recursive; values are not parsed as YAML again.

```yaml
mongodb:
  uri: ${MONGODB_URI}
  database: my_pipeline
  max_pool_size: 20
  server_selection_timeout_ms: 5000
redis:
  url: ${REDIS_URL}
  max_connections: 20
  socket_timeout: 5.0
```

`mongodb.uri` and `redis.url` take precedence over their `host`/`port` fields.
MongoDB also accepts `username`, `password`, `auth_source`, and `tls` (default
`false`). Explicit options override URI options; omitted options preserve driver
or URI defaults. `database` still selects the runtime's database.

Redis also accepts `username`, `password`, `db` (default `0`), and `ssl` (default
`false`). Use `rediss://` for TLS with a URL. URL options take precedence over
separate fields, following redis-py; `ssl: true` also enables TLS for `redis://`.
Pool limits and timeouts default to `null`, preserving driver defaults. MongoDB's
timeout is in milliseconds; Redis's is in seconds.

Passwords and connection strings use `SecretStr`, so config representations hide
their contents. Reference environment variables for these fields in YAML.

Startup checks the pubsub connection, then pings MongoDB and Redis. Configure
bounded exponential backoff when services may still be starting:

```yaml
startup:
  attempts: 5
  initial_delay_seconds: 1.0
  max_delay_seconds: 30.0
```

Defaults are one attempt, a one-second initial delay and a 30-second delay cap.
Each failed attempt closes its connections and logs a warning. The next attempt
recreates all three connections; delays double up to the cap, including a cap on
the first delay. Exhaustion raises the last error. The `memory` backend skips
store connections and startup retries. Driver timeouts apply within each attempt;
this policy bounds attempts and delays, not total startup time.

**Three reuse modes:**

1. **Defaults + YAML override** (most common) — start from defaults, override what you need in the YAML file. Fields you omit keep their defaults.
2. **Programmatic override** — construct `RuntimeConfig(rabbitmq=..., mongodb=...)` directly in Python. Useful for tests or embedded use.
3. **Subclass** — extend `RuntimeConfig` with additional fields for your deployment. Unknown fields are rejected, including in nested config sections.

### DefaultWorkerRunner

The runner that wires everything together. Given a `RuntimeConfig` and a `WorkerSpec`, it:

1. Creates infrastructure connections (MongoDB, Redis, and the pubsub backend)
2. Builds `ResultsStoreInterface` instances from `collections`
3. Optionally creates a `CachedDocumentFetcher` and/or `DocumentStoreInterface`
4. Calls the factory function with a `WorkerFactoryContext`
5. Creates the worker publisher and a consumer manager with `binding_keys` through `warren.runtime.backends`.
6. Runs the consumer until `SIGINT`/`SIGTERM`
7. Tears down everything on shutdown

You rarely instantiate `DefaultWorkerRunner` directly — the launcher scripts handle that. But understanding what it does helps when debugging or writing custom runners.

## In-process backend

Set `backend: memory` to run a whole pipeline in one process without RabbitMQ,
Kafka, MongoDB or Redis. It needs no extra to install and no `memory:` config
section. Set `health.enabled: false` so the runners do not try to bind the same
health port.

`DefaultWorkerRunner`, `JobStatusWorkerRunner` and `RetryWorkerRunner` accept an
optional `infra=` parameter to share one `RuntimeInfra`. The caller owns shared
infrastructure and closes it after the runners finish. On this backend,
`RuntimeInfra.mongo_client` / `redis_client` and the corresponding
`WorkerFactoryContext` fields are `None`; use the injected stores instead.

`warren.runtime.in_process` provides `create_in_process_runners` to build the
pipeline and support runners with shared infrastructure and a
`MemoryStoreRegistry`, and `run_in_process` to run them together. Its optional
`until` callable starts once every runner is consuming: publish messages there
and return when the job is done.

This backend supports one process and one event loop only. `RetryWorker`
schedules retries with in-process timers. State is not persisted, and queues
are unbounded. See [`warren/docs/memory.md`](../docs/memory.md) for the usage
pattern and limits, and [`examples/rag/run_local.py`](../../examples/rag/run_local.py)
for a complete example.

## Consumer limits

RabbitMQ uses `rabbitmq.consumer.concurrency`, Kafka uses
`kafka.consumer.concurrency`, and memory uses `memory.concurrency`.
The default is `null`, preserving existing behavior: RabbitMQ limits handlers
to `prefetch_count`, while Kafka and memory process one at a time. RabbitMQ
prefetch zero remains unlimited when concurrency is unset.
An explicit concurrency must be at least one and sets the handler limit.
RabbitMQ sets prefetch to `max(prefetch_count, concurrency or 0)`.
Kafka currently rejects values above one to preserve offset commit ordering.
Handlers must support concurrent calls when the effective limit exceeds one.

Each section also accepts `handler_timeout_seconds` (positive seconds or
`null`, which disables the deadline). Expiry produces a soft failure and uses
the existing retry limits. A synchronous handler runs in an executor thread;
timeout cannot terminate that thread, so it retains its concurrency slot until
it finishes.

Health responses include `in_flight_handlers`. The `/live` endpoint returns
503 if a handler in the latest health sample has run longer than twice its
timeout, including handlers that suppress cancellation.

For memory pipelines, `create_in_process_runners(..., instances={"transform": 2})`
creates two instances named `transform-0` and `transform-1`. Each instance
has its own concurrency limit and shares the worker type's queue and stores.
Unspecified worker types get one instance.

## Defining a pipeline

### Convention

A pipeline lives in a directory with at least two files:

```
my_pipeline/
    pipeline_spec.py    # PipelineSpec definition
    config.yaml         # RuntimeConfig for this deployment
```

`pipeline_spec.py` exports a `PIPELINE` variable of type `PipelineSpec`. The launcher scripts find it by convention (the variable name `PIPELINE` and the filename `pipeline_spec.py` are both defaults that can be overridden via CLI flags).

### Factory functions

Each worker module owns a `create(ctx: WorkerFactoryContext)` factory function. This keeps construction logic next to the worker class and avoids a monolithic spec file:

```python
# my_pipeline/workers/parser_worker.py


class ParserWorker(FilteringWorkerBase):
    """The worker class — processing logic."""

    ...


async def create(ctx: WorkerFactoryContext) -> ParserWorker:
    """Factory for the pipeline spec."""
    from my_pipeline.processors import HtmlProcessor, PdfProcessor

    html_processor = HtmlProcessor(default_backend="trafilatura")
    pdf_processor = PdfProcessor()

    return ParserWorker(
        worker_name=ctx.worker_name,
        worker_type=ctx.worker_type,
        processors=[html_processor, pdf_processor],
        get_document_func=ctx.get_document_func,
        write_store=ctx.stores["write"],
    )
```

Pass `worker_type=ctx.worker_type` in every factory, and accept `worker_type` in
the worker's constructor so it reaches the base class. The runner refuses to
start a worker whose `type` is not its key in `PipelineSpec.workers`: the
job-status worker identifies a producer by that key, so results from any other
type would not count towards job completion.

The pipeline spec then references these factories via lazy-import wrappers:

```python
# my_pipeline/pipeline_spec.py

from warren.runtime import PipelineSpec, PublishSpec, WorkerFactoryContext, WorkerSpec
from warren.common import MessageConsumerInterface
from warren.pubsub.rabbitmq.config import RMQExchangeConfig

async def _create_parser(ctx: WorkerFactoryContext) -> MessageConsumerInterface:
    from my_pipeline.workers.parser_worker import create
    return await create(ctx)

PIPELINE = PipelineSpec(
    exchange=RMQExchangeConfig(name="jobs", type="fanout"),
    workers={
        "parser": WorkerSpec(
            collections={"write": "parsed_documents"},
            factory=_create_parser,
            publish=PublishSpec(),
            needs_document_fetcher=True,
        ),
        ...
    },
    ...
)
```

**Why lazy wrappers?** Different Docker images install different pip packages. A parser image has `pymupdf` but not `kubernetes`; a vectordb-provisioning image has `kubernetes` but not `pymupdf`. If the spec imported all worker modules at module level, every image would need every dependency. Lazy wrappers ensure a worker module only loads when that worker type actually starts.

### Environment-driven configuration

Workers that need external services (LLM endpoints, API keys, K8s parameters) read from environment variables inside their factory functions — not from `RuntimeConfig`. This keeps `RuntimeConfig` focused on infrastructure and lets Helm/Docker inject per-pod configuration:

```python
async def create(ctx: WorkerFactoryContext) -> EmbedderWorker:
    import os

    api_key = os.environ["OPENAI_API_KEY"]
    ...
```

### S3-compatible object storage

The default `s3` resolver, installed with the `warren[s3]` extra, builds its
boto3 client from two environment variables:

| Variable | Purpose |
| --- | --- |
| `S3_ENDPOINT_URL` | Endpoint of the object storage, for example `http://localhost:9000` for MinIO or a provider-specific regional endpoint. Leave unset to use AWS S3. |
| `S3_REGION` | Region used for request signing. Set the provider's region; a local MinIO accepts any value, such as `eu-west-1`. |

```bash
export S3_ENDPOINT_URL=http://localhost:9000
export S3_REGION=eu-west-1

python -m runtime_scripts.start_worker \
    --pipeline-spec ./my_pipeline \
    --worker-type parser \
    --config-file ./my_pipeline/config.yaml \
    --worker-name parser-1
```

Both variables are read once, when `create_default_resolvers()` builds the
client, so export them before the worker process starts. Locations are then
addressed as usual, for example `s3://documents/report.pdf`.

## Running workers

Warren provides launcher scripts in `runtime_scripts/`. These handle config loading, worker name generation, error handling, and the setup/run/teardown lifecycle.

### Standard workers: `start_worker.py`

Starts any worker type defined in a `PipelineSpec`:

```bash
# From the project root:
python -m runtime_scripts.start_worker \
    --pipeline-spec ./my_pipeline \
    --worker-type parser \
    --config-file ./my_pipeline/config.yaml \
    --worker-name parser-1
```

`--pipeline-spec` resolution is flexible:
- **Directory** — looks for `pipeline_spec.py` inside, loads `PIPELINE`
- **File** — loads the file, uses `PIPELINE` (or append `:VAR_NAME`)
- **Dotted module** — `my.module` or `my.module:CUSTOM_VAR`
- **Omitted** — defaults to `./pipeline/pipeline_spec.py:PIPELINE`

`--worker-type` must match a key in `PipelineSpec.workers`.

`--worker-name` is optional — auto-generates `{worker_type}-{uuid8}` if omitted.

### Publication worker: `start_job_publication_worker.py`

The publication worker is special: it consumes job-submission messages that describe which documents to process (metadata, URLs, file paths). For each document in the submission, the publication worker loads and caches the document bytes, registers it in the document store (assigning a stable `doc_id` and recording its storage location), and publishes a message to the exchange with the document ID so that downstream workers can find and load the document for processing. Because the loading, registration, and message format are application-specific (file vs. URL, metadata schemas, adapter logic), it takes a `--publisher-factory` flag:

```bash
python -m runtime_scripts.start_job_publication_worker \
    --publisher-factory my_pipeline.publishers.factory:create_multi_type_publisher \
    --config-file ./my_pipeline/config.yaml
```

The factory function must match the `DocumentsPublisherFactoryFunc` protocol — it receives `(publisher, infra, config, worker_name)` and returns a `JobDocumentsPublisher`. See `warren/jobs/publishing/job_publication_worker_runner.py` for details.

For custom publication routing through the standard launcher, set `publication`
on your `PipelineSpec`, using the same `PublishSpec` as processing workers:

```python
from warren.pubsub.routing import LANE_FIELD, MessageFieldRouter
from warren.runtime import PipelineSpec, PublishSpec

PIPELINE = PipelineSpec(
    # ... existing exchange, workers, and completion settings ...
    publication=PublishSpec(
        route_func=MessageFieldRouter(prefix_field=LANE_FIELD, default_prefix="bulk"),
    ),
)
```

The router receives each document message built by the documents publisher.
Omitting `publication` (or setting it to `None`) keeps the default: no routing key
on fanout, or routing by `data_type` on topic/direct. An explicit publication spec
requires `route_func` on topic/direct; static `route` is not supported.
Applications constructing `JobPublicationWorkerRunner` directly can pass
`route_func` to its constructor. This option affects document
publication only; the worker still consumes job submissions on the observer
exchange.

### Support workers

These don't process documents — they support the pipeline:

```bash
# Job status tracking (completion detection, progress bars)
python -m runtime_scripts.start_job_status_worker \
    --config-file ./my_pipeline/config.yaml

# Retry management (soft-failure re-delivery with backoff)
python -m runtime_scripts.start_retry_worker \
    --config-file ./my_pipeline/config.yaml
```

Both use the same `--config-file` and `--worker-name` flags as `start_worker.py`.

### All launchers share

- `--config-file` — path to `RuntimeConfig` YAML
- `--worker-name` — unique instance name (auto-generated if omitted)
- `--debug` — enables DEBUG logging (default: INFO)
- Three-phase error handling with `summarize_exception_chain`
- Graceful shutdown on `SIGINT`/`SIGTERM`

## Custom runners

`DefaultWorkerRunner` handles the common case. When it doesn't fit, you have two options:

### Subclass with hooks

`DefaultWorkerRunner` exposes two override hooks:

```python
class MyRunner(DefaultWorkerRunner):
    def _create_resolvers(self):
        """Add custom document resolvers (path, GCS, S3, and HTTP(S) ship built in)."""
        resolvers = super()._create_resolvers()
        resolvers["azure"] = my_azure_blob_resolver
        return resolvers

    def _wrap_worker(self, worker, spec):
        """Intercept the worker after factory creation (e.g. for instrumentation)."""
        return MyInstrumentationWrapper(worker)
```

Use via the `--runner` flag:

```bash
python -m runtime_scripts.start_worker \
    --pipeline-spec ./my_pipeline \
    --worker-type parser \
    --runner my_pipeline.runners:MyRunner
```

### Fully custom runner

For workers that don't fit the `DefaultWorkerRunner` model (different lifecycle, different infrastructure), subclass `WorkerRunnerBase` directly and write your own launcher script. The `JobPublicationWorkerRunner` is an example — it manages its own publisher creation lifecycle.

## Project layout

```
my_project/
├── warren/                     # Framework library
│   ├── common.py               # Shared types, exceptions
│   ├── workers/                # Worker base classes, runners
│   ├── pubsub/                 # Transport abstractions + RabbitMQ/Kafka impls
│   ├── storage/                # Storage abstractions + MongoDB/Redis impl
│   ├── jobs/                   # Job publication, status tracking
│   ├── retry_management/       # Retry worker + runner
│   ├── runtime/                # RuntimeConfig, DefaultWorkerRunner, PipelineSpec
│   └── exceptions.py           # WarrenError hierarchy
│
├── runtime_scripts/            # Launcher scripts (NOT in the warren package)
│   ├── lib/                    # Shared launcher utilities
│   ├── start_worker.py         # Generic worker launcher
│   ├── start_job_publication_worker.py
│   ├── start_job_status_worker.py
│   ├── start_retry_worker.py
│   └── purge_queues.py         # Queue cleanup utility
│
├── my_pipeline/                # Your application pipeline
│   ├── pipeline_spec.py        # PipelineSpec definition
│   ├── config.yaml             # RuntimeConfig for this deployment
│   ├── workers/                # Worker classes + create() factories
│   ├── processors/             # Processing logic (parsing, chunking, etc.)
│   └── publishers/             # Publication worker factory
│
├── examples/                   # Runnable example pipelines
│   ├── exchanges/              # One pipeline, three exchange types (synthetic)
│   └── rag/                    # Real PDFs → chunks → OpenAI embeddings
│
└── tests/                      # Unit + integration tests
```

**Why are `runtime_scripts/` separate from `warren/`?** The scripts are deployment artifacts, not library code. They depend on warren but aren't part of its API. When warren becomes its own pip package, consumers clone the scripts and adapt them — they're templates, not imports.

**Why is the pipeline separate from warren?** Warren is the framework; a pipeline is an application of it. Warren provides `FilteringWorkerBase`, `DefaultWorkerRunner`, `PipelineSpec` and the infrastructure wiring. Your pipeline provides the workers, processors, and factories that do the actual document processing. Multiple independent pipelines can use the same warren library, each with their own worker types, stores, and deployment configuration.
