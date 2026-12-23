# Threat model

This page is for reviewers and contributors. It says what warren protects, what it leaves to the application that
deploys it, and what a change must not break. It describes the code on `main`.

## What the code is

Warren is a library and a set of worker entry points. Workers consume JSON messages from RabbitMQ, Kafka or an
in-process memory backend, run application handlers, write results to MongoDB and Redis, and publish references
downstream. Messages carry references; payload bytes are resolved through `CachedDocumentFetcher` and the resolvers
in `warren/storage/documents/`. Support workers track job status and schedule retries.

The assets are the payloads and results in MongoDB and Redis, the job status ledger, the files, buckets and URLs
the resolvers can reach, and the connection credentials in `RuntimeConfig`.

## Actors

| Actor | What they control |
|---|---|
| The deployer | The processes, the YAML config and environment, the pipeline spec, the handlers, the broker, MongoDB, Redis, the network. Trusted. |
| A job publisher | The messages it publishes: `job_id`, `doc_id`, `scope`, `data`, document locations. Trusted by the framework; the deployer decides who may publish. |
| A handler author | The code of each worker. Runs with every credential the process has. Trusted. |
| An attacker who controls content | The bytes of a document or a response from a URL, and any value an upstream application copied into a message from its users. |

## Trust boundaries and what the deployer must do

1. **The broker is the trust boundary.** Warren does not authenticate or sign messages. Anyone who can publish to
   an exchange or topic can start work, report failures and complete jobs. The deployer restricts broker access
   and validates user input before it becomes a message.
2. **Scopes are not authorisation.** A scope (`warren/storage/scoping.py`, `warren/docs/scoping.md`) separates
   storage to prevent accidental reads and to allow erasure. Each worker holds credentials for every scope, and a
   message names its own scope. Isolation between mutually distrusting parties needs separate deployments.
3. **Document locations are followed as given.** The deployer chooses which resolvers exist and where locations
   come from. If a location can carry a user's value, the deployer validates it first. Warren does not restrict
   which hosts a `url` location names; a deployer that needs that wraps the client with
   `build_client(transport=...)`.
4. **Credentials come from config.** `RuntimeConfig.from_yaml` (`warren/runtime/config.py`) reads YAML with
   `yaml.safe_load`, expands `${NAME}` from the environment and rejects unknown keys. Connection URIs and
   passwords are `SecretStr`. The S3, GCS and HTTP resolvers use the ambient credentials of their client
   libraries (for S3, `S3_ENDPOINT_URL` and `S3_REGION` select the endpoint).
5. **The health endpoint is unauthenticated.** It binds `0.0.0.0` by default (`warren/workers/health.py`) and
   reports status and in-flight handler counts. The deployer keeps the port off untrusted networks.

## Threats and controls

| Threat | Control | Where |
|---|---|---|
| Path traversal through a `path` location | `path` is registered only when `documents.path_base_dir` is set; absolute paths, `..` and symlinks that resolve outside the base directory raise `DocumentNotFoundError` | `warren/storage/documents/resolvers.py`, `warren/runtime/runner.py` (`create_default_resolvers`) |
| An unknown or unwanted location type | Locations are a pydantic discriminated union; a type without a registered resolver raises `UnknownLocationTypeError` | `location.py`, `fetcher.py` |
| Code execution from a message | Bodies are decoded with `json.loads`; no pickle or YAML in the message path | `warren/pubsub/*/consumer.py` |
| Malformed framework fields | `validate_message` requires dict bodies and data, string `job_id` and `doc_id` without line separators, valid retry metadata, and no envelope cycles; a failure rejects the message | `warren/workers/messages.py` |
| Poison messages | `consumer.max_deliveries` dead-letters a message after that many broker deliveries (default 10; `null` is unbounded) | `warren/pubsub/rabbitmq/config.py`, `.../aio_pika/consumer.py` |
| Oversized responses and redirect loops through a `url` location | At most 5 redirects, followed without reading their bodies; the body is streamed and capped at `HTTP_MAX_BYTES` (256 MiB) of decoded bytes, with `gzip` and `deflate` decompressed in bounded steps and other encodings refused | `warren/storage/documents/resolve_http.py` |
| Credentials carried to another host by a redirect | Redirect hops are sent without re-applying the client's auth; `Authorization` stays within the origin, as in httpx | `resolve_http.py` (`_send_following_redirects`) |
| Presigned URL signatures in logs | Resolver errors name a URL as `scheme://host[:port]/path` only | `resolve_http.py` |
| Operator injection into MongoDB | `query`, and the `expected` filter of `update_if` and `delete`, accept flat equality only: a `$` key or a dict value raises `ValueError` | `warren/storage/document_store/interface.py`, `mongodb.py`, `memory.py` |
| Unbounded retries | A worker's requested retry count is capped by `retry.max_retries_cap`; delays by `max_delay_cap` | `warren/_retry_policy.py`, `warren/pubsub/common.py` |
| Stale or crossed cache entries | Fetcher keys include `job_id` when given (`doc:{doc_id}:{job_id}`); scoped keys start with `s:<scope>:` | `fetcher.py`, `scoping.py` |
| Malformed scope values | Scopes must match `^[a-z0-9][a-z0-9-]{0,39}$`; a missing required or malformed scope is a hard failure | `scoping.py` |
| Leaked credentials in config dumps | `SecretStr` for URIs and passwords | `warren/runtime/config.py`, `warren/pubsub/rabbitmq/config.py` |

## Known gaps

- The Kafka consumer has no delivery count: a message whose offset was never committed is redelivered without
  limit after a crash or rebalance.

## Out of scope

- Authentication and authorisation of publishers. That is the broker's and the deployer's.
- Malicious handlers, pipeline specs or config chosen by the deployer. `runtime_scripts` import the modules the
  spec names, by design.
- Anyone with direct access to the broker, MongoDB, Redis or the host.
- Parsing risks inside application handlers (PDF parsers, OCR), except in the examples' own code.

## What a reviewer should flag

- A change to `_read_confined` or `resolve_path` that reads before the confinement check, drops the symlink
  resolution, or registers `path` without a base directory.
- A new resolver that accepts `file://`, local sockets or arbitrary schemes, or reads without size or time limits.
- Message fields passed into a MongoDB filter, update or `query(params)` without type checks: `doc_id` and
  `job_id` are checked strings, other `data` keys are not.
- Pickle, `yaml.load`, `eval` or dynamic imports driven by message content.
- A scope, `job_id` or `doc_id` used in a Redis key or database name without the existing validation.
- A retry or redelivery path that can loop without a cap, or that resets the attempt count.
- Credentials as plain `str` in config models, or connection URIs and presigned URLs written to logs.
- A change that binds a new listener on all interfaces by default.
- Docs or code that describe scopes as a security boundary.
