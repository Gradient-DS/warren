"""The example pipelines run to a completed job under the runtime.

Guards the contract between the examples and the job-status worker: every
worker's ``origin.type`` must be its key in ``PipelineSpec.workers``, or its
results are not counted and the job never completes.
"""

import asyncio
from importlib import import_module

import pytest

from examples.exchanges.data import FAKE_DOCUMENTS
from warren.constants import PUBLISHER_ORIGIN_TYPE
from warren.pubsub.routing import observer_route_func
from warren.runtime import backends
from warren.runtime.config import RuntimeConfig
from warren.runtime.in_process import create_in_process_runners, run_in_process
from warren.runtime.infrastructure import close_runtime_infrastructure, create_runtime_infrastructure
from warren.runtime.spec import PipelineSpec, WorkerFactoryContext
from warren.storage.memory_registry import MemoryStoreRegistry
from warren.workers.health import HealthConfig


_WAIT_SECONDS = 10.0


async def _run_job(pipeline: PipelineSpec) -> tuple[bool, dict[str, int]]:
    config = RuntimeConfig(backend="memory", health=HealthConfig(enabled=False))
    infra = await create_runtime_infrastructure(config)
    stores = MemoryStoreRegistry()
    try:
        runners = await create_in_process_runners(config, pipeline, infra=infra, stores=stores)
        job_store = stores.job_store()
        job_id = await job_store.create_job(
            final_data_type=pipeline.final_data_type,
            num_documents=len(FAKE_DOCUMENTS),
            metadata={},
        )

        async def publish_and_wait() -> None:
            publisher = backends.create_publisher(
                config,
                infra.pubsub_connection_manager,
                exchange=pipeline.exchange,
                route_func=observer_route_func(pipeline.exchange),
            )
            await publisher.setup()
            for doc_id in FAKE_DOCUMENTS:
                await publisher(
                    {
                        "data_type": "pdf_document",
                        "data": {"doc_id": doc_id, "path": f"/synthetic/{doc_id}.pdf"},
                        "job_id": job_id,
                        "origin": {"type": PUBLISHER_ORIGIN_TYPE, "name": "test-publisher"},
                    }
                )
            deadline = asyncio.get_running_loop().time() + _WAIT_SECONDS
            while asyncio.get_running_loop().time() < deadline:
                if (await job_store.get_status(job_id))["completed"]:
                    return
                await asyncio.sleep(0.02)

        await run_in_process(runners, until=publish_and_wait)
        status = await job_store.get_status(job_id)
        stages = await stores.job_results_store().get_stage_counts(job_id)
        return bool(status["completed"]), {stage["data_type"]: stage["succeeded"] for stage in stages}
    finally:
        await close_runtime_infrastructure(infra)


@pytest.mark.parametrize("exchange_type", ["fanout", "topic"])
def test_exchange_example_completes_its_job(exchange_type: str) -> None:
    pipeline = import_module(f"examples.exchanges.{exchange_type}.pipeline_spec").PIPELINE

    completed, succeeded = asyncio.run(_run_job(pipeline))

    assert completed
    assert succeeded == {
        "pdf_document": 4,
        "markdown_document": 4,
        "text_chunks": 4,
        "embedded_document": 4,
    }


def test_rag_example_workers_take_their_spec_key_as_type(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "not-a-real-key")
    pipeline = import_module("examples.rag.pipeline_spec").PIPELINE

    async def worker_types() -> dict[str, str]:
        stores = MemoryStoreRegistry()
        types = {}
        for worker_type, spec in pipeline.workers.items():
            context = WorkerFactoryContext(
                worker_name=f"{worker_type}-0",
                worker_type=worker_type,
                stores={role: await stores.results_store(collection) for role, collection in spec.collections.items()},
                mongo_client=None,
                redis_client=None,
                database_name="unused",
            )
            types[worker_type] = (await spec.factory(context)).type
        return types

    types = asyncio.run(worker_types())

    assert types == {worker_type: worker_type for worker_type in pipeline.workers}
