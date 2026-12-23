"""Document store filters (`query`, and the `expected` of `update_if` and `delete`) take flat equality only."""

import asyncio

import pytest

from tests.storage.results.doubles import MongoClient
from warren.storage.document_store.memory import MemoryDocumentStore
from warren.storage.document_store.mongodb import MongoDBDocumentStore


def _mongo_store() -> tuple[MongoDBDocumentStore, MongoClient]:
    mongo = MongoClient()
    mongo.rows = [{"_id": "a", "doc_id": "a", "job_id": "j1"}, {"_id": "b", "doc_id": "b", "job_id": "j2"}]
    return MongoDBDocumentStore(mongo, database_name="db", collection_name="docs"), mongo


def _memory_store() -> MemoryDocumentStore:
    store = MemoryDocumentStore(collection_name="docs", doc_id_field="doc_id")

    async def fill() -> None:
        await store.insert({"doc_id": "a", "job_id": "j1"})
        await store.insert({"doc_id": "b", "job_id": "j2"})

    asyncio.run(fill())
    return store


async def _collect(store, params: dict) -> list[dict]:
    return [doc async for doc in store.query(params)]


OPERATOR_FILTERS = [
    {"job_id": {"$ne": None}},
    {"job_id": {"$regex": ".*"}},
    {"$where": "true"},
    {"$or": [{"job_id": "j1"}, {"job_id": "j2"}]},
    {"doc_id": "a", "job_id": {"$exists": True}},
]


@pytest.mark.parametrize("params", OPERATOR_FILTERS)
def test_mongodb_query_refuses_operators_before_reaching_the_collection(params: dict) -> None:
    store, mongo = _mongo_store()

    with pytest.raises(ValueError, match="flat equality only"):
        asyncio.run(_collect(store, params))
    assert mongo.query_calls == 0


@pytest.mark.parametrize("params", OPERATOR_FILTERS)
def test_memory_query_refuses_operators(params: dict) -> None:
    with pytest.raises(ValueError, match="flat equality only"):
        asyncio.run(_collect(_memory_store(), params))


def test_mongodb_query_passes_flat_equality_through() -> None:
    store, mongo = _mongo_store()

    docs = asyncio.run(_collect(store, {"job_id": "j1", "doc_id": "a"}))

    assert [doc["doc_id"] for doc in docs] == ["a"]
    assert mongo.query_calls == 1


def test_mongodb_query_with_an_empty_filter_returns_everything() -> None:
    store, _ = _mongo_store()

    docs = asyncio.run(_collect(store, {}))

    assert sorted(doc["doc_id"] for doc in docs) == ["a", "b"]


@pytest.mark.parametrize("expected", OPERATOR_FILTERS)
def test_mongodb_update_if_refuses_operators_in_expected(expected: dict) -> None:
    store, _ = _mongo_store()

    with pytest.raises(ValueError, match="update_if supports flat equality only"):
        asyncio.run(store.update_if("a", {"job_id": "j9"}, expected=expected))


@pytest.mark.parametrize("expected", OPERATOR_FILTERS)
def test_mongodb_delete_refuses_operators_in_expected(expected: dict) -> None:
    store, _ = _mongo_store()

    with pytest.raises(ValueError, match="delete supports flat equality only"):
        asyncio.run(store.delete("a", expected=expected))


@pytest.mark.parametrize("expected", OPERATOR_FILTERS)
def test_memory_update_if_and_delete_refuse_operators_in_expected(expected: dict) -> None:
    store = _memory_store()

    with pytest.raises(ValueError, match="flat equality only"):
        asyncio.run(store.update_if("a", {"job_id": "j9"}, expected=expected))
    with pytest.raises(ValueError, match="flat equality only"):
        asyncio.run(store.delete("a", expected=expected))


def test_memory_update_if_and_delete_still_match_on_flat_equality() -> None:
    store = _memory_store()

    assert asyncio.run(store.update_if("a", {"job_id": "j9"}, expected={"job_id": "j1"})) is True
    assert asyncio.run(store.update_if("a", {"job_id": "j0"}, expected={"job_id": "j1"})) is False
    assert asyncio.run(store.delete("a", expected={"job_id": "j9"})) is True
    assert asyncio.run(store.delete("b", expected=None)) is True
