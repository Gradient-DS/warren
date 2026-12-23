from typing import Protocol, Union

from collections.abc import AsyncGenerator

from warren.storage.exceptions import (
    ResourceAlreadyExistsError,
    ResourceNotFoundError,
)


# Type alias for index specification (single field or composite)
IndexSpec = Union[str, tuple[str, ...]]  # noqa: UP007  # runtime type alias


class DocumentNotFoundError(ResourceNotFoundError):
    """No document with the given ID exists in the document store.

    Raised by document stores. Resolvers and the fetcher raise a different
    class, ``warren.storage.documents.DocumentNotFoundError``. A handler that
    catches one class does not catch the other.
    """


class DocumentAlreadyExistsError(ResourceAlreadyExistsError):
    pass


def _require_flat_equality(params: dict, operation: str) -> None:
    """Refuse a filter that is not plain ``field -> value`` equality.

    Filter values often come from message payloads; a backend that reads
    ``$``-keys or nested dicts as operators would let such a value widen
    the match. ``operation`` names the caller in the error, such as
    ``"MongoDBDocumentStore.update_if"``.

    :raises ValueError: On a key starting with ``$`` or a dict value.
    """
    for field, value in params.items():
        if field.startswith("$") or isinstance(value, dict):
            msg = f"{operation} supports flat equality only, got {field!r}: {value!r}"
            raise ValueError(msg)


class DocumentStoreInterface(Protocol):
    """Async document store interface.

    All I/O methods are async — implementations must use non-blocking drivers
    (e.g., pymongo.AsyncMongoClient) to avoid blocking the event loop.

    Accessor methods (get_document_type, get_doc_id_field) are sync because
    they return stored config values with no I/O.
    """

    async def insert(self, doc: dict, overwrite_existing: bool = False) -> str:
        """Insert a document into the document store and return its ID.

        :param doc: Document to insert.
        :param overwrite_existing: Allow overwrite of existing document if True.

        :return: Document ID.

        :raises DocumentAlreadyExistsError: If overwrite_existing is False and
            the document has the same ID or the same values for a unique index
            as a stored document.
        :raises ValueError: If the ID is empty, or is not a valid ObjectId
            when doc_id_field is "_id".
        """
        ...

    async def upsert_many(self, docs: list[dict]) -> list[str | None]:
        """Replace rows by unique key, returning IDs where the backend provides them."""
        ...

    async def update(self, doc_id: str, updates: dict) -> None:
        """Update document with document id with given updates.

        :param doc_id: Document ID.
        :param updates: Fields to set. Fields that are not named stay as they
            are. Use top-level keys only: a dotted key is a nested path on
            MongoDB and a literal key in memory.

        :raises DocumentNotFoundError: if document id does not exist.
        """
        ...

    async def update_if(self, doc_id: str, updates: dict, *, expected: dict) -> bool:
        """Atomically set fields only when the stored values match.

        :param expected: Field values required for the update, as a flat
            equality filter like ``query``'s. A missing field matches None.
            Conditions are combined with the document ID.
        :return: Whether a matching document was updated; never inserts.

        :raises ValueError: If a key of ``expected`` starts with ``$`` or a
            value is a dict.
        """
        ...

    async def exists(
        self,
        doc_id: str,
    ) -> bool:
        """Check if document id exists.

        :param doc_id: Document ID.

        :return: True if document id exists.
        """
        ...

    async def get_document(
        self,
        doc_id: str,
    ) -> dict:
        """Get document with document id.

        :param doc_id: Document ID.

        :return: Document dict.

        :raises DocumentNotFoundError: if document id does not exist.
        """
        ...

    def query(self, params: dict, *, sort_by: str | None = None) -> AsyncGenerator[dict, None]:
        """Query document store.

        Returns an async generator — callers use ``async for doc in store.query(params)``.

        :param params: Flat equality filter: field -> value; no operators.
            A document matches when every field equals its value.
        :param sort_by: Optional field to sort by in ascending order.

        :return: Async generator of documents found.

        :raises ValueError: If a key starts with ``$`` or a value is a dict.
        """
        ...

    async def delete(
        self,
        doc_id: str,
        *,
        expected: dict | None = None,
    ) -> bool:
        """Delete a document by its ID.

        :param doc_id: Document ID.
        :param expected: Additional field values required for deletion, as a
            flat equality filter like ``query``'s.

        :return: True if document existed and was deleted, False if
            it was not found or expected values did not match.

        :raises ValueError: If a key of ``expected`` starts with ``$`` or a
            value is a dict.
        """
        ...

    def get_document_type(self) -> str:
        """Returns the document type identifier for this store.

        :return: Document type identifier (e.g., collection name).
        """
        ...

    def get_doc_id_field(self) -> str:
        """Returns the field name used for document IDs.

        :return: Field name containing document IDs.
        """
        ...

    async def has_unique_index(self, index_spec: IndexSpec) -> bool:
        """Check if a unique index exists on the given field(s).

        :param index_spec: Single field name or tuple of field names for composite index.

        :return: True if a unique index exists on exactly these fields.
        """
        ...
