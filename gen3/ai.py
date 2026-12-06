import logging
from collections.abc import AsyncIterator, Iterable
from typing import Any

import backoff
import httpx
from cdislogging import get_logger

from gen3.auth import Gen3Auth
from gen3.file import decode_vector_base64
from gen3.utils import DEFAULT_BACKOFF_SETTINGS

logger = get_logger(__name__)

# default limits of the Gen3 Embeddings API. Operators can change them per deployment
MAX_EMBEDDINGS_PER_REQUEST = 1000
MAX_EMBEDDING_IDS_PER_REQUEST = 1000
DEFAULT_PAGE_SIZE = 100
MAX_PAGE_SIZE = 1000

DEFAULT_TIMEOUT_SECONDS = 60.0


def _is_not_retryable(error: Exception) -> bool:
    """
    Whether a failed request would fail the same way if retried.

    Network errors, rate limiting, and server errors are worth retrying. Any other
    error status means the request itself was rejected.
    """
    if isinstance(error, httpx.HTTPStatusError):
        status_code = error.response.status_code
        return status_code < 500 and status_code != 429
    return False


RETRY_SETTINGS = {**DEFAULT_BACKOFF_SETTINGS, "giveup": _is_not_retryable}


def _search_body(
    input: Iterable[float],
    top_k: int,
    min_value: float | None,
    max_value: float | None,
    distance_metric: str,
    filters: dict[str, str] | None,
) -> dict[str, Any]:
    """
    Build the JSON body for a search request.

    Raises:
        TypeError: If input is text, which the API doesn't support yet
    """
    if isinstance(input, str):
        raise TypeError("Text search is not supported yet. Provide a query vector.")

    body = {
        "input": [float(value) for value in input],
        "top_k": top_k,
        "distance_metric": distance_metric,
    }
    if min_value is not None:
        body["min_value"] = min_value
    if max_value is not None:
        body["max_value"] = max_value
    if filters is not None:
        body["filters"] = filters

    return body


class EmbeddingsClient:
    """
    Client for interacting with the gen3_embeddings API.

    For local:

    ```python
        auth = Gen3Auth(refresh_file="credentials.json")
        embeddings_client = EmbeddingsClient(
            auth=auth,
            endpoint="localhost:4143",
            api_prefix="",
        )
    ```

    """

    def __init__(
        self,
        auth: Gen3Auth,
        endpoint: str | None = None,
        api_prefix: str = "ai",
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ):
        """
        Initialize the embedding client.

        Args:
            auth (Gen3Auth): auth provider for the Gen3 instance
            endpoint (str): Gen3 endpoint, defaults to the one in `auth`
            api_prefix (str): path after the domain for the AI services
            timeout (float): seconds to wait on each request. Large batches of large
                vectors can take a while to send and store
        """
        # prefer provided endpoint and fallback on one in creds
        endpoint = endpoint or auth.endpoint or ""
        endpoint = endpoint.strip("/")

        if not endpoint.endswith(api_prefix):
            endpoint += "/" + api_prefix

        self.endpoint = endpoint.rstrip("/")
        self.timeout = timeout
        self._auth = auth

    def _get_headers(self) -> dict[str, str]:
        """Get headers for API requests."""
        auth_token = self._auth.get_access_token()

        if not auth_token:
            logger.warning(f"No auth token could be obtained.")

        headers = {}
        if auth_token:
            headers["Authorization"] = f"Bearer {auth_token}"

        return headers

    @backoff.on_exception(backoff.expo, httpx.HTTPError, **RETRY_SETTINGS)
    async def _request(self, method: str, path: str, **kwargs) -> httpx.Response:
        """
        Send a request to the API, retrying on network errors, rate limiting, and server errors.

        Args:
            method (str): HTTP method
            path (str): path after the API endpoint, starting with `/`
            **kwargs: passed to `httpx.AsyncClient.request`, e.g. `json` and `params`

        Returns:
            httpx.Response: the successful response

        Raises:
            httpx.HTTPError: If the request fails
        """
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            response = await client.request(
                method,
                f"{self.endpoint}{path}",
                headers=self._get_headers(),
                **kwargs,
            )
        response.raise_for_status()
        return response

    async def create_collection(
        self,
        collection_name: str,
        dimensions: int,
        description: str | None = None,
        vector_type: str | None = None,
    ) -> dict[str, Any]:
        """
        Create a new vectorstore collection.

        Args:
            collection_name (str): Name of the collection to create
            dimensions (int): Number of dimensions for embeddings
            description (str): Optional description for the collection
            vector_type (str): `vector` (float32) or `halfvec` (float16). Defaults to
                `halfvec` above 2000 dimensions, since pgvector can't index `vector`
                columns that large, and `vector` otherwise

        Returns:
            Response from the API

        Raises:
            httpx.HTTPError: If the request fails
        """
        payload = {
            "collection_name": collection_name,
            "dimensions": dimensions,
        }

        if vector_type is None and dimensions > 2000:
            vector_type = "halfvec"
        if vector_type:
            payload["vector_type"] = vector_type

        if description:
            payload["description"] = description

        response = await self._request("POST", "/vectorstore/collections", json=payload)
        return response.json()

    async def get_collection(
        self, collection_name: str, counts: bool = False
    ) -> dict[str, Any]:
        """
        Get a single vectorstore collection.

        Args:
            collection_name (str): Name of the collection
            counts (bool): Whether to include `available_embeddings_count`. This counts
                every embedding you can read, so it can be slow for large collections

        Returns:
            Collection information

        Raises:
            httpx.HTTPError: If the request fails, including a 404 if the collection doesn't exist
        """
        response = await self._request(
            "GET",
            f"/vectorstore/collections/{collection_name}",
            params={"counts": str(counts).lower()},
        )
        return response.json()

    async def list_collections(
        self, counts: bool = False, page_size: int = DEFAULT_PAGE_SIZE
    ) -> list[dict[str, Any]]:
        """
        List all vectorstore collections you have access to, following every page.

        Args:
            counts (bool): Whether to include `available_embeddings_count` for each collection.
                This counts every embedding you can read, so it can be slow for large collections
            page_size (int): Number of collections to request per page

        Returns:
            List of collection information

        Raises:
            httpx.HTTPError: If the request fails
        """
        collections = []
        page = 1

        while page:
            response = await self._request(
                "GET",
                "/vectorstore/collections",
                params={
                    "page": page,
                    "page_size": page_size,
                    "counts": str(counts).lower(),
                },
            )
            response_json = response.json()
            collections.extend(response_json.get("collections", []))
            page = response_json.get("next_page")

        return collections

    async def update_collection(
        self, collection_name: str, description: str
    ) -> dict[str, Any]:
        """
        Update the description of a vectorstore collection. The name, dimensions, and
        vector type of a collection can't be changed.

        Args:
            collection_name (str): Name of the collection
            description (str): New description for the collection

        Returns:
            The collection after the update

        Raises:
            httpx.HTTPError: If the request fails
        """
        response = await self._request(
            "PATCH",
            f"/vectorstore/collections/{collection_name}",
            json={"description": description},
        )
        return response.json()

    async def delete_collection(self, collection_name: str) -> None:
        """
        Delete a vectorstore collection and every embedding in it.

        Args:
            collection_name (str): Name of the collection to delete

        Raises:
            httpx.HTTPError: If the request fails
        """
        # 204 on success, so no body
        await self._request("DELETE", f"/vectorstore/collections/{collection_name}")

    async def create_embeddings(
        self,
        collection_name: str,
        embeddings_with_metadata: list[dict],
        authz: str | None = None,
        ai_model: str | None = None,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        """
        Create and add embeddings to an existing collection.

        Args:
            collection_name (str): Name of the collection to add embeddings to
            embeddings_with_metadata (list[dict]): List of dictionaries containing the embedding
                and metadata. At most MAX_EMBEDDINGS_PER_REQUEST per request
            authz (str): Optional authz resource path applied to every embedding in the request.
                The service defaults to the collection's own path when omitted.
            ai_model (str): Optional AI model name
            overwrite (bool): Whether to overwrite existing embeddings (PUT instead of POST).
                Items with an `embedding_id` replace that existing embedding

        Returns:
            Response from the API

        Raises:
            ValueError: If an item in embeddings_with_metadata sets its own `authz`
            httpx.HTTPError: If the request fails
        """
        # the API only takes authz per request, and silently ignores it on an item
        if any(item.get("authz") for item in embeddings_with_metadata):
            raise ValueError(
                "authz cannot be set per embedding. Pass `authz` to apply it to the "
                "whole request, and send embeddings with different authz in separate requests."
            )

        params = {}
        if ai_model:
            params["ai_model"] = ai_model

        body = {"embeddings": embeddings_with_metadata}
        if authz:
            body["authz"] = authz

        response = await self._request(
            "PUT" if overwrite else "POST",
            f"/vectorstore/collections/{collection_name}/embeddings",
            json=body,
            params=params,
        )
        return response.json()

    async def get_embedding(
        self, collection_name: str, embedding_id: str
    ) -> dict[str, Any]:
        """
        Get a single embedding.

        Args:
            collection_name (str): Name of the collection the embedding is in
            embedding_id (str): UUID of the embedding

        Returns:
            The embedding, with its vector as a list of floats

        Raises:
            httpx.HTTPError: If the request fails, including a 404 if the embedding doesn't exist
        """
        response = await self._request(
            "GET",
            f"/vectorstore/collections/{collection_name}/embeddings/{embedding_id}",
        )
        return response.json()

    async def update_embedding(
        self,
        collection_name: str,
        embedding_id: str,
        embedding: Iterable[float] | None = None,
        metadata: dict | None = None,
        authz: str | None = None,
    ) -> dict[str, Any]:
        """
        Update a single embedding. Only the fields provided are changed.

        Args:
            collection_name (str): Name of the collection the embedding is in
            embedding_id (str): UUID of the embedding
            embedding (Iterable[float]): Replacement vector, e.g. a list or numpy array.
                Must match the collection's dimensions
            metadata (dict): Replacement metadata
            authz (str): New authz resource path. You need `update` on the new path

        Returns:
            The embedding after the update

        Raises:
            ValueError: If none of embedding, metadata, or authz are provided
            httpx.HTTPError: If the request fails
        """
        body = {}
        if embedding is not None:
            body["embedding"] = [float(value) for value in embedding]
        if metadata is not None:
            body["metadata"] = metadata
        if authz is not None:
            body["authz"] = authz

        if not body:
            raise ValueError("Provide at least one of: embedding, metadata, authz")

        response = await self._request(
            "PUT",
            f"/vectorstore/collections/{collection_name}/embeddings/{embedding_id}",
            json=body,
        )
        return response.json()

    async def delete_embedding(self, collection_name: str, embedding_id: str) -> None:
        """
        Delete a single embedding.

        Args:
            collection_name (str): Name of the collection the embedding is in
            embedding_id (str): UUID of the embedding

        Raises:
            httpx.HTTPError: If the request fails, including a 404 if the embedding doesn't exist
        """
        # 204 on success, so no body
        await self._request(
            "DELETE",
            f"/vectorstore/collections/{collection_name}/embeddings/{embedding_id}",
        )

    async def list_embeddings(
        self,
        collection_name: str,
        page: int = 1,
        page_size: int = DEFAULT_PAGE_SIZE,
        exclude_info: bool = False,
    ) -> dict[str, Any]:
        """
        List one page of embeddings in a collection. Use `iter_embeddings` to go
        through the whole collection.

        Args:
            collection_name (str): Name of the collection
            page (int): Page number, starting from 1
            page_size (int): Number of embeddings per page, at most MAX_PAGE_SIZE
            exclude_info (bool): If True, omit info block in response to reduce payload size

        Returns:
            The page: `embeddings`, plus `next_page` which is None on the last page

        Raises:
            httpx.HTTPError: If the request fails
        """
        response = await self._request(
            "GET",
            f"/vectorstore/collections/{collection_name}/embeddings",
            params={
                "page": page,
                "page_size": page_size,
                "exclude_info": str(exclude_info).lower(),
            },
        )
        return response.json()

    async def iter_embeddings(
        self,
        collection_name: str,
        page_size: int = MAX_PAGE_SIZE,
        exclude_info: bool = False,
    ) -> AsyncIterator[dict[str, Any]]:
        """
        Iterate over every embedding in a collection, one page at a time.

        ```python
            async for embedding in embeddings_client.iter_embeddings("my-collection"):
                ...
        ```

        Args:
            collection_name (str): Name of the collection
            page_size (int): Number of embeddings to request per page, at most MAX_PAGE_SIZE
            exclude_info (bool): If True, omit info block in response to reduce payload size

        Yields:
            Each embedding, with its vector as a list of floats

        Raises:
            httpx.HTTPError: If a request fails
        """
        page = 1
        while page:
            response_json = await self.list_embeddings(
                collection_name,
                page=page,
                page_size=page_size,
                exclude_info=exclude_info,
            )
            for embedding in response_json.get("embeddings", []):
                yield embedding
            page = response_json.get("next_page")

    async def get_embeddings_bulk(
        self,
        embedding_ids: Iterable[str],
        collection_name: str | None = None,
        exclude_info: bool = False,
    ) -> dict[str, Any]:
        """
        Get many embeddings by UUID directly from the API, without needing indexed GUIDs.

        IDs that don't resolve, or that you can't read, are left out of the result. Requests
        are split into batches of MAX_EMBEDDING_IDS_PER_REQUEST.

        Args:
            embedding_ids (Iterable[str]): UUIDs of the embeddings
            collection_name (str): Collection the embeddings are in. If omitted, they can be in
                any collection, and the collections they came from are included in the result
            exclude_info (bool): If True, omit info block in response to reduce payload size

        Returns:
            `embeddings`: list of embeddings in the order requested. Each has its `vector` decoded
                into a numpy array of the collection's precision, and its `input_index` into
                `embedding_ids`
            `collections`: the collections the embeddings came from, if no collection_name was given

        Raises:
            httpx.HTTPError: If a request fails
        """
        embedding_ids = [str(embedding_id) for embedding_id in embedding_ids]
        if collection_name:
            path = f"/vectorstore/collections/{collection_name}/embeddings/bulk"
        else:
            path = "/embeddings/bulk"

        embeddings = []
        collections_by_id = {}

        for start in range(0, len(embedding_ids), MAX_EMBEDDING_IDS_PER_REQUEST):
            batch = embedding_ids[start : start + MAX_EMBEDDING_IDS_PER_REQUEST]
            response = await self._request(
                "POST",
                path,
                json=batch,
                params={"exclude_info": str(exclude_info).lower()},
            )
            response_json = response.json()

            for embedding in response_json.get("embeddings", []):
                embedding["vector"] = decode_vector_base64(
                    embedding.pop("vector_base64"), embedding["precision"]
                )
                if embedding.get("input_index") is not None:
                    embedding["input_index"] += start
                embeddings.append(embedding)

            for collection in response_json.get("collections") or []:
                collections_by_id[collection["id"]] = collection

        result = {"embeddings": embeddings}
        if not collection_name:
            result["collections"] = list(collections_by_id.values())

        return result

    async def search_in_collection(
        self,
        collection_name: str,
        input: Iterable[float],
        top_k: int = 10,
        min_value: float | None = None,
        max_value: float | None = None,
        distance_metric: str = "cosine_similarity",
        filters: dict[str, str] | None = None,
        ai_model: str | None = None,
        exclude_info: bool = False,
    ) -> dict[str, Any]:
        """
        Search a collection for the embeddings nearest to a query vector.

        Args:
            collection_name (str): Name of the collection to search
            input (Iterable[float]): Query vector, e.g. a list or numpy array. Must match the
                collection's dimensions. The API doesn't support text queries yet
            top_k (int): Maximum number of results
            min_value (float): Only return results scoring at least this
            max_value (float): Only return results scoring at most this
            distance_metric (str): `cosine_similarity`, `cosine_distance`, `l2_distance`,
                `l1_distance`, or `inner_product`. Smaller is closer for every metric except
                `cosine_similarity`
            filters (dict[str, str]): Only return embeddings whose metadata has these values
            ai_model (str): Optional AI model name
            exclude_info (bool): If True, omit info block in each result

        Returns:
            `embeddings`: results nearest first, each with its `value` under `distance_metric`
            `collections`: the collection searched

        Raises:
            httpx.HTTPError: If the request fails
        """
        params = {"exclude_info": str(exclude_info).lower()}
        if ai_model:
            params["ai_model"] = ai_model

        body = _search_body(
            input=input,
            top_k=top_k,
            min_value=min_value,
            max_value=max_value,
            distance_metric=distance_metric,
            filters=filters,
        )

        response = await self._request(
            "POST",
            f"/vectorstore/collections/{collection_name}/search",
            json=body,
            params=params,
        )
        return response.json()

    async def search_across_collections(
        self,
        input: Iterable[float],
        collections: list[str] | None = None,
        top_k: int = 10,
        min_value: float | None = None,
        max_value: float | None = None,
        distance_metric: str = "cosine_similarity",
        filters: dict[str, str] | None = None,
        ai_model: str | None = None,
        vector_type: str = "vector",
        exclude_info: bool = False,
    ) -> dict[str, Any]:
        """
        Search several collections for the embeddings nearest to a query vector.

        Only collections with the query vector's dimensions and the given vector_type are
        searched.

        Args:
            input (Iterable[float]): Query vector, e.g. a list or numpy array. The API doesn't
                support text queries yet
            collections (list[str]): Names of the collections to search. If omitted, searches
                every collection you have access to
            top_k (int): Maximum number of results
            min_value (float): Only return results scoring at least this
            max_value (float): Only return results scoring at most this
            distance_metric (str): `cosine_similarity`, `cosine_distance`, `l2_distance`,
                `l1_distance`, or `inner_product`. Smaller is closer for every metric except
                `cosine_similarity`
            filters (dict[str, str]): Only return embeddings whose metadata has these values
            ai_model (str): Optional AI model name
            vector_type (str): `vector` or `halfvec`. A search only covers collections of one type
            exclude_info (bool): If True, omit info block in each result

        Returns:
            `embeddings`: results nearest first, each with its `value` under `distance_metric`
            `collections`: the collections the results came from

        Raises:
            httpx.HTTPError: If the request fails
        """
        params = {
            "vector_type": vector_type,
            "exclude_info": str(exclude_info).lower(),
        }
        if ai_model:
            params["ai_model"] = ai_model
        if collections:
            params["collections"] = ",".join(collections)

        body = _search_body(
            input=input,
            top_k=top_k,
            min_value=min_value,
            max_value=max_value,
            distance_metric=distance_metric,
            filters=filters,
        )

        response = await self._request(
            "POST", "/vectorstore/search", json=body, params=params
        )
        return response.json()


class LocalEmbeddingClient:
    """
    Client for local embedding generation using sentence-transformers.
    """

    def __init__(self, model_name: str = "all-MiniLM-L6-v2"):
        """
        Initialize the local embedding client.

        Args:
            model_name (str): Name of the sentence-transformers model to use
        """
        # lazy load. moved from top-level to avoid extensive loading at module load
        # b/c we're lazy loading, we need to explicitly set the log level for this module
        from sentence_transformers import SentenceTransformer

        logging.getLogger("sentence_transformers").setLevel(logger.level)

        self.model = SentenceTransformer(model_name)
        self.dimensions = self.model.get_embedding_dimension()
        logger.info(f"Loaded model: {model_name} (dimensions: {self.dimensions})")

    def embed(
        self,
        texts_with_metadata: list[dict],
        keep_original_text: bool = True,
        show_progress_bar: bool = False,
    ) -> list:
        """
        Generate embeddings for a list of texts.

        Args:
            texts_with_metadata (list[dict]): List of text strings to embed w/ metadata
            keep_original_text (bool): Whether to keep the original text, as `text` in the metadata

        Returns:
            list of objects with embedding and metadata
        """
        texts = [item["text"] for item in texts_with_metadata]

        embeddings = self.model.encode(
            texts, convert_to_numpy=True, show_progress_bar=show_progress_bar
        ).tolist()

        # we can only have an embedding with metadata in the final output, so
        # if we need to keep the original text, move it to the metadata
        if keep_original_text:
            for item in texts_with_metadata:
                item["metadata"].update({"text": item["text"]})
                del item["text"]

        # each item matches an entry in the JSON body for bulk creation of embeddings,
        # plus `authz` for the manifest. The API takes authz per request, not per item
        embeddings_with_metadata = [
            {
                "embedding": embedding,
                "metadata": text_with_metadata["metadata"],
                "authz": text_with_metadata.get("authz", ""),
            }
            for embedding, text_with_metadata in zip(embeddings, texts_with_metadata)
        ]

        return embeddings_with_metadata
