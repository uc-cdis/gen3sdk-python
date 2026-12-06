"""
Tests for the Gen3 AI clients in `gen3.ai`.
"""

import asyncio
import base64
import json
import struct
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import numpy
import pytest

from gen3.ai import EmbeddingsClient, LocalEmbeddingClient
from gen3.file import decode_vector_base64

REAL_ASYNC_CLIENT = httpx.AsyncClient


class MockApi:
    """
    Records requests to the API and answers them with queued responses, or an
    empty 200 when none are queued.
    """

    def __init__(self):
        self.requests = []
        self.responses = []
        self.client_kwargs = []

    def respond(self, *responses):
        self.responses.extend(responses)

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.responses:
            return self.responses.pop(0)
        return httpx.Response(200, json={"embeddings": []})

    def client(self, **kwargs):
        self.client_kwargs.append(kwargs)
        return REAL_ASYNC_CLIENT(transport=httpx.MockTransport(self.handler), **kwargs)


@pytest.fixture
def mock_api():
    """
    Patch httpx.AsyncClient in gen3.ai so requests go to a MockApi, and skip retry waits.
    """
    api = MockApi()
    with patch("gen3.ai.httpx.AsyncClient", api.client), patch(
        "backoff._async.asyncio.sleep", new=AsyncMock()
    ):
        yield api


@pytest.fixture
def embeddings_client():
    auth = MagicMock()
    auth.get_access_token.return_value = "token"
    return EmbeddingsClient(auth=auth, endpoint="http://localhost:4142", api_prefix="")


def _vector_base64(vector, precision):
    dtype = {"float16": "<f2", "float32": "<f4"}[precision]
    return base64.urlsafe_b64encode(
        numpy.asarray(vector, dtype=dtype).tobytes()
    ).decode()


def test_requests_use_timeout_and_auth(embeddings_client, mock_api):
    embeddings_client.timeout = 12.5
    asyncio.run(embeddings_client.get_collection("test_collection"))

    assert mock_api.client_kwargs == [{"timeout": 12.5}]
    assert mock_api.requests[0].headers["Authorization"] == "Bearer token"


def test_create_collection_vector_type(embeddings_client, mock_api):
    """
    Tests that large collections default to halfvec, and an explicit vector_type wins.
    """
    asyncio.run(embeddings_client.create_collection("small", 384))
    asyncio.run(embeddings_client.create_collection("large", 4096))
    asyncio.run(
        embeddings_client.create_collection("large_vector", 4096, vector_type="vector")
    )

    bodies = [json.loads(request.content) for request in mock_api.requests]
    assert "vector_type" not in bodies[0]
    assert bodies[1]["vector_type"] == "halfvec"
    assert bodies[2]["vector_type"] == "vector"


def test_get_collection(embeddings_client, mock_api):
    mock_api.respond(httpx.Response(200, json={"id": 1, "collection_name": "c"}))

    collection = asyncio.run(embeddings_client.get_collection("c", counts=True))

    assert collection["id"] == 1
    request = mock_api.requests[0]
    assert request.url.path == "/vectorstore/collections/c"
    assert request.url.params["counts"] == "true"


def test_list_collections_follows_pages(embeddings_client, mock_api):
    mock_api.respond(
        httpx.Response(200, json={"collections": [{"id": 1}], "next_page": 2}),
        httpx.Response(200, json={"collections": [{"id": 2}], "next_page": None}),
    )

    collections = asyncio.run(embeddings_client.list_collections(page_size=1))

    assert collections == [{"id": 1}, {"id": 2}]
    assert [request.url.params["page"] for request in mock_api.requests] == ["1", "2"]
    assert mock_api.requests[0].url.params["page_size"] == "1"


def test_update_collection(embeddings_client, mock_api):
    mock_api.respond(httpx.Response(200, json={"id": 1, "description": "new"}))

    asyncio.run(embeddings_client.update_collection("c", description="new"))

    request = mock_api.requests[0]
    assert request.method == "PATCH"
    assert request.url.path == "/vectorstore/collections/c"
    assert json.loads(request.content) == {"description": "new"}


def test_create_embeddings_sends_authz_in_body(embeddings_client, mock_api):
    """
    Tests that authz is sent once for the whole request, where the API reads it.
    """
    asyncio.run(
        embeddings_client.create_embeddings(
            collection_name="test_collection",
            embeddings_with_metadata=[{"embedding": [0.1, 0.2], "metadata": {}}],
            authz="/programs/a",
        )
    )

    assert len(mock_api.requests) == 1
    request = mock_api.requests[0]
    assert request.method == "POST"
    assert request.url.path == "/vectorstore/collections/test_collection/embeddings"
    assert json.loads(request.content) == {
        "embeddings": [{"embedding": [0.1, 0.2], "metadata": {}}],
        "authz": "/programs/a",
    }


def test_create_embeddings_omits_authz_by_default(embeddings_client, mock_api):
    asyncio.run(
        embeddings_client.create_embeddings(
            collection_name="test_collection",
            embeddings_with_metadata=[{"embedding": [0.1], "metadata": {}}],
            overwrite=True,
        )
    )

    request = mock_api.requests[0]
    assert request.method == "PUT"
    assert "authz" not in json.loads(request.content)


def test_create_embeddings_rejects_per_item_authz(embeddings_client, mock_api):
    """
    Tests that authz on an item raises instead of being silently ignored by the API.
    """
    with pytest.raises(ValueError, match="authz cannot be set per embedding"):
        asyncio.run(
            embeddings_client.create_embeddings(
                collection_name="test_collection",
                embeddings_with_metadata=[
                    {"embedding": [0.1], "metadata": {}, "authz": "/programs/a"}
                ],
            )
        )

    assert mock_api.requests == []


def test_get_embedding(embeddings_client, mock_api):
    mock_api.respond(httpx.Response(200, json={"embedding_id": "e1", "vector": [0.1]}))

    embedding = asyncio.run(embeddings_client.get_embedding("c", "e1"))

    assert embedding["embedding_id"] == "e1"
    assert mock_api.requests[0].url.path == "/vectorstore/collections/c/embeddings/e1"


def test_update_embedding_sends_only_given_fields(embeddings_client, mock_api):
    mock_api.respond(httpx.Response(200, json={"embedding_id": "e1"}))

    asyncio.run(
        embeddings_client.update_embedding(
            "c", "e1", embedding=numpy.array([0.5, 0.25], dtype=numpy.float32)
        )
    )

    request = mock_api.requests[0]
    assert request.method == "PUT"
    assert request.url.path == "/vectorstore/collections/c/embeddings/e1"
    assert json.loads(request.content) == {"embedding": [0.5, 0.25]}


def test_update_embedding_requires_a_field(embeddings_client, mock_api):
    with pytest.raises(ValueError, match="at least one"):
        asyncio.run(embeddings_client.update_embedding("c", "e1"))

    assert mock_api.requests == []


def test_delete_embedding(embeddings_client, mock_api):
    mock_api.respond(httpx.Response(204))

    asyncio.run(embeddings_client.delete_embedding("c", "e1"))

    request = mock_api.requests[0]
    assert request.method == "DELETE"
    assert request.url.path == "/vectorstore/collections/c/embeddings/e1"


def test_list_embeddings_params(embeddings_client, mock_api):
    asyncio.run(
        embeddings_client.list_embeddings(
            "test_collection", page=3, page_size=50, exclude_info=True
        )
    )

    params = mock_api.requests[0].url.params
    assert params["page"] == "3"
    assert params["page_size"] == "50"
    assert params["exclude_info"] == "true"


def test_iter_embeddings_follows_pages(embeddings_client, mock_api):
    mock_api.respond(
        httpx.Response(
            200,
            json={
                "embeddings": [{"embedding_id": "e1"}, {"embedding_id": "e2"}],
                "next_page": 2,
            },
        ),
        httpx.Response(
            200, json={"embeddings": [{"embedding_id": "e3"}], "next_page": None}
        ),
    )

    async def collect():
        return [
            embedding["embedding_id"]
            async for embedding in embeddings_client.iter_embeddings("c", page_size=2)
        ]

    assert asyncio.run(collect()) == ["e1", "e2", "e3"]
    assert [request.url.params["page"] for request in mock_api.requests] == ["1", "2"]


def test_get_embeddings_bulk_decodes_vectors(embeddings_client, mock_api):
    """
    Tests that bulk vectors are decoded at each collection's precision, and that the
    collections the embeddings came from are returned.
    """
    mock_api.respond(
        httpx.Response(
            200,
            json={
                "embeddings": [
                    {
                        "embedding_id": "e1",
                        "vector_base64": _vector_base64([0.5, -1.25], "float16"),
                        "precision": "float16",
                        "input_index": 0,
                    },
                    {
                        "embedding_id": "e2",
                        "vector_base64": _vector_base64([0.1, 0.2, 0.3], "float32"),
                        "precision": "float32",
                        "input_index": 1,
                    },
                ],
                "collections": [{"id": 1}, {"id": 2}],
            },
        )
    )

    result = asyncio.run(embeddings_client.get_embeddings_bulk(["e1", "e2"]))

    request = mock_api.requests[0]
    assert request.url.path == "/embeddings/bulk"
    assert json.loads(request.content) == ["e1", "e2"]

    first, second = result["embeddings"]
    assert "vector_base64" not in first
    assert first["vector"].dtype == numpy.float16
    assert first["vector"].tolist() == [0.5, -1.25]
    assert second["vector"].dtype == numpy.float32
    assert numpy.allclose(second["vector"], [0.1, 0.2, 0.3])
    assert result["collections"] == [{"id": 1}, {"id": 2}]


def test_get_embeddings_bulk_batches_requests(embeddings_client, mock_api):
    """
    Tests that more IDs than one request allows are split, with input_index still
    pointing into the full list.
    """
    embedding_ids = [f"e{index}" for index in range(1500)]
    vector_base64 = _vector_base64([0.5], "float32")
    mock_api.respond(
        httpx.Response(
            200,
            json={
                "embeddings": [
                    {
                        "embedding_id": "e999",
                        "vector_base64": vector_base64,
                        "precision": "float32",
                        "input_index": 999,
                    }
                ],
                "count": 1,
            },
        ),
        httpx.Response(
            200,
            json={
                "embeddings": [
                    {
                        "embedding_id": "e1000",
                        "vector_base64": vector_base64,
                        "precision": "float32",
                        "input_index": 0,
                    }
                ],
                "count": 1,
            },
        ),
    )

    result = asyncio.run(
        embeddings_client.get_embeddings_bulk(embedding_ids, collection_name="c")
    )

    assert [len(json.loads(request.content)) for request in mock_api.requests] == [
        1000,
        500,
    ]
    assert mock_api.requests[0].url.path == "/vectorstore/collections/c/embeddings/bulk"
    assert [embedding["input_index"] for embedding in result["embeddings"]] == [
        999,
        1000,
    ]
    assert "collections" not in result


def test_decode_vector_base64_is_little_endian():
    encoded = base64.urlsafe_b64encode(struct.pack("<2f", 1.5, -2.0)).decode()

    assert decode_vector_base64(encoded.rstrip("="), "float32").tolist() == [1.5, -2.0]

    with pytest.raises(ValueError, match="Unsupported vector precision"):
        decode_vector_base64(encoded, "float64")


def test_search_in_collection(embeddings_client, mock_api):
    asyncio.run(
        embeddings_client.search_in_collection(
            "c",
            input=numpy.array([0.5, 0.25]),
            top_k=3,
            filters={"model": "hist"},
            exclude_info=True,
        )
    )

    request = mock_api.requests[0]
    assert request.url.path == "/vectorstore/collections/c/search"
    assert request.url.params["exclude_info"] == "true"
    assert json.loads(request.content) == {
        "input": [0.5, 0.25],
        "top_k": 3,
        "distance_metric": "cosine_similarity",
        "filters": {"model": "hist"},
    }


def test_search_across_collections(embeddings_client, mock_api):
    asyncio.run(
        embeddings_client.search_across_collections(
            input=[0.5],
            collections=["a", "b"],
            vector_type="halfvec",
            min_value=0.1,
        )
    )

    request = mock_api.requests[0]
    assert request.url.path == "/vectorstore/search"
    assert request.url.params["collections"] == "a,b"
    assert request.url.params["vector_type"] == "halfvec"
    assert json.loads(request.content)["min_value"] == 0.1


def test_search_rejects_text(embeddings_client, mock_api):
    with pytest.raises(TypeError, match="Text search is not supported"):
        asyncio.run(embeddings_client.search_in_collection("c", input="some text"))

    assert mock_api.requests == []


@pytest.mark.parametrize("status_code", [429, 500, 503])
def test_retries_retryable_errors(embeddings_client, mock_api, status_code):
    mock_api.respond(httpx.Response(status_code), httpx.Response(200, json={"id": 1}))

    collection = asyncio.run(embeddings_client.get_collection("c"))

    assert collection == {"id": 1}
    assert len(mock_api.requests) == 2


@pytest.mark.parametrize("status_code", [400, 401, 403, 404, 422])
def test_does_not_retry_client_errors(embeddings_client, mock_api, status_code):
    mock_api.respond(httpx.Response(status_code))

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(embeddings_client.get_collection("c"))

    assert len(mock_api.requests) == 1


@pytest.mark.parametrize("keep_original_text", [True, False])
def test_local_embedding_client_keep_text(keep_original_text):
    """
    Tests that the original text ends up in the metadata only when asked to keep it.
    """
    local_client = LocalEmbeddingClient.__new__(LocalEmbeddingClient)
    local_client.model = MagicMock()
    local_client.model.encode.return_value = numpy.array([[0.1, 0.2]])

    result = local_client.embed(
        [{"text": "some text", "metadata": {"file": "a.md"}}],
        keep_original_text=keep_original_text,
    )

    assert result[0]["embedding"] == [0.1, 0.2]
    if keep_original_text:
        assert result[0]["metadata"] == {"file": "a.md", "text": "some text"}
    else:
        assert result[0]["metadata"] == {"file": "a.md"}
