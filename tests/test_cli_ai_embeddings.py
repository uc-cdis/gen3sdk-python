"""
Tests for the embeddings commands for:
`gen3 ai embeddings ...`.
"""

import csv
import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx

from gen3.cli.ai.embeddings import _get_collection_id_and_name
from gen3.cli.ai.main import ai


def _created_embeddings_response(embeddings_with_metadata, authz):
    """
    Build a create embeddings API response echoing back the request.
    """
    return {
        "embeddings": [
            {
                "embedding_id": f"id-{index}",
                "vector": item["embedding"],
                "info": {
                    "collection_id": 1,
                    "authz": authz or "/vectorstore/collections/test_collection",
                    "metadata": item["metadata"],
                    "self": f"/vectorstore/collections/test_collection/embeddings/id-{index}",
                },
            }
            for index, item in enumerate(embeddings_with_metadata)
        ]
    }


def _write_manifest(path, header, rows):
    with open(path, "w") as file:
        writer = csv.writer(file, delimiter="\t")
        writer.writerow(header)
        writer.writerows(rows)


@patch("gen3.cli.ai.embeddings._get_collection_id_and_name")
@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_publish_embeddings_success(
    patched_embeddings_client, patched_get_collection_id, runner, tmp_path, mock_ctx_obj
):
    """
    Tests successful publication of embeddings from a manifest file.

    Note: tmp_path is a pytest built-in fixture
    """
    mocked_embeddings_client = AsyncMock()
    mocked_embeddings_client.create_embeddings.side_effect = (
        lambda **kwargs: _created_embeddings_response(
            kwargs["embeddings_with_metadata"], kwargs["authz"]
        )
    )
    patched_embeddings_client.return_value = mocked_embeddings_client
    patched_get_collection_id.return_value = 1, "test_collection"

    manifest_file = tmp_path / "embeddings.tsv"
    mock_json_metadata = json.dumps({"key": "value"})
    _write_manifest(
        manifest_file,
        ["embedding", "collection_name", "other_data", "mock_json_metadata"],
        [
            [
                json.dumps([0.1, 0.2, 0.3]),
                "test_collection",
                "foobar",
                mock_json_metadata,
            ]
        ],
    )

    result = runner.invoke(
        ai,
        [
            "embeddings",
            "publish",
            str(manifest_file),
            "--default-collection",
            "test_collection",
        ],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0, result.output

    mocked_embeddings_client.create_embeddings.assert_called_once()
    _, kwargs = mocked_embeddings_client.create_embeddings.call_args
    assert (
        kwargs["embeddings_with_metadata"][0]["metadata"].get("other_data") == "foobar"
    )
    assert (
        kwargs["embeddings_with_metadata"][0]["metadata"].get("mock_json_metadata")
        == mock_json_metadata
    )
    assert kwargs["collection_name"] == "test_collection"
    assert kwargs["authz"] is None

    with open(tmp_path / "embeddings_output.tsv") as file:
        rows = list(csv.DictReader(file, delimiter="\t"))
    assert len(rows) == 1
    assert rows[0]["embedding_id"] == "id-0"
    assert rows[0]["other_data"] == "foobar"


@patch("gen3.cli.ai.embeddings._get_collection_id_and_name")
@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_publish_embeddings_batches_by_authz(
    patched_embeddings_client, patched_get_collection_id, runner, tmp_path, mock_ctx_obj
):
    """
    Tests that the authz column is sent per request, with one request per authz,
    since the API ignores authz set on individual embeddings.
    """
    mocked_embeddings_client = AsyncMock()
    mocked_embeddings_client.create_embeddings.side_effect = (
        lambda **kwargs: _created_embeddings_response(
            kwargs["embeddings_with_metadata"], kwargs["authz"]
        )
    )
    patched_embeddings_client.return_value = mocked_embeddings_client
    patched_get_collection_id.return_value = 1, "test_collection"

    manifest_file = tmp_path / "embeddings.tsv"
    _write_manifest(
        manifest_file,
        ["embedding", "collection_name", "authz", "file"],
        [
            [json.dumps([0.1, 0.2]), "test_collection", "/programs/a", "a1"],
            [json.dumps([0.3, 0.4]), "test_collection", "/programs/b", "b1"],
            [json.dumps([0.5, 0.6]), "test_collection", "/programs/a", "a2"],
            [json.dumps([0.7, 0.8]), "test_collection", "", "default"],
        ],
    )

    result = runner.invoke(
        ai, ["embeddings", "publish", str(manifest_file)], obj=mock_ctx_obj
    )
    assert result.exit_code == 0, result.output

    requests_by_authz = {
        call.kwargs["authz"]: call.kwargs["embeddings_with_metadata"]
        for call in mocked_embeddings_client.create_embeddings.call_args_list
    }
    assert set(requests_by_authz) == {"/programs/a", "/programs/b", None}
    assert [item["metadata"]["file"] for item in requests_by_authz["/programs/a"]] == [
        "a1",
        "a2",
    ]
    for embeddings in requests_by_authz.values():
        assert all("authz" not in item for item in embeddings)

    with open(tmp_path / "embeddings_output.tsv") as file:
        rows = list(csv.DictReader(file, delimiter="\t"))
    assert {row["file"]: row["authz"] for row in rows} == {
        "a1": "/programs/a",
        "a2": "/programs/a",
        "b1": "/programs/b",
        "default": "/vectorstore/collections/test_collection",
    }


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_publish_embeddings_collection_id_without_name(
    patched_embeddings_client, runner, tmp_path, mock_ctx_obj
):
    """
    Tests that a row with only a collection_id fails clearly instead of posting
    to a collection with an empty name.
    """
    mocked_embeddings_client = AsyncMock()
    patched_embeddings_client.return_value = mocked_embeddings_client

    manifest_file = tmp_path / "embeddings.tsv"
    _write_manifest(
        manifest_file,
        ["embedding", "collection_id"],
        [[json.dumps([0.1, 0.2]), "1"]],
    )

    result = runner.invoke(
        ai, ["embeddings", "publish", str(manifest_file)], obj=mock_ctx_obj
    )
    assert result.exit_code == 1
    assert "no collection_name" in result.output
    mocked_embeddings_client.create_embeddings.assert_not_called()


@patch("gen3.cli.ai.embeddings._get_collection_id_and_name")
@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_publish_embeddings_collection_id_mismatch(
    patched_embeddings_client, patched_get_collection_id, runner, tmp_path, mock_ctx_obj
):
    """
    Tests that a row whose collection_id doesn't match the named collection fails.
    """
    mocked_embeddings_client = AsyncMock()
    patched_embeddings_client.return_value = mocked_embeddings_client
    patched_get_collection_id.return_value = 1, "test_collection"

    manifest_file = tmp_path / "embeddings.tsv"
    _write_manifest(
        manifest_file,
        ["embedding", "collection_name", "collection_id"],
        [[json.dumps([0.1, 0.2]), "test_collection", "2"]],
    )

    result = runner.invoke(
        ai, ["embeddings", "publish", str(manifest_file)], obj=mock_ctx_obj
    )
    assert result.exit_code == 1
    assert "collection_id '2'" in result.output
    mocked_embeddings_client.create_embeddings.assert_not_called()


@patch("gen3.cli.ai.embeddings._get_collection_id_and_name")
@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_publish_embeddings_invalid_json(
    patched_embeddings_client, patched_get_collection_id, runner, tmp_path, mock_ctx_obj
):
    """
    Tests handling of invalid JSON in the embedding column of the manifest.

    Note: tmp_path is a pytest built-in fixture
    """
    mocked_embeddings_client = AsyncMock()
    patched_embeddings_client.return_value = mocked_embeddings_client
    patched_get_collection_id.return_value = 1, "test_collection"

    manifest_file = tmp_path / "embeddings.tsv"
    _write_manifest(
        manifest_file,
        ["embedding", "collection_name", "guid"],
        [["not-a-json", "test_collection", "test_guid"]],
    )

    result = runner.invoke(
        ai,
        [
            "embeddings",
            "publish",
            str(manifest_file),
            "--default-collection",
            "test_collection",
        ],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0

    mocked_embeddings_client.create_embeddings.assert_not_called()


@patch("gen3.cli.ai.embeddings.Gen3Index")
@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_convert_embeddings_without_url_prefix(
    patched_embeddings_client, patched_gen3_index, runner, tmp_path, mock_ctx_obj
):
    """
    Tests that convert works without --url-prefix and passes `self` through as the url.
    """
    patched_gen3_index.return_value.get_valid_guids.return_value = ["guid-1"]

    manifest_file = tmp_path / "embeddings_output.tsv"
    self_url = "https://example.com/ai/vectorstore/collections/c/embeddings/id-0"
    _write_manifest(
        manifest_file,
        ["embedding_id", "embedding", "collection_id", "authz", "self"],
        [["id-0", json.dumps([0.1, 0.2]), "1", "/programs/a", self_url]],
    )

    result = runner.invoke(
        ai, ["embeddings", "convert", str(manifest_file)], obj=mock_ctx_obj
    )
    assert result.exit_code == 0, result.output

    with open(tmp_path / "embeddings_output_converted.tsv") as file:
        rows = list(csv.DictReader(file, delimiter="\t"))
    assert len(rows) == 1
    assert rows[0]["guid"] == "guid-1"
    assert rows[0]["url"] == self_url
    assert rows[0]["authz"] == "/programs/a"


@patch("gen3.cli.ai.embeddings.Gen3Index")
@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_convert_embeddings_with_url_prefix(
    patched_embeddings_client, patched_gen3_index, runner, tmp_path, mock_ctx_obj
):
    """
    Tests that --url-prefix is added to urls that don't already have it.
    """
    patched_gen3_index.return_value.get_valid_guids.return_value = ["guid-1", "guid-2"]

    manifest_file = tmp_path / "embeddings_output.tsv"
    prefix = "https://example.com/ai"
    _write_manifest(
        manifest_file,
        ["embedding", "authz", "self"],
        [
            [json.dumps([0.1]), "/programs/a", "/vectorstore/a"],
            [json.dumps([0.2]), "/programs/a", f"{prefix}/vectorstore/b"],
        ],
    )

    result = runner.invoke(
        ai,
        ["embeddings", "convert", str(manifest_file), "--url-prefix", prefix],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0, result.output

    with open(tmp_path / "embeddings_output_converted.tsv") as file:
        rows = list(csv.DictReader(file, delimiter="\t"))
    assert [row["url"] for row in rows] == [
        f"{prefix}/vectorstore/a",
        f"{prefix}/vectorstore/b",
    ]


@patch("gen3.cli.ai.embeddings.LocalEmbeddingClient")
def test_chunk_and_embed_text_success(
    patched_local_emb_client, runner, tmp_path, mock_ctx_obj
):
    """
    Tests successful chunking and embedding of text files.

    Note: tmp_path is a pytest built-in fixture
    """
    test_file = tmp_path / "test.txt"
    test_file.write_text("This is a test content for embedding.")

    mock_local_client = MagicMock()
    mock_local_client.embed.return_value = [
        {
            "embedding": [0.1, 0.2],
            "metadata": {"file": str(test_file)},
            "authz": "/foo/bar",
        }
    ]
    patched_local_emb_client.return_value = mock_local_client

    out_manifest = tmp_path / "output.tsv"

    result = runner.invoke(
        ai,
        [
            "embeddings",
            "embed-files",
            str(test_file),
            "--collection-name",
            "test_collection",
            "--out-manifest-file",
            str(out_manifest),
            "--strategy",
            "text",
        ],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0

    with open(out_manifest, "r") as file:
        reader = csv.DictReader(file, delimiter="\t")
        rows = list(reader)
        assert len(rows) == 1
        assert rows[0]["collection_name"] == "test_collection"
        assert rows[0]["authz"] == "/foo/bar"
        assert rows[0]["file"] == str(test_file)
        assert json.loads(rows[0]["embedding"]) == [0.1, 0.2]


@patch("gen3.cli.ai.embeddings._get_collection_id_and_name")
@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_publish_embeddings_republishes_output_manifest(
    patched_embeddings_client, patched_get_collection_id, runner, tmp_path, mock_ctx_obj
):
    """
    Tests that embedding_id is passed through for --overwrite, and that the `self`
    column of a publish output manifest isn't treated as metadata.
    """
    mocked_embeddings_client = AsyncMock()
    mocked_embeddings_client.create_embeddings.side_effect = (
        lambda **kwargs: _created_embeddings_response(
            kwargs["embeddings_with_metadata"], kwargs["authz"]
        )
    )
    patched_embeddings_client.return_value = mocked_embeddings_client
    patched_get_collection_id.return_value = 1, "test_collection"

    manifest_file = tmp_path / "embeddings_output.tsv"
    _write_manifest(
        manifest_file,
        ["embedding_id", "embedding", "collection_id", "authz", "self", "file"],
        [["id-0", json.dumps([0.1, 0.2]), "1", "/programs/a", "/vectorstore/x", "a1"]],
    )

    result = runner.invoke(
        ai,
        [
            "embeddings",
            "publish",
            str(manifest_file),
            "--default-collection",
            "test_collection",
            "--overwrite",
            "--out-manifest-file",
            str(tmp_path / "republished.tsv"),
        ],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0, result.output

    _, kwargs = mocked_embeddings_client.create_embeddings.call_args
    assert kwargs["overwrite"] is True
    assert kwargs["embeddings_with_metadata"] == [
        {"embedding": [0.1, 0.2], "metadata": {"file": "a1"}, "embedding_id": "id-0"}
    ]


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_publish_embeddings_rejects_batch_size_over_api_limit(
    patched_embeddings_client, runner, tmp_path, mock_ctx_obj
):
    manifest_file = tmp_path / "embeddings.tsv"
    _write_manifest(manifest_file, ["embedding"], [[json.dumps([0.1])]])

    result = runner.invoke(
        ai,
        ["embeddings", "publish", str(manifest_file), "--batch-size", "1001"],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 2
    assert "--batch-size" in result.output


def test_get_collection_id_and_name_missing_collection():
    """
    Tests that a collection that doesn't exist fails clearly instead of with a traceback.
    """
    client = AsyncMock()
    request = httpx.Request("GET", "http://localhost/vectorstore/collections/missing")
    client.get_collection.side_effect = httpx.HTTPStatusError(
        "404 Not Found", request=request, response=httpx.Response(404, request=request)
    )

    try:
        _get_collection_id_and_name("missing-test-collection", client)
    except SystemExit as exc:
        assert exc.code == 1
    else:
        raise AssertionError("expected SystemExit")


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_delete_embeddings_by_id(patched_embeddings_client, runner, mock_ctx_obj):
    mocked_embeddings_client = AsyncMock()
    patched_embeddings_client.return_value = mocked_embeddings_client

    result = runner.invoke(
        ai,
        ["embeddings", "delete", "--collection", "c", "e1", "e2", "--yes"],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0, result.output

    deleted = {
        call.args for call in mocked_embeddings_client.delete_embedding.call_args_list
    }
    assert deleted == {("c", "e1"), ("c", "e2")}
    assert "Deleted 2 of 2" in result.output


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_delete_embeddings_from_manifest(
    patched_embeddings_client, runner, tmp_path, mock_ctx_obj
):
    """
    Tests deleting the embeddings in a publish output manifest, continuing past failures.
    """
    mocked_embeddings_client = AsyncMock()
    request = httpx.Request("DELETE", "http://localhost/x")

    async def delete_embedding(collection_name, embedding_id):
        if embedding_id == "e2":
            raise httpx.HTTPStatusError(
                "404 Not Found",
                request=request,
                response=httpx.Response(404, request=request),
            )

    mocked_embeddings_client.delete_embedding.side_effect = delete_embedding
    patched_embeddings_client.return_value = mocked_embeddings_client

    manifest_file = tmp_path / "embeddings_output.tsv"
    _write_manifest(
        manifest_file,
        ["embedding_id", "embedding"],
        [["e1", "[0.1]"], ["e2", "[0.2]"], ["e3", "[0.3]"]],
    )

    result = runner.invoke(
        ai,
        [
            "embeddings",
            "delete",
            "--collection",
            "c",
            "--manifest-file",
            str(manifest_file),
            "--yes",
        ],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 1
    assert mocked_embeddings_client.delete_embedding.call_count == 3
    assert "Failed to delete embedding 'e2'" in result.output
    assert "Deleted 2 of 3" in result.output


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_delete_embeddings_asks_for_confirmation(
    patched_embeddings_client, runner, mock_ctx_obj
):
    mocked_embeddings_client = AsyncMock()
    patched_embeddings_client.return_value = mocked_embeddings_client

    result = runner.invoke(
        ai,
        ["embeddings", "delete", "--collection", "c", "e1"],
        obj=mock_ctx_obj,
        input="n\n",
    )
    assert result.exit_code == 1
    assert "Permanently delete 1 embedding(s)" in result.output
    mocked_embeddings_client.delete_embedding.assert_not_called()


def _search_response():
    return {
        "embeddings": [
            {
                "id": "e1",
                "distance_metric": "cosine_similarity",
                "value": 0.9,
                "embedding": {"embedding_id": "e1", "vector": [0.5, 0.25]},
            }
        ],
        "collections": [{"id": 1, "collection_name": "c"}],
    }


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_search_embeddings_in_collection(
    patched_embeddings_client, runner, mock_ctx_obj
):
    mocked_embeddings_client = AsyncMock()
    mocked_embeddings_client.search_in_collection.return_value = _search_response()
    patched_embeddings_client.return_value = mocked_embeddings_client

    result = runner.invoke(
        ai,
        [
            "embeddings",
            "search",
            "--vector",
            "[0.5, 0.25]",
            "--collection",
            "c",
            "--top-k",
            "3",
            "--filter",
            "model=hist",
            "--format",
            "json",
        ],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0, result.output

    mocked_embeddings_client.search_in_collection.assert_called_once_with(
        collection_name="c",
        input=[0.5, 0.25],
        top_k=3,
        min_value=None,
        max_value=None,
        distance_metric="cosine_similarity",
        filters={"model": "hist"},
        exclude_info=False,
    )
    output = json.loads(result.output)
    assert output["embeddings"][0]["value"] == 0.9
    assert "vector" not in output["embeddings"][0]["embedding"]


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_search_embeddings_across_collections(
    patched_embeddings_client, runner, tmp_path, mock_ctx_obj
):
    mocked_embeddings_client = AsyncMock()
    mocked_embeddings_client.search_across_collections.return_value = _search_response()
    patched_embeddings_client.return_value = mocked_embeddings_client

    vector_file = tmp_path / "query.json"
    vector_file.write_text(json.dumps([0.5, 0.25]))

    result = runner.invoke(
        ai,
        [
            "embeddings",
            "search",
            "--vector-file",
            str(vector_file),
            "--vector-type",
            "halfvec",
            "--include-vectors",
            "--format",
            "json",
        ],
        obj=mock_ctx_obj,
    )
    assert result.exit_code == 0, result.output

    _, kwargs = mocked_embeddings_client.search_across_collections.call_args
    assert kwargs["collections"] is None
    assert kwargs["vector_type"] == "halfvec"
    assert kwargs["input"] == [0.5, 0.25]
    assert json.loads(result.output)["embeddings"][0]["embedding"]["vector"] == [
        0.5,
        0.25,
    ]


@patch("gen3.cli.ai.utils.EmbeddingsClient")
def test_search_embeddings_invalid_input(
    patched_embeddings_client, runner, mock_ctx_obj
):
    for args, message in [
        ([], "exactly one of --vector or --vector-file"),
        (["--vector", "not-json"], "not valid JSON"),
        (["--vector", '{"a": 1}'], "must be a JSON list"),
        (["--vector", "[0.1]", "--filter", "no-equals"], "expected KEY=VALUE"),
    ]:
        result = runner.invoke(ai, ["embeddings", "search", *args], obj=mock_ctx_obj)
        assert result.exit_code == 1, args
        assert message in result.output, args

    patched_embeddings_client.return_value.search_across_collections.assert_not_called()
