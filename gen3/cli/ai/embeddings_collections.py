import asyncio
import sys

import click
import httpx

from gen3.cli.ai.utils import (
    click_echo_dict_format,
    click_echo_if_text,
    get_embeddings_client,
)


@click.command("create")
@click.option(
    "--dimensions",
    required=True,
    type=int,
    help="Number of dimensions for the embeddings",
)
@click.option(
    "--description",
    default=None,
    help="Optional description for the collection",
)
@click.option(
    "--vector-type",
    type=click.Choice(["vector", "halfvec"]),
    default=None,
    help=(
        "Storage type: `vector` (float32) or `halfvec` (float16). Can't be changed later. "
        "Default is `halfvec` above 2000 dimensions and `vector` otherwise."
    ),
)
@click.argument("collection_name")
@click.pass_context
def create_collection(
    ctx: click.Context,
    dimensions: int,
    description: str | None,
    vector_type: str | None,
    collection_name: str,
) -> None:
    """
    Create a new embeddings collection.

    COLLECTION_NAME: Name for the new collection
    """
    client = get_embeddings_client(ctx)

    click.echo(
        f"Creating collection '{collection_name}' with {dimensions} dimensions..."
    )

    try:
        result = asyncio.run(
            client.create_collection(
                collection_name, dimensions, description, vector_type=vector_type
            )
        )
        click.echo(f"Collection created successfully!")
        click_echo_dict_format(result, format="pretty_json")
    except httpx.HTTPError as exc:
        click.echo(f"Failed to create collection: {exc}", err=True)
        sys.exit(1)


@click.command("read")
@click.option(
    "--format",
    help="Format of collections output: `json` / `pretty_json` / `text`. Defeault is `text`",
    default="text",
)
@click.option(
    "--counts",
    is_flag=True,
    default=False,
    help=(
        "Include the number of embeddings available in each collection. "
        "This counts every embedding you can read, so it can be slow for large collections."
    ),
)
@click.argument("collection_name", required=False)
@click.pass_context
def read_collections(
    ctx: click.Context, format: str, counts: bool, collection_name: str | None
) -> None:
    """
    Read embeddings collections. If no collection name provided, list all.

    COLLECTION_NAME: Optional specific collection name to filter by
    """
    client = get_embeddings_client(ctx)

    if collection_name is not None:
        click_echo_if_text(
            f"Reading embeddings collection {collection_name}...", format=format
        )
        try:
            collection = asyncio.run(
                client.get_collection(collection_name, counts=counts)
            )
            click_echo_if_text(f"Found {collection_name} collection", format=format)
            click_echo_dict_format(input_dict=collection, format=format)
        except httpx.HTTPError as exc:
            click.echo(f"Failed to find collection: {exc}", err=True)
            sys.exit(1)
    else:
        click_echo_if_text("Listing all embeddings collections...", format=format)
        try:
            collections = asyncio.run(client.list_collections(counts=counts))
            click_echo_if_text(f"Found {len(collections)} collection(s)", format=format)
            click_echo_dict_format(input_dict=collections, format=format)
        except httpx.HTTPError as exc:
            click.echo(f"Failed to list collections: {exc}", err=True)
            sys.exit(1)


@click.command("update")
@click.option(
    "--description",
    required=True,
    help="New description for the collection",
)
@click.argument("collection_name")
@click.pass_context
def update_collection(
    ctx: click.Context, description: str, collection_name: str
) -> None:
    """
    Update the description of an embeddings collection. The name, dimensions, and
    vector type of a collection can't be changed.

    COLLECTION_NAME: collection name to update
    """
    client = get_embeddings_client(ctx)

    try:
        result = asyncio.run(client.update_collection(collection_name, description))
    except httpx.HTTPError as exc:
        click.echo(f"Failed to update collection: {exc}", err=True)
        sys.exit(1)

    click.echo(f"Updated collection '{collection_name}'!")
    click_echo_dict_format(result, format="pretty_json")


@click.command("delete")
@click.argument("collection_name")
@click.pass_context
def delete_collection(ctx: click.Context, collection_name: str) -> None:
    """
    Delete an embeddings collection and every embedding in it.

    COLLECTION_NAME: collection name to delete
    """
    client = get_embeddings_client(ctx)

    click_echo_if_text(f"Deleting collection '{collection_name}'...")
    try:
        asyncio.run(client.delete_collection(collection_name))
    except httpx.HTTPError as exc:
        click.echo(f"Failed to delete collection: {exc}", err=True)
        sys.exit(1)

    click_echo_if_text(f"Successfully deleted collection '{collection_name}'!")
