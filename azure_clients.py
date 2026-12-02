"""Azure clients shared by the API and the ingestion script, configured from .env."""

import os
from functools import cache

from azure.core.exceptions import ResourceExistsError
from azure.cosmos import CosmosClient, PartitionKey
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv

load_dotenv()


def get_blob_container():
    """Return the uploads container, creating it on first use."""
    service = BlobServiceClient.from_connection_string(
        os.environ["AZURE_STORAGE_CONNECTION_STRING"]
    )
    container = service.get_container_client(os.environ["AZURE_STORAGE_CONTAINER"])

    try:
        container.create_container()
    except ResourceExistsError:
        pass

    return container


@cache
def _cosmos_database():
    client = CosmosClient(
        os.environ["COSMOS_ENDPOINT"],
        credential=os.environ["COSMOS_KEY"],
        enable_endpoint_discovery=False,
    )
    return client.create_database_if_not_exists(id=os.environ["COSMOS_DATABASE"])


def get_cosmos_container(env_var, partition_key="/product_id"):
    """Return the Cosmos container named by `env_var`, creating it on first use."""
    return _cosmos_database().create_container_if_not_exists(
        id=os.environ[env_var],
        partition_key=PartitionKey(path=partition_key),
    )
