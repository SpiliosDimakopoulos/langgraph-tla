"""Savers registered the way langgraph-checkpoint-conformance registers them.

Each entry is (registration, sync). The built-in savers always run. An external
saver runs when its service is named in the environment, as in CI, where each
one is a service container:

    POSTGRES_URL       postgresql://postgres:postgres@localhost:5432/postgres
    REDIS_URL          redis://localhost:6379        (redis:8, langgraph-checkpoint-redis)
    DYNAMODB_ENDPOINT  http://localhost:8000         (amazon/dynamodb-local)
    VALKEY_URL         valkey://localhost:6380       (valkey/valkey)
    MONGODB_URI        mongodb://localhost:27017     (mongo:7)

A factory call opens a new handle on a store its lifespan owns, so a second
handle sees what the first one saved (store kind "shared").
"""

from __future__ import annotations

import os
import shutil
import tempfile
from uuid import uuid4

from langgraph.checkpoint.conformance import checkpointer_test
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

_DB = {"path": ""}


async def db_file_lifespan():
    folder = tempfile.mkdtemp(prefix="recovery-")
    _DB["path"] = os.path.join(folder, "checkpoints.sqlite")
    yield
    shutil.rmtree(folder, ignore_errors=True)


@checkpointer_test(name="InMemorySaver")
async def memory_checkpointer():
    yield InMemorySaver()


@checkpointer_test(name="AsyncSqliteSaver(file)", lifespan=db_file_lifespan)
async def sqlite_file_checkpointer():
    async with AsyncSqliteSaver.from_conn_string(_DB["path"]) as saver:
        yield saver


@checkpointer_test(name="SqliteSaver(file)", lifespan=db_file_lifespan)
async def sqlite_sync_checkpointer():
    with SqliteSaver.from_conn_string(_DB["path"]) as saver:
        yield saver


def _postgres(url):
    from langgraph.checkpoint.postgres import PostgresSaver
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

    async def lifespan():
        with PostgresSaver.from_conn_string(url) as saver:
            saver.setup()
        yield

    @checkpointer_test(name="AsyncPostgresSaver", lifespan=lifespan)
    async def postgres():
        async with AsyncPostgresSaver.from_conn_string(url) as saver:
            yield saver

    return [(postgres, False)]


def _redis(url):
    from langgraph.checkpoint.redis.aio import AsyncRedisSaver

    async def lifespan():
        async with AsyncRedisSaver.from_conn_string(url) as saver:
            await saver.asetup()
        yield

    @checkpointer_test(name="AsyncRedisSaver", lifespan=lifespan)
    async def redis():
        async with AsyncRedisSaver.from_conn_string(url) as saver:
            yield saver

    return [(redis, False)]


def _dynamodb(endpoint):
    import boto3
    from langgraph_checkpoint_aws import DynamoDBSaver

    os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
    region, table = "us-east-1", f"recovery-{uuid4().hex[:8]}"
    client = boto3.client("dynamodb", region_name=region, endpoint_url=endpoint)

    async def lifespan():
        client.create_table(
            TableName=table,
            KeySchema=[{"AttributeName": "PK", "KeyType": "HASH"},
                       {"AttributeName": "SK", "KeyType": "RANGE"}],
            AttributeDefinitions=[{"AttributeName": "PK", "AttributeType": "S"},
                                  {"AttributeName": "SK", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        client.get_waiter("table_exists").wait(TableName=table)
        yield
        client.delete_table(TableName=table)

    def register(consistent_read):
        name = "DynamoDBSaver" + ("(consistent_read=True)" if consistent_read else "")

        @checkpointer_test(name=name, lifespan=lifespan)
        async def dynamodb():
            yield DynamoDBSaver(table_name=table, region_name=region,
                                endpoint_url=endpoint, consistent_read=consistent_read)

        return dynamodb

    return [(register(False), False), (register(True), False)]


def _valkey(url):
    from langgraph_checkpoint_aws import ValkeySaver

    @checkpointer_test(name="ValkeySaver")
    async def valkey():
        with ValkeySaver.from_conn_string(url) as saver:
            yield saver

    return [(valkey, True)]


def _mongodb(uri):
    from langgraph.checkpoint.mongodb import MongoDBSaver

    db = f"recovery_{uuid4().hex[:8]}"

    @checkpointer_test(name="MongoDBSaver")
    async def mongodb():
        with MongoDBSaver.from_conn_string(uri, db) as saver:
            yield saver

    return [(mongodb, True)]


EXTERNAL = {
    "POSTGRES_URL": _postgres,
    "REDIS_URL": _redis,
    "DYNAMODB_ENDPOINT": _dynamodb,
    "VALKEY_URL": _valkey,
    "MONGODB_URI": _mongodb,
}


def registered():
    """Every saver to check here: the built-in ones, then those the environment names."""
    runs = [
        (memory_checkpointer, False),
        (memory_checkpointer, True),
        (sqlite_file_checkpointer, False),
        (sqlite_sync_checkpointer, True),
    ]
    for var, make in EXTERNAL.items():
        if os.environ.get(var):
            runs += make(os.environ[var])
    return runs
