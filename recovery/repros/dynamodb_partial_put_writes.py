"""DynamoDBSaver.put_writes stores a task's writes one item at a time. When the call
for the second value fails (a throttle, a network error, a value that does not
serialize), the first value stays stored under the task. LangGraph reruns only the
tasks of a failed step that have no saved writes, so on resume the node is skipped
and the values it wrote after the failure are lost.

Here n and p run in the same step; n's PutItem for b is throttled once and p fails.
The retry runs p only, and the thread ends without b; without the throttle it
ends with b.

Run against dynamodb-local:  DYNAMODB_ENDPOINT=http://localhost:8000
langgraph-checkpoint-aws 1.3.2, langgraph 1.3.5. Prints what the .txt next to it holds.
"""
import os
import threading
from typing import TypedDict
from uuid import uuid4

import boto3
from botocore.exceptions import ClientError
from langgraph.graph import END, START, StateGraph
from langgraph_checkpoint_aws import DynamoDBSaver

ENDPOINT = os.environ["DYNAMODB_ENDPOINT"]
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
REGION, TABLE = "us-east-1", f"repro-{uuid4().hex[:8]}"


class S(TypedDict, total=False):
    a: str
    b: str
    c: str


runs, failed = [], []
n_saved = threading.Event()


class Saver(DynamoDBSaver):
    def put_writes(self, config, writes, task_id, task_path=""):
        try:
            return super().put_writes(config, writes, task_id, task_path)
        finally:
            if any(channel == "a" for channel, _ in writes):
                n_saved.set()


def n(state):
    runs.append("n")
    return {"a": "x", "b": "y"}


def p(state):
    runs.append("p")
    if not failed:
        failed.append(1)
        if not n_saved.wait(30):  # n's put_writes has returned or raised
            raise SystemExit("n's writes were not stored within 30 s")
        raise RuntimeError("p failed")
    return {"c": "z"}


def throttle_value_b_once(saver):
    calls = []

    def hook(params, **_):
        if params["Item"].get("channel") == {"S": "b"} and not calls:
            calls.append(1)
            raise ClientError({"Error": {"Code": "ProvisionedThroughputExceededException",
                                         "Message": "throttled"}}, "PutItem")

    saver.client.meta.events.register("before-parameter-build.dynamodb.PutItem", hook)


g = StateGraph(S)
g.add_node(n)
g.add_node(p)
g.add_edge(START, "n")
g.add_edge(START, "p")
g.add_edge("n", END)
g.add_edge("p", END)

client = boto3.client("dynamodb", region_name=REGION, endpoint_url=ENDPOINT)
client.create_table(
    TableName=TABLE,
    KeySchema=[{"AttributeName": "PK", "KeyType": "HASH"},
               {"AttributeName": "SK", "KeyType": "RANGE"}],
    AttributeDefinitions=[{"AttributeName": "PK", "AttributeType": "S"},
                          {"AttributeName": "SK", "AttributeType": "S"}],
    BillingMode="PAY_PER_REQUEST",
)
client.get_waiter("table_exists").wait(TableName=TABLE)
try:
    for throttle in (False, True):
        runs.clear()
        failed.clear()
        n_saved.clear()
        saver = Saver(table_name=TABLE, region_name=REGION, endpoint_url=ENDPOINT)
        if throttle:
            throttle_value_b_once(saver)
        graph = g.compile(checkpointer=saver)
        cfg = {"configurable": {"thread_id": str(throttle)}}
        print("PutItem for b throttled once:" if throttle else "no throttle:")
        try:
            graph.invoke({}, cfg, durability="sync")
        except Exception:  # noqa: BLE001
            print("  first run failed | ran", sorted(runs))
        tup = saver.get_tuple(cfg)
        print("  saved writes:", sorted(c for _, c, _ in tup.pending_writes))
        runs.clear()
        print("  retry:", graph.invoke(None, cfg, durability="sync"), "| ran", sorted(runs))
finally:
    client.delete_table(TableName=TABLE)
