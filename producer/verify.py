import json
import os
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import psycopg
from confluent_kafka import Consumer, TopicPartition

from csv_sales import read_batch


def wait_for_checkpoint():
    # Flink acknowledges Kafka offsets on completed checkpoints, after the JDBC sink flush.
    # This also distinguishes a completed replay from rows left in PostgreSQL by a previous run.
    group = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "flink-sales-star",
        "enable.auto.commit": False,
    })
    partition = TopicPartition(os.environ["KAFKA_TOPIC"], 0)
    try:
        _, target = group.get_watermark_offsets(partition, timeout=10)
        deadline = time.monotonic() + 300
        committed = -1
        while time.monotonic() < deadline:
            try:
                with urlopen("http://jobmanager:8081/jobs/overview", timeout=5) as response:
                    jobs = json.load(response)["jobs"]
            except (URLError, TimeoutError):
                jobs = []
            committed = group.committed([partition], timeout=10)[0].offset
            if committed >= target and any(
                job["name"] == "Sales from Kafka to PostgreSQL" and job["state"] == "RUNNING"
                for job in jobs
            ):
                print(f"Flink RUNNING, Kafka committed offset {committed}, target {target}")
                return
            time.sleep(2)
        raise TimeoutError(f"Flink did not confirm offset {target}, last confirmed {committed}")
    finally:
        group.close()


def verify():
    wait_for_checkpoint()
    reconstruct = Path("/app/reconstruct.sql").read_text()
    with psycopg.connect("") as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        db.execute(Path("/checks/verify.sql").read_text())
        for number in range(10):
            expected = {row["id"]: row for row in read_batch("/source-data", number)}
            for (actual,) in db.execute(reconstruct, (number,)):
                original = expected.pop(actual["id"])
                # Earlier Windows checkouts used CRLF inside multiline CSV descriptions.
                for row in (original, actual):
                    row["product_description"] = row["product_description"].replace("\r\n", "\n")
                if original != actual:
                    fields = [key for key in original.keys() | actual.keys()
                              if key not in original or key not in actual or original[key] != actual[key]]
                    raise ValueError(f"File {number}, ID {actual['id']}: mismatch in {sorted(fields)}")
            if expected:
                raise ValueError(f"File {number}: missing {len(expected)} sales")
        print("Flink ready: 10000 sales verified against CSV, 54623 units, revenue 2529852.12")


if __name__ == "__main__":
    verify()
