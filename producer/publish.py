import json
import os

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from csv_sales import read_batch


def main():
    servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "sales")
    config = {"bootstrap.servers": servers}
    admin = AdminClient(config)
    creation = admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=30)
    try:
        creation[topic].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

    producer = Producer({**config, "enable.idempotence": True, "message.timeout.ms": 30000})
    failures = []

    def on_delivery(error, message):
        if error is not None:
            failures.append((message.key(), str(error)))

    for number in range(10):
        rows = read_batch("/source-data", number)
        for row in rows:
            producer.produce(
                topic, key=f"{number}:{row['id']}".encode(),
                value=json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode(),
                on_delivery=on_delivery,
            )
            producer.poll(0)
        if producer.flush(35) or failures:
            raise RuntimeError(f"Kafka did not acknowledge batch {number}: {failures[:3]}")
        print(f"Kafka {topic}: file {number}, {len(rows)} messages acknowledged")
    print(f"Published 10000 JSON messages to {topic}")


if __name__ == "__main__":
    main()
