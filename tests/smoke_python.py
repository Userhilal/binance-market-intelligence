
import os
import sys
from importlib.metadata import version
from pathlib import Path

from dotenv import load_dotenv
from confluent_kafka.admin import AdminClient

import requests
import websockets

# Load project configuration
ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / ".env")

print("Python:", sys.version)
print("Executable:", sys.executable)

# Check dependencies
packages = [
    "confluent-kafka",
    "websockets",
    "requests",
    "python-dotenv"
]

for package in packages:
    print(f"{package}: {version(package)}")

print("PYTHON_DEPENDENCIES_PASSED")

# Check Kafka connection
bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
topic = os.environ["KAFKA_TOPIC_REALTIME"]

admin = AdminClient({
    "bootstrap.servers": bootstrap_servers,
    "client.id": "binance-python-smoke-test"
})

metadata = admin.list_topics(timeout=10)

assert metadata.brokers, "No Kafka brokers found"
assert topic in metadata.topics, "Topic not found"

topic_metadata = metadata.topics[topic]

assert topic_metadata.error is None
assert len(topic_metadata.partitions) == 2

print("Kafka brokers:", len(metadata.brokers))
print("Kafka topic:", topic)
print("Kafka partitions:", len(topic_metadata.partitions))

print("PYTHON_KAFKA_TEST_PASSED")
