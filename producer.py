import argparse
import json
import logging
import os
import uuid

from azure.servicebus import ServiceBusClient, ServiceBusMessage
from dotenv import load_dotenv


load_dotenv()

CONNECTION_STR = os.getenv("SERVICE_BUS_CONNECTION")
QUEUE_NAME = os.getenv("SERVICE_BUS_QUEUE_NAME", "document-processing")


def require_env(name: str, value: str | None) -> str:
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def make_content(index: int, content_size: int) -> str:
    seed = (
        f"Document {index}: Summarize this scaling-test payload and return the key points. "
        "This message is intentionally repeatable so throughput is easy to compare. "
    )
    if content_size <= len(seed):
        return seed[:content_size]
    repeats = (content_size // len(seed)) + 1
    return (seed * repeats)[:content_size]


def send_messages(count: int, content_size: int) -> None:
    connection_str = require_env("SERVICE_BUS_CONNECTION", CONNECTION_STR)

    with ServiceBusClient.from_connection_string(connection_str) as client:
        sender = client.get_queue_sender(queue_name=QUEUE_NAME)
        with sender:
            batch = sender.create_message_batch()
            sent = 0

            for index in range(1, count + 1):
                payload = {
                    "document_id": f"doc-{index:04d}-{uuid.uuid4().hex[:8]}",
                    "content": make_content(index, content_size),
                }
                message = ServiceBusMessage(json.dumps(payload), content_type="application/json")

                try:
                    batch.add_message(message)
                except ValueError:
                    sender.send_messages(batch)
                    sent += len(batch)
                    logging.info("Sent %s messages", sent)
                    batch = sender.create_message_batch()
                    batch.add_message(message)

            if len(batch) > 0:
                sender.send_messages(batch)
                sent += len(batch)

    logging.info("Finished sending %s messages to %s", sent, QUEUE_NAME)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Send test documents to Azure Service Bus.")
    parser.add_argument("--count", type=int, default=10, help="Number of messages to send.")
    parser.add_argument(
        "--content-size",
        type=int,
        default=500,
        help="Approximate content length for each message.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    send_messages(args.count, args.content_size)
