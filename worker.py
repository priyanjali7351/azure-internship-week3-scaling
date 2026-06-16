import argparse
import json
import logging
import os
import signal
import time

from azure.servicebus import ServiceBusClient
from dotenv import load_dotenv
from openai import AzureOpenAI


load_dotenv()

CONNECTION_STR = os.getenv("SERVICE_BUS_CONNECTION")
QUEUE_NAME = os.getenv("SERVICE_BUS_QUEUE_NAME", "document-processing")
AZURE_OPENAI_DEPLOYMENT = os.getenv("AZURE_OPENAI_DEPLOYMENT")

stop_requested = False


def require_env(name: str, value: str | None) -> str:
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def build_openai_client() -> AzureOpenAI:
    return AzureOpenAI(
        azure_endpoint=require_env("AZURE_OPENAI_ENDPOINT", os.getenv("AZURE_OPENAI_ENDPOINT")),
        api_key=require_env("AZURE_OPENAI_API_KEY", os.getenv("AZURE_OPENAI_API_KEY")),
        api_version=os.getenv("AZURE_OPENAI_API_VERSION", "2024-02-01"),
    )


def request_stop(signum, frame) -> None:
    global stop_requested
    stop_requested = True
    logging.info("Stop requested; finishing current batch")


def process_one_message(receiver, msg, openai_client: AzureOpenAI | None, dry_run: bool) -> None:
    try:
        started = time.perf_counter()
        payload = json.loads(str(msg))
        doc_id = payload["document_id"]
        logging.info("[Worker] Processing %s", doc_id)

        if dry_run:
            result = f"dry-run processed {doc_id}"
        else:
            response = openai_client.chat.completions.create(
                model=require_env("AZURE_OPENAI_DEPLOYMENT", AZURE_OPENAI_DEPLOYMENT),
                messages=[{"role": "user", "content": payload["content"]}],
                max_tokens=200,
            )
            result = response.choices[0].message.content or ""

        receiver.complete_message(msg)
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        logging.info("[Worker] Done %s in %sms: %s", doc_id, elapsed_ms, result[:80])

    except Exception:
        logging.exception("[Worker] Failed")
        receiver.abandon_message(msg)


def run(worker_id: int = 1, batch_size: int = 5, prefetch_count: int = 5, dry_run: bool = False) -> None:
    logging.info("[Worker %s] Starting", worker_id)
    connection_str = require_env("SERVICE_BUS_CONNECTION", CONNECTION_STR)
    openai_client = None if dry_run else build_openai_client()

    with ServiceBusClient.from_connection_string(connection_str) as client:
        receiver = client.get_queue_receiver(queue_name=QUEUE_NAME, prefetch_count=prefetch_count)
        with receiver:
            while not stop_requested:
                messages = receiver.receive_messages(
                    max_message_count=batch_size,
                    max_wait_time=3,
                )
                if not messages:
                    logging.info("[Worker %s] Queue empty, waiting", worker_id)
                    continue

                for msg in messages:
                    process_one_message(receiver, msg, openai_client, dry_run)

    logging.info("[Worker %s] Stopped", worker_id)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run one Service Bus consumer.")
    parser.add_argument("worker_id", nargs="?", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=5)
    parser.add_argument("--prefetch-count", type=int, default=5)
    parser.add_argument("--dry-run", action="store_true", help="Skip Azure OpenAI calls.")
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    args = parse_args()
    run(args.worker_id, args.batch_size, args.prefetch_count, args.dry_run)
