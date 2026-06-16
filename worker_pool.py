import argparse
import json
import logging
import os
import signal
import threading
import time

from azure.servicebus import ServiceBusClient
from dotenv import load_dotenv
from openai import AzureOpenAI


load_dotenv()

CONNECTION_STR = os.getenv("SERVICE_BUS_CONNECTION")
QUEUE_NAME = os.getenv("SERVICE_BUS_QUEUE_NAME", "document-processing")
AZURE_OPENAI_DEPLOYMENT = os.getenv("AZURE_OPENAI_DEPLOYMENT")

stop_event = threading.Event()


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
    stop_event.set()
    logging.info("Stop requested; workers will finish their current receive loops")


def process_message(worker_id: int, receiver, msg, openai_client: AzureOpenAI | None, dry_run: bool) -> None:
    try:
        started = time.perf_counter()
        payload = json.loads(str(msg))
        doc_id = payload["document_id"]
        logging.info("[Worker %s] Picked up %s", worker_id, doc_id)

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
        logging.info("[Worker %s] Done %s in %sms: %s", worker_id, doc_id, elapsed_ms, result[:60])

    except Exception:
        logging.exception("[Worker %s] Error", worker_id)
        receiver.abandon_message(msg)


def worker_loop(worker_id: int, batch_size: int, prefetch_count: int, dry_run: bool) -> None:
    logging.info("[Worker %s] Starting thread", worker_id)
    connection_str = require_env("SERVICE_BUS_CONNECTION", CONNECTION_STR)
    openai_client = None if dry_run else build_openai_client()

    with ServiceBusClient.from_connection_string(connection_str) as client:
        with client.get_queue_receiver(queue_name=QUEUE_NAME, prefetch_count=prefetch_count) as receiver:
            while not stop_event.is_set():
                messages = receiver.receive_messages(
                    max_message_count=batch_size,
                    max_wait_time=3,
                )
                if not messages:
                    logging.info("[Worker %s] Queue empty, waiting", worker_id)
                    continue

                for msg in messages:
                    process_message(worker_id, receiver, msg, openai_client, dry_run)

    logging.info("[Worker %s] Stopped", worker_id)


def run_pool(workers: int, batch_size: int, prefetch_count: int, dry_run: bool) -> None:
    threads = []
    for worker_id in range(1, workers + 1):
        thread = threading.Thread(
            target=worker_loop,
            args=(worker_id, batch_size, prefetch_count, dry_run),
            daemon=False,
        )
        thread.start()
        threads.append(thread)
        logging.info("Started worker %s", worker_id)

    for thread in threads:
        thread.join()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run multiple Service Bus consumers in one process.")
    parser.add_argument("--workers", type=int, default=int(os.getenv("NUM_WORKERS", "3")))
    parser.add_argument("--batch-size", type=int, default=2)
    parser.add_argument("--prefetch-count", type=int, default=2)
    parser.add_argument("--dry-run", action="store_true", help="Skip Azure OpenAI calls.")
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    args = parse_args()
    run_pool(args.workers, args.batch_size, args.prefetch_count, args.dry_run)
