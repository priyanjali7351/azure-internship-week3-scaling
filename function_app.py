import json
import logging
import os

import azure.functions as func
from openai import AzureOpenAI


app = func.FunctionApp()


def require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required application setting: {name}")
    return value


def build_openai_client() -> AzureOpenAI:
    return AzureOpenAI(
        azure_endpoint=require_env("AZURE_OPENAI_ENDPOINT"),
        api_key=require_env("AZURE_OPENAI_API_KEY"),
        api_version=os.getenv("AZURE_OPENAI_API_VERSION", "2024-02-01"),
    )


@app.service_bus_queue_trigger(
    arg_name="msg",
    queue_name="%SERVICE_BUS_QUEUE_NAME%",
    connection="SERVICE_BUS_CONNECTION",
)
def process_document(msg: func.ServiceBusMessage) -> None:
    payload = json.loads(msg.get_body().decode("utf-8"))
    doc_id = payload["document_id"]
    logging.info("[Function] Processing %s", doc_id)

    openai_client = build_openai_client()
    response = openai_client.chat.completions.create(
        model=require_env("AZURE_OPENAI_DEPLOYMENT"),
        messages=[{"role": "user", "content": payload["content"]}],
        max_tokens=200,
    )

    result = response.choices[0].message.content or ""
    logging.info("[Function] Done %s: %s", doc_id, result[:80])
