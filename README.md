# Azure Functions Service Bus Scaling Test

Small project for running an Azure Functions Service Bus queue trigger locally against your real Azure Service Bus queue and Azure OpenAI deployment. No Docker or Service Bus emulator is required.

## What This Contains

- `function_app.py`: Azure Functions Service Bus queue trigger.
- `producer.py`: sends test documents into the Service Bus queue.
- `worker.py`: one long-running local consumer instance.
- `worker_pool.py`: multiple local consumers in one Python process using threads.
- `requirements.txt`: dependencies for Azure Functions and helper scripts.
- `.env.example`: environment variables for helper scripts.
- `local.settings.sample.json`: Azure Functions local runtime settings.

## Azure Resources You Need

You need these values from the Azure portal:

- Azure Service Bus queue connection string with send and receive permissions.
- Queue name, defaulting to `document-processing`.
- Azure OpenAI endpoint.
- Azure OpenAI API key.
- Azure OpenAI chat deployment name.
- Azure Storage account connection string for `AzureWebJobsStorage`.

The Azure Functions host needs `AzureWebJobsStorage` even when the trigger is Service Bus. Use a real Azure Storage account connection string to run locally without Azurite or Docker.

## Set Up Python Locally

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Configure Local Helper Scripts

Copy the sample file:

```powershell
Copy-Item .env.example .env
```

Edit `.env` and paste your real values:

```powershell
SERVICE_BUS_CONNECTION=Endpoint=sb://your-namespace.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=your-key
SERVICE_BUS_QUEUE_NAME=document-processing

AZURE_OPENAI_ENDPOINT=https://your-resource.openai.azure.com/
AZURE_OPENAI_API_KEY=your-azure-openai-key
AZURE_OPENAI_DEPLOYMENT=your-chat-deployment-name
AZURE_OPENAI_API_VERSION=2024-02-01

AzureWebJobsStorage=DefaultEndpointsProtocol=https;AccountName=yourstorageaccount;AccountKey=your-storage-key;EndpointSuffix=core.windows.net
```

`producer.py`, `worker.py`, and `worker_pool.py` automatically load `.env`.

## Configure Azure Functions Local Settings

Copy the sample file:

```powershell
Copy-Item local.settings.sample.json local.settings.json
```

Edit `local.settings.json` and paste the same real values. The Functions trigger specifically reads `SERVICE_BUS_CONNECTION`.

```json
{
  "IsEncrypted": false,
  "Values": {
    "AzureWebJobsStorage": "DefaultEndpointsProtocol=https;AccountName=yourstorageaccount;AccountKey=your-storage-key;EndpointSuffix=core.windows.net",
    "FUNCTIONS_WORKER_RUNTIME": "python",
    "SERVICE_BUS_CONNECTION": "Endpoint=sb://your-namespace.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=your-key",
    "SERVICE_BUS_QUEUE_NAME": "document-processing",
    "AZURE_OPENAI_ENDPOINT": "https://your-resource.openai.azure.com/",
    "AZURE_OPENAI_API_KEY": "your-azure-openai-key",
    "AZURE_OPENAI_DEPLOYMENT": "your-chat-deployment-name",
    "AZURE_OPENAI_API_VERSION": "2024-02-01"
  }
}
```

`local.settings.json` is ignored by Git so your secrets stay local.

## Run Azure Functions Locally

Install Azure Functions Core Tools if you have not already. Then run:

```powershell
func start
```

The function app will connect to your Azure Service Bus queue and process messages as they arrive.

## Send Test Messages

In a second terminal, activate the virtual environment and run:

```powershell
.\.venv\Scripts\Activate.ps1
python producer.py --count 20
```

Send larger documents:

```powershell
python producer.py --count 50 --content-size 2000
```

## Optional Local Consumers

These scripts are useful when you want to compare Azure Functions behavior with local Python consumers.

Run one consumer:

```powershell
python worker.py 1
```

Run a local worker pool:

```powershell
python worker_pool.py --workers 3
```

Run without Azure OpenAI calls for pure Service Bus testing:

```powershell
python worker_pool.py --workers 5 --dry-run
python worker.py 1 --dry-run
```

## Scaling Notes

When deployed to Azure Functions:

- Consumption and Elastic Premium plans scale out by creating more function host instances.
- Service Bus queue triggers scale based on queue length and message processing pressure.
- Each function invocation handles one message.
- `host.json` controls per-instance concurrency through Service Bus trigger options.
- Scale-out is also limited by Azure OpenAI quota, Service Bus limits, function plan, and downstream latency.

For higher throughput:

- Increase Azure OpenAI quota or use multiple deployments where appropriate.
- Tune `maxConcurrentCalls` in `host.json`.
- Keep message processing idempotent because retries can happen.
- Use dead-letter queues for messages that repeatedly fail.
- Track `document_id` in logs so duplicate attempts are visible.
