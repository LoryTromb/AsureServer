# AzureServer

FastAPI service that receives a demand CSV, stores it in Azure Blob Storage, and an ingestion
script that loads it into Cosmos DB as bronze → silver → gold layers. Runs locally against the
Azurite and Cosmos DB emulators.

## Setup

1. Start Docker Desktop, then the emulators (first time: see the course `docker run` commands):
   ```
   docker start azurite-blob cosmos-emulator
   ```
2. Install dependencies: `pip install -r requirements.txt`
3. Settings live in `.env` (local emulator defaults; never commit real Azure keys).

## Run the pipeline

1. Start the API: `uvicorn main:app --reload`, then open http://127.0.0.1:8000/docs
2. `POST /token` to log in, click **Authorize** and paste the `access_token`.
3. `POST /upload` with the CSV → saved to the `raw-uploads` blob container with a timestamp prefix.
4. Ingest the newest upload (or pass a blob name): `python ingest.py`

| Layer  | Cosmos container      | Contents                                                      |
|--------|-----------------------|---------------------------------------------------------------|
| Bronze | `bronze_demand`       | Every CSV row as text, tidied headers/whitespace, plus lineage |
| Silver | `silver_demand`       | Typed, validated, de-duplicated rows + final price, revenue    |
| Gold   | `gold_demand_summary` | Monthly demand/revenue summary per product                     |

Gold documents are keyed by product and month, so each run overwrites them with the latest file's figures.

## Inspect the data

- Cosmos: http://localhost:1235 (Data Explorer)
- Blob: VS Code Azure extension → Workspace → Attached Storage Accounts → Local Emulator
