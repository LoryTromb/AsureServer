# AzureServer

FastAPI service that receives a demand CSV, stores it in Azure Blob Storage, and an ingestion
script that loads it into Cosmos DB as bronze → silver → gold layers. Users get read access to
each layer through roles. Runs locally against the Azurite and Cosmos DB emulators.

## How it works

```mermaid
flowchart TD
    subgraph LOGIN["1 · Log in"]
        A["POST /token<br/>username + password"] --> B{"User exists in Cosmos 'users'<br/>and password hash matches?"}
        B -- no --> B1["401 Unauthorized"]
        B -- yes --> C["Signed JWT token<br/>username + roles + expiry (1 h)"]
    end

    subgraph UPLOAD["2 · Upload"]
        D["POST /upload<br/>token + CSV file"] --> E{"Valid token<br/>and a .csv file?"}
        E -- no --> E1["401 / 400 error"]
        E -- yes --> F[("Blob Storage<br/>raw-uploads container<br/>timestamp_filename.csv")]
    end

    subgraph INGEST["3 · python ingest.py"]
        F --> G["Download newest CSV"]
        G --> H["Bronze<br/>keep text values, tidy headers,<br/>drop blank rows, add lineage"]
        H --> H1[("bronze_demand")]
        H --> I["Silver<br/>cast types, drop invalid<br/>and duplicate rows, add price/revenue"]
        I --> I1[("silver_demand")]
        I --> J["Gold<br/>group by product + month"]
        J --> J1[("gold_demand_summary")]
    end

    subgraph READ["4 · Read a layer"]
        K["GET /data/gold<br/>token"] --> L{"Token has the<br/>gold_read role?"}
        L -- no --> L1["403 Forbidden"]
        L -- yes --> M["Query that layer's container"] --> N["JSON rows"]
    end

    C -. token .-> D
    C -. token .-> K
    H1 & I1 & J1 -.-> M
```

| File | Role |
|------|------|
| `main.py` | API: login, token checks, `/upload`, `/data/{layer}` |
| `ingest.py` | Pipeline: blob → bronze → silver → gold |
| `users.py` | User accounts and roles; also the command to create users |
| `azure_clients.py` | Shared Blob Storage and Cosmos DB connections |

## Setup

1. Start Docker Desktop, then the emulators (first time: see the course `docker run` commands):
   ```
   docker start azurite-blob cosmos-emulator
   ```
2. Install dependencies: `pip install -r requirements.txt`
3. Create your settings file: `Copy-Item .env.example .env`. The example holds the public emulator
   defaults; `.env` is git-ignored, so real Azure keys go only there.
4. Create at least one user (you are asked for the password):
   ```
   python users.py alice bronze_read silver_read gold_read
   ```

## Users and roles

| Role | Can read |
|------|----------|
| `bronze_read` | `GET /data/bronze` |
| `silver_read` | `GET /data/silver` |
| `gold_read` | `GET /data/gold` |

Running `python users.py <username> <role> ...` again for an existing user replaces their password and
roles. Roles are stored in the login token, so changes apply at the user's next login.
Any logged-in user can call `/upload`.

## Run the pipeline

1. Start the API: `uvicorn main:app --reload`, then open http://127.0.0.1:8000/docs
2. `POST /token` to log in, click **Authorize** and paste the `access_token`.
3. `POST /upload` with the CSV → saved to the `raw-uploads` blob container with a timestamp prefix.
4. Ingest the newest upload (or pass a blob name): `python ingest.py`
5. `GET /data/{layer}` to read a layer; optional `product_id` filter and `limit` (1–1000, default 100).

| Layer  | Cosmos container      | Contents                                                       |
|--------|-----------------------|----------------------------------------------------------------|
| Bronze | `bronze_demand`       | Every CSV row as text, tidied headers/whitespace, plus lineage |
| Silver | `silver_demand`       | Typed, validated, de-duplicated rows + final price, revenue    |
| Gold   | `gold_demand_summary` | Monthly demand/revenue summary per product                     |

Gold documents are keyed by product and month, so each run overwrites them with the latest file's figures.

## Inspect the data

- Cosmos: http://localhost:1235 (Data Explorer)
- Blob: VS Code Azure extension → Workspace → Attached Storage Accounts → Local Emulator
