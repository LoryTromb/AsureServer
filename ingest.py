"""Pull an uploaded CSV from Blob Storage and load it through bronze, silver and gold.

Usage:
    python ingest.py               # newest blob in the uploads container
    python ingest.py <blob_name>   # a specific upload

Layers (one Cosmos container each, all partitioned by /product_id):
    bronze  every source row, lightly cleaned, values still text, plus lineage
    silver  typed, validated, de-duplicated rows with derived price/revenue columns
    gold    monthly demand summary per product
"""

import io
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pandas as pd

from azure_clients import get_blob_container, get_cosmos_container

INT_COLUMNS = ["base_sales", "stock_availability", "demand"]
FLOAT_COLUMNS = [
    "marketing_effect",
    "seasonal_effect",
    "price",
    "discount",
    "competitor_price",
]
TEXT_COLUMNS = ["product_id", "marketing_campaign", "seasonal_trend"]
BUSINESS_COLUMNS = ["date", *TEXT_COLUMNS, *INT_COLUMNS, *FLOAT_COLUMNS, "public_holiday"]

BATCH_SIZE = 100  # Cosmos transactional batch limit
WRITE_THREADS = 8


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def download_blob(blob_name=None):
    container = get_blob_container()

    if blob_name is None:
        blobs = list(container.list_blobs())
        if not blobs:
            sys.exit("No uploads found. Send a CSV to POST /upload first.")
        blob_name = max(blobs, key=lambda b: b.last_modified).name

    return blob_name, container.download_blob(blob_name).readall()


def to_bronze(raw_csv, blob_name):
    """Keep every row as text; only tidy headers, whitespace and fully blank rows."""
    df = pd.read_csv(io.BytesIO(raw_csv), dtype=str, keep_default_na=False)
    df.columns = [re.sub(r"\W+", "_", c.strip()).lower() for c in df.columns]

    missing = set(BUSINESS_COLUMNS) - set(df.columns)
    if missing:
        sys.exit(f"CSV is missing expected columns: {sorted(missing)}")

    df = df.apply(lambda column: column.str.strip())
    df = df[(df != "").any(axis=1)]

    # Cosmos ids may not contain / \ ? #, so derive a safe prefix from the blob name.
    source_id = re.sub(r"[^A-Za-z0-9_.-]", "_", blob_name)
    df.insert(0, "id", [f"{source_id}-{row}" for row in df.index])
    df["source_blob"] = blob_name
    df["source_row"] = df.index + 2  # line number in the CSV (header is line 1)
    df["ingested_at"] = now_iso()

    return df.reset_index(drop=True)


def to_silver(bronze):
    """Cast types, drop invalid rows and duplicates, add derived columns."""
    df = bronze.copy()

    df["date"] = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce")
    for column in INT_COLUMNS + FLOAT_COLUMNS:
        df[column] = pd.to_numeric(df[column], errors="coerce")
    df["public_holiday"] = df["public_holiday"].str.lower().map({"true": True, "false": False})

    valid = (
        df[BUSINESS_COLUMNS].notna().all(axis=1)
        & (df[TEXT_COLUMNS] != "").all(axis=1)
        & (df[INT_COLUMNS + FLOAT_COLUMNS] >= 0).all(axis=1)
        & df["discount"].between(0, 1)
    )
    rejected = int((~valid).sum())
    df = df[valid]

    before = len(df)
    df = df.drop_duplicates(subset=BUSINESS_COLUMNS)
    duplicates = before - len(df)

    df[INT_COLUMNS] = df[INT_COLUMNS].astype(int)
    df["final_price"] = (df["price"] * (1 - df["discount"])).round(2)
    df["revenue"] = (df["demand"] * df["final_price"]).round(2)
    df["price_gap_vs_competitor"] = (df["final_price"] - df["competitor_price"]).round(2)
    df[["price", "competitor_price"]] = df[["price", "competitor_price"]].round(2)
    df[["discount", "marketing_effect"]] = df[["discount", "marketing_effect"]].round(4)
    df["year_month"] = df["date"].dt.strftime("%Y-%m")
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")
    df["processed_at"] = now_iso()

    return df.drop(columns=["ingested_at"]), rejected, duplicates


def to_gold(silver):
    """One document per product and month."""
    gold = (
        silver.groupby(["product_id", "year_month"])
        .agg(
            records=("id", "count"),
            total_demand=("demand", "sum"),
            avg_demand=("demand", "mean"),
            total_revenue=("revenue", "sum"),
            avg_price=("price", "mean"),
            avg_final_price=("final_price", "mean"),
            avg_discount=("discount", "mean"),
            avg_competitor_price=("competitor_price", "mean"),
            avg_stock=("stock_availability", "mean"),
            holiday_records=("public_holiday", "sum"),
        )
        .reset_index()
    )

    gold.insert(0, "id", gold["product_id"] + "-" + gold["year_month"])
    gold["total_demand"] = gold["total_demand"].astype(int)
    gold["holiday_records"] = gold["holiday_records"].astype(int)
    gold["avg_discount"] = gold["avg_discount"].round(4)
    money = ["avg_demand", "total_revenue", "avg_price", "avg_final_price", "avg_competitor_price", "avg_stock"]
    gold[money] = gold[money].round(2)
    gold["source_blob"] = silver["source_blob"].iloc[0]
    gold["processed_at"] = now_iso()

    return gold


def write_layer(env_var, df):
    """Upsert all rows using transactional batches grouped by partition key."""
    container = get_cosmos_container(env_var)
    batches = []

    for product_id, group in df.groupby("product_id"):
        docs = group.to_dict("records")
        for start in range(0, len(docs), BATCH_SIZE):
            batches.append((product_id, docs[start:start + BATCH_SIZE]))

    def write_batch(batch):
        product_id, docs = batch
        container.execute_item_batch([("upsert", (doc,)) for doc in docs], partition_key=product_id)

    with ThreadPoolExecutor(WRITE_THREADS) as pool:
        list(pool.map(write_batch, batches))

    return container.id


def main():
    started = time.time()
    blob_name, raw_csv = download_blob(sys.argv[1] if len(sys.argv) > 1 else None)
    print(f"Downloaded {blob_name} ({len(raw_csv):,} bytes)")

    bronze = to_bronze(raw_csv, blob_name)
    name = write_layer("COSMOS_BRONZE_CONTAINER", bronze)
    print(f"Bronze: {len(bronze):,} rows -> {name}")

    silver, rejected, duplicates = to_silver(bronze)
    name = write_layer("COSMOS_SILVER_CONTAINER", silver)
    print(f"Silver: {len(silver):,} rows -> {name} ({rejected} invalid, {duplicates} duplicates removed)")

    gold = to_gold(silver)
    name = write_layer("COSMOS_CONTAINER", gold)
    print(f"Gold:   {len(gold):,} product-month summaries -> {name}")

    print(f"Done in {time.time() - started:.1f}s")


if __name__ == "__main__":
    main()
