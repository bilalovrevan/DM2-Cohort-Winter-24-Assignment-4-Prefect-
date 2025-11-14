import os
import pandas as pd
from dotenv import load_dotenv
from prefect import flow, task
from azure.storage.blob import ContainerClient

# -------------------------------------------------------------------
# Prefect standalone mode (no external API server required)
# -------------------------------------------------------------------
os.environ["PREFECT_API_MODE"] = "standalone"
os.environ["PREFECT_API_URL"] = ""

# Load environment variables
load_dotenv()


def log(msg: str):
    """Simple logging helper for clean terminal output."""
    print(f"\n🔵 {msg}\n")


# ---------------------- TASKS --------------------------------------


@task
def load_csv(path: str) -> pd.DataFrame:
    """Load a CSV file from local storage."""
    log(f"Loading CSV → {path}")
    df = pd.read_csv(path)
    log(f"Loaded {len(df)} rows from {path}")
    return df


@task
def download_azure_blob_jsonl() -> str:
    """
    Download support_tickets.jsonl from Azure Blob Storage using Container SAS URL.
    The SAS URL must point to the *container*, not the blob.
    """
    sas_url = os.getenv("AZURE_BLOB_SAS_URL")
    if not sas_url:
        raise ValueError("AZURE_BLOB_SAS_URL not found in .env file!")

    sas_url = sas_url.strip().strip('"').strip("'")  # Clean quotes if any

    log("Downloading support_tickets.jsonl from Azure Blob Storage...")

    # Initialize ContainerClient using SAS URL
    container_client = ContainerClient.from_container_url(sas_url)

    blob_name = "support_tickets.jsonl"
    blob_client = container_client.get_blob_client(blob_name)

    save_path = "data/bronze/support_tickets.jsonl"
    os.makedirs(os.path.dirname(save_path), exist_ok=True)

    with open(save_path, "wb") as f:
        f.write(blob_client.download_blob().readall())

    log(f"Support tickets downloaded successfully → {save_path}")
    return save_path


@task
def load_jsonl(path: str) -> pd.DataFrame:
    """Load a JSONL file into a DataFrame (one JSON per line)."""
    log(f"Loading JSONL → {path}")
    df = pd.read_json(path, lines=True)
    log(f"Loaded {len(df)} ticket rows.")
    return df


@task
def clean_customers(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize customer fields."""
    log("Cleaning customers...")
    return df.rename(columns={"id": "customer_id", "name": "customer_name"})


@task
def clean_orders(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize orders fields and parse datetime."""
    log("Cleaning orders...")
    df = df.rename(
        columns={
            "id": "order_id",
            "customer": "customer_id",
            "ordered_at": "order_date",
        }
    )
    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")
    return df


@task
def clean_items(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize order items fields."""
    log("Cleaning items...")
    return df.rename(columns={"id": "item_id", "order_id": "order_id", "sku": "sku"})


@task
def clean_products(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize product fields."""
    log("Cleaning products...")
    df = df.rename(
        columns={
            "sku": "sku",
            "name": "product_name",
            "type": "product_type",
            "price": "product_price",
            "description": "product_description",
        }
    )
    df["product_price"] = df["product_price"].astype(float)
    return df


@task
def enrich_orders(orders, items, products):
    """
    Build intermediate enriched dataset:
    items + products + orders (line-level).
    """
    log("Merging items, products, and orders into enriched dataset...")
    df = items.merge(products, on="sku", how="left")
    df = df.merge(orders, on="order_id", how="left")
    df["line_total"] = df["product_price"]
    log(f"Enriched dataset created → {len(df)} rows")
    return df


@task
def build_orders_mart(df):
    """
    Create GOLD mart: one row per order
    - total_order_value
    - item_count
    """
    log("Building GOLD orders mart...")
    mart = (
        df.groupby(["order_id", "customer_id", "order_date"])
        .agg(
            total_order_value=("line_total", "sum"),
            item_count=("sku", "count"),
        )
        .reset_index()
    )
    log(f"Orders mart created → {len(mart)} rows")
    return mart


@task
def add_ticket_counts(orders_mart, tickets):
    """Add ticket_count per order to GOLD mart."""
    log("Calculating ticket_count per order...")

    if "order_id" not in tickets.columns:
        raise KeyError("Tickets JSONL must contain 'order_id' field.")

    counts = (
        tickets.groupby("order_id")
        .agg(ticket_count=("order_id", "count"))
        .reset_index()
    )

    merged = orders_mart.merge(counts, on="order_id", how="left")
    merged["ticket_count"] = merged["ticket_count"].fillna(0).astype(int)

    log("ticket_count column added.")
    return merged


@task
def save_csv(df, path):
    """Save a DataFrame as CSV."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_csv(path, index=False)
    log(f"Saved CSV → {path}")


@task
def generate_kpi_reports(orders_mart):
    """
    Generate KPI metrics from GOLD mart:
    - Average order value
    - Average items per order
    - Average tickets per order
    Saves results to: reports/kpi_report.csv
    """
    log("Generating KPI report...")

    avg_order_value = orders_mart["total_order_value"].mean()
    avg_items = orders_mart["item_count"].mean()
    avg_tickets = orders_mart["ticket_count"].mean()

    kpi_df = pd.DataFrame(
        {
            "metric": [
                "avg_order_value",
                "avg_items_per_order",
                "avg_tickets_per_order",
            ],
            "value": [avg_order_value, avg_items, avg_tickets],
        }
    )

    output_path = "reports/kpi_report.csv"
    os.makedirs("reports", exist_ok=True)
    kpi_df.to_csv(output_path, index=False)

    log(f"KPI report saved → {output_path}")
    return output_path


# ---------------------- FLOW --------------------------------------


@flow(name="restaurant-etl")
def restaurant_etl():
    log("🚀 ETL pipeline STARTED")

    # Load bronze CSV files
    customers_raw = load_csv("data/bronze/raw_customers.csv")
    orders_raw = load_csv("data/bronze/raw_orders.csv")
    items_raw = load_csv("data/bronze/raw_items.csv")
    products_raw = load_csv("data/bronze/raw_products.csv")

    # Download & load Azure support tickets
    jsonl_path = download_azure_blob_jsonl()
    tickets_df = load_jsonl(jsonl_path)

    # Silver transformations
    customers_clean = clean_customers(customers_raw)
    orders_clean = clean_orders(orders_raw)
    items_clean = clean_items(items_raw)
    products_clean = clean_products(products_raw)

    # Intermediate enriched dataset
    enriched_orders = enrich_orders(orders_clean, items_clean, products_clean)

    # Gold mart + ticket counts
    orders_mart = build_orders_mart(enriched_orders)
    orders_mart_with_tickets = add_ticket_counts(orders_mart, tickets_df)

    # Save silver CSVs
    save_csv(customers_clean, "data/silver/customers.csv")
    save_csv(orders_clean, "data/silver/orders.csv")
    save_csv(items_clean, "data/silver/items.csv")
    save_csv(products_clean, "data/silver/products.csv")
    save_csv(enriched_orders, "data/silver/orders_enriched.csv")

    # Save gold outputs
    save_csv(orders_mart_with_tickets, "data/gold/orders_mart.csv")

    # Generate KPI report
    generate_kpi_reports(orders_mart_with_tickets)

    log("🌟 ETL pipeline COMPLETED SUCCESSFULLY")


if __name__ == "__main__":
    restaurant_etl()
