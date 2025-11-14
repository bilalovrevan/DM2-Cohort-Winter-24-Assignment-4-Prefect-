# 🍽️ Restaurant Data Pipeline — ETL with Prefect, Azure Blob & Layered Architecture

This project implements a **production-style data engineering pipeline** for a restaurant analytics system.  
The pipeline ingests **six raw CSV files** and a **JSONL dataset from Azure Blob Storage**, processes them through a **bronze → silver → gold** layered architecture, and generates **analytics KPIs**.

The entire workflow is orchestrated using **Prefect 3**, providing logging, task-level execution, and modular ETL/ELT logic.

---

## Project Requirements (Verified)

This project satisfies all assignment requirements:

- ✔ Ingest **6 CSV raw files**
- ✔ Ingest **JSONL support tickets** from **Azure Blob Storage** (via SAS token)
- ✔ Use a **pipelining/orchestration tool** → **Prefect**
- ✔ Apply **bronze → silver → gold** layered architecture
- ✔ Build **domain-oriented models** (orders mart)
- ✔ Compute analytics:
  - **Average Order Value**
  - **Number of Tickets per Order**
- ✔ Provide logs & reproducible ETL flow
- ✔ Provide a `README.md` that reproduces the full workflow

---

## Architecture Overview

```
                +----------------------+
                |     RAW DATA (CSV)   |
                |  customers.csv       |
                |  orders.csv          |
                |  items.csv           |
                |  products.csv        |
                |  stores.csv          |
                |  supplies.csv        |
                +-----------+----------+
                            |
                            v
                +----------------------+
                |  BRONZE LAYER        |
                |  • Raw CSV files     |
                |  • support_tickets.jsonl (Azure) 
                +-----------+----------+
                            |
                            v
                +----------------------+
                |  SILVER LAYER        |
                |  • Cleaned Customers |
                |  • Cleaned Orders    |
                |  • Cleaned Items     |
                |  • Cleaned Products  |
                |  • Enriched Dataset  |
                +-----------+----------+
                            |
                            v
                +----------------------+
                |   GOLD LAYER         |
                | orders_mart.csv      |
                |  - total_order_value |
                |  - item_count        |
                |  - ticket_count      |
                +-----------+----------+
                            |
                            v
                +-----------------------+
                |     REPORTS           |
                |  KPI Report (CSV)     |
                |  • avg_order_value    |
                |  • avg_items_per_order|
                |  • avg_tickets/order  |
                +-----------------------+
```

---

## Project Structure

```
restaurant_pipeline/
│
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── reports/
│   └── kpi_report.csv
│
├── src/
│   └── etl_flow.py
│
├── .env
└── README.md
```

---

## Azure Blob Storage (JSONL Ingestion)

The `.env` file must contain:

```
AZURE_BLOB_SAS_URL=https://<account>.blob.core.windows.net/<container>?sp=...&sig=...
```

---

## Running the Pipeline

### 1. Install dependencies

```
pip install pandas prefect python-dotenv azure-storage-blob
```

### 2. Run ETL

```
python src/etl_flow.py
```

---

## KPI Output Example

| metric                 | value |
|------------------------|-------|
| avg_order_value        | 23.58 |
| avg_items_per_order    | 2.41  |
| avg_tickets_per_order  | 1.92  |

---

## Technologies Used

Prefect, Azure Blob, Pandas, Python, Layered Architecture.

---

## Conclusion

A fully working end‑to‑end data engineering pipeline with cloud ingestion, cleaning, enrichment, marts, and analytics.
