# E-Commerce Sales Data Engineering Pipeline

An end-to-end data pipeline on **Databricks** using the **Medallion Architecture** (Bronze → Silver → Gold), built with **Lakeflow Spark Declarative Pipelines (SDP)** and **PySpark**. It ingests daily order-export CSV files, cleans and validates them, and produces business-ready analytics that power an AI/BI dashboard.
<img width="1655" height="756" alt="image" src="https://github.com/user-attachments/assets/869129c0-2851-4d13-a123-880960237585" />


## Table of Contents

- [Architecture](#architecture)
- [Layer Details](#layer-details)
- [Data Quality Rules](#data-quality-rules)
- [Key Design Decisions](#key-design-decisions)
- [Dashboard](#dashboard)
- [Tech Stack](#tech-stack)
- [Repository Structure](#repository-structure)
- [How to Run](#how-to-run)
- [Project Status](#project-status)
- [Known Limitations](#known-limitations)
- [Author](#author)

## Architecture

```
CSV files
   │
   ▼
Unity Catalog Volume (landing folder)
   │
   ▼
BRONZE  → Auto Loader ingestion, raw strings + ingestion metadata
   │
   ▼
SILVER  → clean → type → validate → valid / rejected
   │
   ▼
GOLD    → delivered-order aggregations
   │
   ▼
Databricks AI/BI Dashboard
```

## Layer Details

### Bronze
| Table | Description |
|-------|-------------|
| `bronze_orders_sdp` | Streaming table. Incremental CSV ingestion with Auto Loader (`cloudFiles`). All source columns kept as strings, plus `ingestion_timestamp` and `source_file_name`. |

### Silver
| Table | Description |
|-------|-------------|
| `silver_orders_cleaned` | Trims spaces, normalizes repeated whitespace, standardizes text (`initcap` / `upper`). |
| `silver_orders_typed` | Converts blank strings to NULL, casts `order_date` → DATE, `quantity` → INT, `unit_price` → DECIMAL(12,2), and derives `order_amount = quantity × unit_price`. |
| `silver_orders` | Records that pass all business validation rules. |
| `silver_orders_rejected` | Records that fail one or more rules, with rejection reasons. |

### Gold
| Table | Type | Description |
|-------|------|-------------|
| `gold_delivered_orders` | Streaming table | Reusable input containing only `Delivered` orders. |
| `gold_city_sales` | Materialized view | Delivered order count, revenue, average order value and revenue rank by city. |
| `gold_category_sales` | Materialized view | Delivered order count, units sold, revenue, average order value and rank by category. |
| `gold_product_sales` | Materialized view | Order-record count, units sold, revenue, average selling price and rank by product. |
| `gold_payment_analysis` | Materialized view | Delivered order count, revenue, average transaction value and rank by payment mode. |

## Data Quality Rules

| Rule | Field | Requirement |
|------|-------|-------------|
| R1 | `order_id` | Must not be NULL or empty |
| R2 | `order_date` | Must be a valid date (supports `dd/MM/yyyy` and `yyyy-MM-dd`) |
| R3 | `quantity` | Must be greater than 0 |
| R4 | `unit_price` | Must be greater than 0 |
| R5 | `customer_id`, `product_name`, `category`, `city`, `payment_mode` | Must not be empty |
| R6 | `order_status` | Must be one of Delivered, Shipped, Pending, Cancelled or Returned |

Customer name is allowed to be empty per the project specification. Invalid records are routed to `silver_orders_rejected` with their reasons, so no data is silently dropped.

## Key Design Decisions

- **Bronze stays raw.** All columns are ingested as strings, so malformed values are never lost or failed at ingestion.
- **Safe type conversion.** `try_cast` and `try_to_timestamp` turn bad values into NULL so validation rules can catch them instead of crashing the pipeline.
- **Delivered-only revenue.** Cancelled, Returned, Pending and Shipped orders are excluded from revenue so sales are not inflated. They stay in Silver for lifecycle reporting.
- **Right table type for the job.** Streaming tables for incremental layers (Bronze, Silver, delivered orders) and materialized views for aggregates.
- **Separate table names for SDP.** `bronze_orders_sdp` avoids colliding with any existing batch `bronze_orders` table.

## Dashboard

Built with Databricks AI/BI on top of the Silver and Gold tables:

- **KPIs:** 2K total orders, 1.25K delivered (62.5% delivery rate), ~6.02M delivered revenue, average order value ~4,818.57, 3.77K units sold, 185 cancelled orders (9.3% cancellation rate)
- **Delivered-revenue analytics** by city, category, product and payment mode (Gold)
- **Monthly revenue trend** and top / bottom 10 products by revenue
- **Order status distribution** (calculated from Silver, since an order-summary Gold table is still planned)

## Tech Stack

Databricks (Free Edition) · Lakeflow Spark Declarative Pipelines · PySpark · Auto Loader · Delta Lake · Unity Catalog Volumes · Databricks AI/BI Dashboards

## Repository Structure

```
├── 01_bronze_layer.py          # Bronze: Auto Loader ingestion
├── 02_silver_layer.py          # Silver: cleaning, typing, validation
├── 03_gold_layer.py            # Gold: delivered-order aggregations
├── notebooks/
│   └── 02_bronze_validation    # Bronze acceptance checks
├── images/
│   └── dashboard.png           # Dashboard screenshot
├── docs/
│   └── Pipeline_Documentation.pdf
└── README.md
```

## How to Run

1. Create a Unity Catalog volume and upload the source CSV to the `landing` folder.
2. Create a Lakeflow Spark Declarative Pipeline and add the Bronze, Silver and Gold source files.
3. Set the target catalog and schema, then run the pipeline.
4. Validate each layer (row counts, schema, rejected records) using the validation notebook.
5. Build the dashboard on the Silver and Gold tables.

**Dataset:** [E-commerce orders CSV](https://drive.google.com/file/d/1zpMPFwqGo4nLqRgBOivqmzBt1SiWCdyY/view?usp=sharing)

Expected source columns: `order_id`, `order_date`, `customer_id`, `customer_name`, `city`, `product_name`, `category`, `quantity`, `unit_price`, `payment_mode`, `order_status`.

## Project Status

- ✅ Bronze layer: Auto Loader ingestion with metadata
- ✅ Silver layer: cleaning, standardization, type conversion, validation, valid / rejected split
- ✅ Gold layer: delivered orders, city, category, product and payment analytics
- ✅ Dashboard on Silver and Gold tables
- 🔄 Planned: duplicate handling (once the order grain is confirmed)
- 🔄 Planned: `gold_order_summary` (order lifecycle and status distribution)
- 🔄 Planned: `gold_sales_summary` (overall delivered-sales KPIs)
- 🔄 Planned: Bronze → Silver → Gold row-count reconciliation checks

## Known Limitations

- Duplicate handling is not implemented yet. Deduplication depends on the true business grain, because `order_id` alone may not be unique if an order contains multiple product lines.
- Order counts use `count("*")`, which counts order records, not necessarily distinct order IDs.
