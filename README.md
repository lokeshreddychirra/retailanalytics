# Retail Analytics Medallion Demo

This dbt project demonstrates a retail-focused medallion architecture targeting Snowflake with bronze (landing), silver (conformed incrementals), and gold (dimensional) layers. It ships with sample seed data and staged models that evolve raw data into SCD Type 2 dimensions and incremental fact tables.

## Sample data domains
Seven seed tables located under `seeds/raw` mimic a lightweight retail dataset:
- `raw_customers`: shopper contact and loyalty attributes
- `raw_products`: product catalog with list price and cost
- `raw_stores`: store network with geography
- `raw_promotions`: campaign calendar with category discounts
- `raw_orders`: header-level sales orders and promotion usage
- `raw_order_items`: line items for each order
- `raw_inventory_snapshots`: periodic store/product inventory balances

## Layered model breakdown
- **Bronze** (`models/bronze` -> schema `BRONZE`): Canonicalizes the raw seeds, casting types, enforcing naming conventions, and stamping ingestion metadata. Final tables are named by entity (e.g., `BRONZE.CUSTOMERS`).
- **Silver** (`models/silver` -> schema `SILVER`): Incremental, conformed tables (`SILVER.CUSTOMERS`, `SILVER.SALES_ORDER_ITEMS`, etc.) deduplicate on business keys and propagate ingestion timestamps for downstream merges.
- **Gold** (`models/gold` -> schema `GOLD`): Contains incremental dimensional models and fact tables. `dim_customers` and `dim_products` are SCD Type 2, while `dim_stores`, `sales`, `inventory_snapshot`, `store_daily_metrics`, and `category_daily_performance` load incrementally from silver.

Key relationships:
- Silver order lines integrate headers, items, and promotions so the gold `sales` fact can attach surrogate keys and historical product/customer context.
- SCD2 dimensions expose `effective_start`/`effective_end` and are joined to facts using order or snapshot dates to preserve history.
- Gold aggregates refresh only the newly affected dates, aligning with incremental processing expectations.

## Environments
Profiles include `dev`, `qa`, and `prod` targets pointing to Snowflake databases `devcatalog`, `qacatalog`, and `prodcatalog`. Switch environments with `--target` (e.g., `dbt run --target qa --select tag:gold`).

## Schema management
Custom schema generation is overridden so the project only uses the `BRONZE`, `SILVER`, and `GOLD` schemas specified in the layer configs. To clean up earlier runs that created `BRONZE_BRONZE`, `BRONZE_SILVER`, or `BRONZE_GOLD`, execute:
```bash
dbt run-operation cleanup_old_schemas
```

## How to run
1. Update `profiles.yml` with your Snowflake credentials or point to an environment-driven profile.
2. From the project root, execute:
   ```bash
   dbt deps
   dbt seed --select raw
   dbt run --select tag:bronze
   dbt run --select tag:silver
   dbt run --select tag:gold
   dbt test
   ```
   The tag-based runs align with the medallion layers and ensure gold facts/dimensions build on the latest silver staging tables.

## Next ideas
- Swap the CSV seeds for external sources (S3, Snowpipe, etc.) via dbt sources.
- Introduce incremental strategies in bronze once fed by streaming or CDC data sources.
- Add further SCD2 dimensions (e.g., promotions, stores) and extend gold facts for customer lifetime value or promotion lift analyses.







