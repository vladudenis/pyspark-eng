"""Unity Catalog names for the top spenders pipeline."""

CATALOG = "top_spenders"
RAW_SCHEMA = "raw"
RAW_VOLUME = "top_spenders"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}"
SILVER = f"{CATALOG}.{SILVER_SCHEMA}"

SILVER_TABLES = {
    "customers": f"{SILVER}.customers",
    "quarantine_customers": f"{SILVER}.quarantine_customers",
    "orders": f"{SILVER}.orders",
    "quarantine_orders": f"{SILVER}.quarantine_orders",
}

BRONZE_TABLES = {
    "customers": f"{BRONZE}.customers",
    "products": f"{BRONZE}.products",
    "orders": f"{BRONZE}.orders",
    "order_lines": f"{BRONZE}.order_lines",
    "fx_rates": f"{BRONZE}.fx_rates",
}

# Relative to data/raw/top_spenders locally. On Databricks the same suffixes are
# matched inside volumes in top_spenders.raw.
RAW_FILES = {
    "customers": "crm/customers.csv",
    "products": "catalog/products.csv",
    "orders": [
        "commerce/orders_2026-01.csv",
        "commerce/orders_2026-02.csv",
    ],
    "order_lines": "commerce/order_lines.csv",
    "fx_rates": "finance/fx_rates.csv",
}
