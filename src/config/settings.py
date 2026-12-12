"""Unity Catalog names for the top spenders pipeline."""

CATALOG = "top_spenders"
RAW_SCHEMA = "raw"
RAW_VOLUME = "top_spenders"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}"
SILVER = f"{CATALOG}.{SILVER_SCHEMA}"
GOLD = f"{CATALOG}.{GOLD_SCHEMA}"

GOLD_TABLES = {
    "customer_spending": f"{GOLD}.customer_spending",
    "unmatched_fx_orders": f"{GOLD}.unmatched_fx_orders",
}

SILVER_TABLES = {
    "customers": f"{SILVER}.customers",
    "quarantine_customers": f"{SILVER}.quarantine_customers",
    "orders": f"{SILVER}.orders",
    "quarantine_orders": f"{SILVER}.quarantine_orders",
    "order_lines": f"{SILVER}.order_lines",
    "quarantine_order_lines": f"{SILVER}.quarantine_order_lines",
    "products": f"{SILVER}.products",
    "quarantine_products": f"{SILVER}.quarantine_products",
    "fx_rates": f"{SILVER}.fx_rates",
    "quarantine_fx_rates": f"{SILVER}.quarantine_fx_rates",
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
