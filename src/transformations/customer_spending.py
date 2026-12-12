"""Silver to gold transformation for customer spending.

Revenue is converted to EUR with the FX rate of the order date. An order whose
lines do not all have a rate is not priced: it is left out of the spending and
average order value, counted in ``orders_with_missing_fx``, and listed
separately. Customers without completed orders stay in the output with zeros.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import SILVER_TABLES

COMPLETED_STATUS = "completed"

ORDER_COLUMNS = ["order_id", "customer_id", "order_ts", "rate_date"]
COUNT_COLUMNS = ["total_orders", "total_items", "orders_with_missing_fx"]
AMOUNT_COLUMNS = ["total_spending_eur", "average_order_value_eur"]


def completed_orders(orders: DataFrame) -> DataFrame:
    """Completed orders with ``rate_date``, the day whose FX rate applies."""
    return orders.filter(F.col("status") == COMPLETED_STATUS).select(
        "order_id",
        "customer_id",
        "currency",
        "order_ts",
        F.to_date("order_ts").alias("rate_date"),
    )


def order_line_revenue(orders: DataFrame, order_lines: DataFrame, fx_rates: DataFrame) -> DataFrame:
    """One row per line of a completed order, with ``revenue_eur``.

    Orders without lines are dropped. A line without a rate keeps a null
    ``eur_per_unit`` and a null ``revenue_eur``.
    """
    lines = order_lines.select("order_id", "line_id", "quantity", "unit_price")
    rates = fx_rates.select("currency", "rate_date", "eur_per_unit")
    return (
        completed_orders(orders)
        .join(lines, on="order_id", how="inner")
        .join(rates, on=["currency", "rate_date"], how="left")
        .withColumn(
            "revenue_eur",
            F.col("quantity") * F.col("unit_price") * F.col("eur_per_unit"),
        )
    )


def unmatched_fx_orders(order_revenue: DataFrame) -> DataFrame:
    """Orders that have at least one line without an FX rate."""
    return (
        order_revenue.filter(F.col("eur_per_unit").isNull())
        .select("order_id", "customer_id", "currency", "rate_date")
        .dropDuplicates()
    )


def order_summary(order_revenue: DataFrame) -> DataFrame:
    """One row per order. ``has_complete_fx`` is true when every line has a rate."""
    return (
        order_revenue.groupBy(*ORDER_COLUMNS)
        .agg(
            F.sum("revenue_eur").alias("order_revenue_eur"),
            F.sum("quantity").alias("order_items"),
            F.count("line_id").alias("line_count"),
            F.count("eur_per_unit").alias("matched_fx_lines"),
        )
        .withColumn("has_complete_fx", F.col("matched_fx_lines") == F.col("line_count"))
    )


def customer_totals(orders_summary: DataFrame) -> DataFrame:
    """One row per customer that has completed orders."""
    priced_revenue = F.when(F.col("has_complete_fx"), F.col("order_revenue_eur"))
    return orders_summary.groupBy("customer_id").agg(
        F.count("order_id").alias("total_orders"),
        F.sum("order_items").alias("total_items"),
        F.sum(priced_revenue).alias("total_spending_eur"),
        F.avg(priced_revenue).alias("average_order_value_eur"),
        F.min("rate_date").alias("first_order_date"),
        F.max("rate_date").alias("last_order_date"),
        F.sum(F.when(~F.col("has_complete_fx"), 1).otherwise(0)).alias("orders_with_missing_fx"),
    )


def with_customers(customers: DataFrame, totals: DataFrame) -> DataFrame:
    """Keep every customer. Customers without orders get zeros and no order dates.

    A customer whose orders all lack a rate keeps null spending, which means
    unknown, not zero. ``fx_data_complete`` tells the two apart.
    """
    no_orders = F.col("total_orders") == 0
    return (
        customers.select("customer_id", "full_name")
        .join(totals, on="customer_id", how="left")
        .fillna(0, subset=COUNT_COLUMNS)
        .withColumns(
            {name: F.when(no_orders, 0).otherwise(F.col(name)) for name in AMOUNT_COLUMNS}
        )
        .withColumn("fx_data_complete", F.col("orders_with_missing_fx") == 0)
    )


def build_gold_customer_spending(
    customers: DataFrame,
    orders: DataFrame,
    order_lines: DataFrame,
    fx_rates: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Return ``(customer_spending, unmatched_fx_orders)`` from the silver tables."""
    order_revenue = order_line_revenue(orders, order_lines, fx_rates)
    totals = customer_totals(order_summary(order_revenue))
    return with_customers(customers, totals), unmatched_fx_orders(order_revenue)


def transform_customer_spending(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Read the silver tables and return ``(customer_spending, unmatched_fx_orders)``."""
    return build_gold_customer_spending(
        spark.table(SILVER_TABLES["customers"]),
        spark.table(SILVER_TABLES["orders"]),
        spark.table(SILVER_TABLES["order_lines"]),
        spark.table(SILVER_TABLES["fx_rates"]),
    )
