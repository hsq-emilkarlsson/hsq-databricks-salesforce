# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold: B2C Daily Sales
# MAGIC
# MAGIC Aggregerar silver till en analytisk gold-tabell med kornet:
# MAGIC **(sale_date, site_id, product_id)**
# MAGIC
# MAGIC Innehåller: antal ordrar, antal artiklar, intäkter i lokal valuta och SEK.
# MAGIC Uppdateras idempotent via MERGE på merge-nyckeln.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

CATALOG       = "marketing_insight_prod"
SCHEMA        = "salesmanagement"
SILVER_ORDERS = f"{CATALOG}.{SCHEMA}.b2c_silver_orders"
SILVER_LINES  = f"{CATALOG}.{SCHEMA}.b2c_silver_order_lines"
GOLD_TABLE    = f"{CATALOG}.{SCHEMA}.b2c_gold_daily_sales"
FX_TABLE      = f"{CATALOG}.{SCHEMA}.b2c_ref_fx_rates"

# COMMAND ----------

# MAGIC %md ## 1. Bygg aggregat

# COMMAND ----------

orders = spark.table(SILVER_ORDERS).select(
    "order_no", "site_id", "place_date", "currency",
)

lines = spark.table(SILVER_LINES).select(
    "order_no", "site_id",
    "product_id", "product_name", "brand",
    "quantity", "gross_price", "net_price",
    "tax_rate", "is_gift", "is_bonus_item",
)

# Senaste FX-kurs per valuta
fx = (
    spark.table(FX_TABLE)
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("currency").orderBy(F.col("valid_from").desc())
    ))
    .filter(F.col("_rn") == 1)
    .select("currency", "rate_to_sek")
)

# Join lines → orders för att få datum och valuta per rad
joined = lines.join(
    orders.select("order_no", "site_id", "place_date", "currency"),
    on=["order_no", "site_id"],
    how="inner",
)

# Aggregera till kornet (sale_date, site_id, product_id)
# product_name/brand via first() — lokal per marknad, gruppering skapar annars
# dubbla rader på merge-nyckeln (t.ex. "Endurance Blades" vs "Lames endurance")
agg = (
    joined
    .withColumn("sale_date", F.to_date(F.col("place_date")))
    .groupBy("sale_date", "site_id", "product_id", "currency")
    .agg(
        F.first("product_name").alias("product_name"),
        F.first("brand").alias("brand"),
        F.countDistinct("order_no").alias("order_count"),
        F.sum("quantity").alias("total_quantity"),
        F.count("*").alias("line_count"),
        F.sum("gross_price").alias("gross_revenue"),
        F.sum("net_price").alias("net_revenue"),
        F.avg("tax_rate").alias("avg_tax_rate"),
        F.sum(F.when(F.col("is_gift"), 1).otherwise(0)).alias("gift_lines"),
        F.sum(F.when(F.col("is_bonus_item"), 1).otherwise(0)).alias("bonus_lines"),
    )
)

# SEK-konvertering via join mot FX-tabell
gold = (
    agg
    .join(fx, on="currency", how="left")
    .withColumn("gross_revenue_sek", F.round(F.col("gross_revenue") * F.col("rate_to_sek"), 2))
    .withColumn("net_revenue_sek",   F.round(F.col("net_revenue")   * F.col("rate_to_sek"), 2))
    .drop("rate_to_sek")
    .withColumn("gold_updated_at", F.current_timestamp())
)

print(f"Gold rows to write: {gold.count():,}")

# COMMAND ----------

# MAGIC %md ## 2. Skapa tabell (om ej finns) + migrera schema + MERGE

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_TABLE} (
  sale_date           DATE      NOT NULL,
  site_id             STRING    NOT NULL,
  product_id          STRING    NOT NULL,
  product_name        STRING,
  brand               STRING,
  currency            STRING,
  order_count         BIGINT,
  total_quantity      DOUBLE,
  line_count          BIGINT,
  gross_revenue       DOUBLE,
  net_revenue         DOUBLE,
  avg_tax_rate        DOUBLE,
  gift_lines          BIGINT,
  bonus_lines         BIGINT,
  gross_revenue_sek   DOUBLE,
  net_revenue_sek     DOUBLE,
  gold_updated_at     TIMESTAMP
)
USING DELTA
PARTITIONED BY (site_id)
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'true',
  'delta.autoOptimize.optimizeWrite' = 'true'
)
""")

# Schema-migration: lägg till SEK-kolumner om tabellen skapades utan dem
existing_cols = {f.name for f in spark.table(GOLD_TABLE).schema.fields}
for col_name, col_type in [("gross_revenue_sek", "DOUBLE"), ("net_revenue_sek", "DOUBLE")]:
    if col_name not in existing_cols:
        spark.sql(f"ALTER TABLE {GOLD_TABLE} ADD COLUMN {col_name} {col_type}")
        print(f"Added column: {col_name}")

gold_dt = DeltaTable.forName(spark, GOLD_TABLE)
merge_key = "tgt.sale_date = src.sale_date AND tgt.site_id = src.site_id AND tgt.product_id = src.product_id"
update_cols = [f.name for f in gold_dt.toDF().schema.fields
               if f.name not in ("sale_date", "site_id", "product_id")]

(
    gold_dt.alias("tgt")
    .merge(gold.alias("src"), merge_key)
    .whenMatchedUpdate(set={c: f"src.{c}" for c in update_cols})
    .whenNotMatchedInsertAll()
    .execute()
)

final_count = spark.table(GOLD_TABLE).count()
print(f"b2c_gold_daily_sales row count: {final_count:,}")

# COMMAND ----------

# MAGIC %md ## 3. Snabbkontroll

# COMMAND ----------

print("=== Omsättning per marknad i lokal valuta och SEK ===")
spark.sql(f"""
    SELECT site_id,
           MAX(currency)                       AS local_currency,
           SUM(order_count)                    AS total_orders,
           CAST(SUM(total_quantity) AS BIGINT)  AS total_articles,
           ROUND(SUM(gross_revenue), 2)        AS gross_revenue_local,
           ROUND(SUM(gross_revenue_sek), 2)    AS gross_revenue_sek,
           MIN(sale_date)                      AS first_sale,
           MAX(sale_date)                      AS last_sale
    FROM {GOLD_TABLE}
    GROUP BY site_id
    ORDER BY gross_revenue_sek DESC
""").show(truncate=False)

print("=== Topp 10 produkter totalt (SEK) ===")
spark.sql(f"""
    SELECT product_id, product_name, brand,
           SUM(order_count)                    AS total_orders,
           CAST(SUM(total_quantity) AS BIGINT)  AS total_qty,
           ROUND(SUM(gross_revenue_sek), 2)    AS gross_revenue_sek
    FROM {GOLD_TABLE}
    GROUP BY product_id, product_name, brand
    ORDER BY gross_revenue_sek DESC
    LIMIT 10
""").show(truncate=False)
