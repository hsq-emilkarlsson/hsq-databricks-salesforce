# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver: B2C Orders Transform
# MAGIC
# MAGIC Reads from `b2c_bronze_orders`, parses `raw_payload` JSON, and writes two silver tables:
# MAGIC - `b2c_silver_orders`      — one row per order (flattened)
# MAGIC - `b2c_silver_order_lines` — one row per product line item (exploded)
# MAGIC
# MAGIC Idempotent: MERGE on `(order_no, site_id)`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType,
    BooleanType, TimestampType, IntegerType, ArrayType
)
from delta.tables import DeltaTable

CATALOG        = "marketing_insight_prod"
SCHEMA         = "salesmanagement"
BRONZE_TABLE   = f"{CATALOG}.{SCHEMA}.b2c_bronze_orders"
SILVER_ORDERS  = f"{CATALOG}.{SCHEMA}.b2c_silver_orders"
SILVER_LINES   = f"{CATALOG}.{SCHEMA}.b2c_silver_order_lines"

# COMMAND ----------

# MAGIC %md ## 1. Read bronze

# COMMAND ----------

bronze = spark.table(BRONZE_TABLE)
print(f"Bronze row count: {bronze.count():,}")

# COMMAND ----------

# MAGIC %md ## 2. Build silver_orders (one row per order)

# COMMAND ----------

orders = (
    bronze
    .withColumn("_p",              F.col("raw_payload"))
    # --- order identifiers ---
    .withColumn("order_no",        F.col("order_no"))
    .withColumn("site_id",         F.col("site_id"))
    .withColumn("invoice_no",      F.get_json_object("_p", "$.invoiceNo"))
    .withColumn("channel_type",    F.get_json_object("_p", "$.channelType"))
    # --- dates (cast from STRING) ---
    .withColumn("place_date",      F.to_timestamp(F.get_json_object("_p", "$.placeDate")))
    .withColumn("creation_date",   F.to_timestamp(F.col("creation_date")))
    .withColumn("last_modified",   F.to_timestamp(F.col("last_modified")))
    # --- statuses (already in bronze) ---
    .withColumn("status",          F.col("status"))
    .withColumn("payment_status",  F.col("payment_status"))
    .withColumn("shipping_status", F.col("shipping_status"))
    .withColumn("export_status",   F.col("export_status"))
    .withColumn("confirmation_status", F.col("confirmation_status"))
    # --- totals (bronze has pre-extracted totals; also pull from payload for completeness) ---
    .withColumn("currency",        F.col("currency"))
    .withColumn("order_total",     F.col("order_price_total"))
    .withColumn("product_subtotal",F.col("product_sub_total"))
    .withColumn("product_total",   F.get_json_object("_p", "$.productTotal").cast(DoubleType()))
    .withColumn("shipping_total",  F.col("shipping_total_price"))
    .withColumn("tax_total",       F.col("tax_total"))
    .withColumn("merchandise_total_net",  F.col("merchandize_total_net"))
    .withColumn("merchandise_total_gross",F.col("merchandize_total_gross"))
    .withColumn("taxation_mode",   F.get_json_object("_p", "$.taxation"))
    # --- customer ---
    .withColumn("customer_id",     F.get_json_object("_p", "$.customerInfo.customerId"))
    .withColumn("customer_email",  F.col("customer_email"))
    .withColumn("customer_name",   F.col("customer_name"))
    .withColumn("customer_no",     F.col("customer_no"))
    .withColumn("is_guest",        F.get_json_object("_p", "$.customerInfo.guest").cast(BooleanType()))
    .withColumn("customer_locale", F.get_json_object("_p", "$.customerLocale"))
    .withColumn("customer_master_id", F.get_json_object("_p", "$.c_customerMasterID"))
    .withColumn("customer_master_status", F.get_json_object("_p", "$.c_customerMasterStatus"))
    # --- billing address ---
    .withColumn("billing_first_name",  F.get_json_object("_p", "$.billingAddress.firstName"))
    .withColumn("billing_last_name",   F.get_json_object("_p", "$.billingAddress.lastName"))
    .withColumn("billing_address1",    F.get_json_object("_p", "$.billingAddress.address1"))
    .withColumn("billing_address2",    F.get_json_object("_p", "$.billingAddress.address2"))
    .withColumn("billing_city",        F.get_json_object("_p", "$.billingAddress.city"))
    .withColumn("billing_postal_code", F.get_json_object("_p", "$.billingAddress.postalCode"))
    .withColumn("billing_country_code",F.col("billing_country_code"))
    .withColumn("billing_phone",       F.get_json_object("_p", "$.billingAddress.phone"))
    # --- shipping address (from first shipment) ---
    .withColumn("shipping_first_name",  F.get_json_object("_p", "$.shipments[0].shippingAddress.firstName"))
    .withColumn("shipping_last_name",   F.get_json_object("_p", "$.shipments[0].shippingAddress.lastName"))
    .withColumn("shipping_address1",    F.get_json_object("_p", "$.shipments[0].shippingAddress.address1"))
    .withColumn("shipping_address2",    F.get_json_object("_p", "$.shipments[0].shippingAddress.address2"))
    .withColumn("shipping_city",        F.get_json_object("_p", "$.shipments[0].shippingAddress.city"))
    .withColumn("shipping_postal_code", F.get_json_object("_p", "$.shipments[0].shippingAddress.postalCode"))
    .withColumn("shipping_country_code",F.get_json_object("_p", "$.shipments[0].shippingAddress.countryCode"))
    # --- shipping method & delivery ---
    .withColumn("shipping_method",     F.get_json_object("_p", "$.shipments[0].shippingMethod.id"))
    .withColumn("delivery_option",     F.get_json_object("_p", "$.c_deliveryOption"))
    .withColumn("shipment_no",         F.get_json_object("_p", "$.shipments[0].shipmentNo"))
    # --- dealer ---
    .withColumn("dealer_id",           F.get_json_object("_p", "$.shipments[0].c_dealerID"))
    .withColumn("dealer_sap_id",       F.get_json_object("_p", "$.shipments[0].c_dealerSAPID"))
    .withColumn("dealer_email",        F.get_json_object("_p", "$.shipments[0].c_dealerBusinessEmail"))
    .withColumn("dealer_fulfillment",  F.get_json_object("_p", "$.shipments[0].c_dealerFulfillment"))
    # --- payment ---
    .withColumn("payment_method_id",   F.get_json_object("_p", "$.paymentInstruments[0].paymentMethodId"))
    .withColumn("payment_method_name", F.get_json_object("_p", "$.paymentInstruments[0].c_adyenPaymentMethod"))
    .withColumn("payment_amount",      F.get_json_object("_p", "$.paymentInstruments[0].paymentTransaction.amount").cast(DoubleType()))
    .withColumn("payment_transaction_id", F.get_json_object("_p", "$.paymentInstruments[0].paymentTransaction.transactionId"))
    .withColumn("payment_psp_reference", F.get_json_object("_p", "$.paymentInstruments[0].c_Adyen_pspReference"))
    .withColumn("card_type",           F.get_json_object("_p", "$.paymentInstruments[0].paymentCard.cardType"))
    .withColumn("card_last_digits",    F.get_json_object("_p", "$.paymentInstruments[0].paymentCard.numberLastDigits"))
    # --- ERP ---
    .withColumn("erp_order_number",    F.get_json_object("_p", "$.c_erpOrderNumber"))
    .withColumn("erp_order_status",    F.get_json_object("_p", "$.c_erpOrderStatus"))
    .withColumn("erp_export_status",   F.get_json_object("_p", "$.c_erpExportStatus"))
    .withColumn("erp_enabled",         F.get_json_object("_p", "$.c_ERPenabled").cast(BooleanType()))
    # --- email / marketing ---
    .withColumn("email_status",        F.get_json_object("_p", "$.c_emailStatus"))
    .withColumn("newsletter_status",   F.get_json_object("_p", "$.c_newsletterStatus"))
    .withColumn("manual_handling",     F.get_json_object("_p", "$.c_manualHandling"))
    # --- item count (derived) ---
    .withColumn("_items_arr",          F.from_json(
                                            F.get_json_object("_p", "$.productItems"),
                                            ArrayType(StructType([
                                                StructField("quantity", DoubleType()),
                                                StructField("productId", StringType())
                                            ]))
                                        ))
    .withColumn("item_line_count",     F.size(F.col("_items_arr")))
    .withColumn("total_quantity",      F.aggregate(
                                            F.col("_items_arr"),
                                            F.lit(0.0),
                                            lambda acc, x: acc + F.coalesce(x["quantity"], F.lit(0.0))
                                        ).cast(IntegerType()))
    # --- metadata ---
    .withColumn("ingestion_timestamp", F.to_timestamp(F.col("ingestion_timestamp")))
    .withColumn("source_system",       F.col("source_system"))
    .withColumn("load_type",           F.col("load_type"))
    .withColumn("silver_updated_at",   F.current_timestamp())
    .drop("_p", "_items_arr", "raw_payload")
)

# COMMAND ----------

# MAGIC %md ## 3. Create silver_orders table and MERGE

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_ORDERS} (
  order_no                    STRING     NOT NULL,
  site_id                     STRING     NOT NULL,
  invoice_no                  STRING,
  channel_type                STRING,
  place_date                  TIMESTAMP,
  creation_date               TIMESTAMP,
  last_modified               TIMESTAMP,
  status                      STRING,
  payment_status              STRING,
  shipping_status             STRING,
  export_status               STRING,
  confirmation_status         STRING,
  currency                    STRING,
  order_total                 DOUBLE,
  product_subtotal            DOUBLE,
  product_total               DOUBLE,
  shipping_total              DOUBLE,
  tax_total                   DOUBLE,
  merchandise_total_net       DOUBLE,
  merchandise_total_gross     DOUBLE,
  taxation_mode               STRING,
  customer_id                 STRING,
  customer_email              STRING,
  customer_name               STRING,
  customer_no                 STRING,
  is_guest                    BOOLEAN,
  customer_locale             STRING,
  customer_master_id          STRING,
  customer_master_status      STRING,
  billing_first_name          STRING,
  billing_last_name           STRING,
  billing_address1            STRING,
  billing_address2            STRING,
  billing_city                STRING,
  billing_postal_code         STRING,
  billing_country_code        STRING,
  billing_phone               STRING,
  shipping_first_name         STRING,
  shipping_last_name          STRING,
  shipping_address1           STRING,
  shipping_address2           STRING,
  shipping_city               STRING,
  shipping_postal_code        STRING,
  shipping_country_code       STRING,
  shipping_method             STRING,
  delivery_option             STRING,
  shipment_no                 STRING,
  dealer_id                   STRING,
  dealer_sap_id               STRING,
  dealer_email                STRING,
  dealer_fulfillment          STRING,
  payment_method_id           STRING,
  payment_method_name         STRING,
  payment_amount              DOUBLE,
  payment_transaction_id      STRING,
  payment_psp_reference       STRING,
  card_type                   STRING,
  card_last_digits            STRING,
  erp_order_number            STRING,
  erp_order_status            STRING,
  erp_export_status           STRING,
  erp_enabled                 BOOLEAN,
  email_status                STRING,
  newsletter_status           STRING,
  manual_handling             STRING,
  item_line_count             INT,
  total_quantity              INT,
  ingestion_timestamp         TIMESTAMP,
  source_system               STRING,
  load_type                   STRING,
  silver_updated_at           TIMESTAMP
)
USING DELTA
PARTITIONED BY (site_id)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

silver_orders_dt = DeltaTable.forName(spark, SILVER_ORDERS)
cols = [f.name for f in silver_orders_dt.toDF().schema.fields if f.name not in ("order_no", "site_id")]

(
    silver_orders_dt.alias("tgt")
    .merge(
        orders.alias("src"),
        "tgt.order_no = src.order_no AND tgt.site_id = src.site_id"
    )
    .whenMatchedUpdate(
        condition="src.last_modified > tgt.last_modified OR tgt.last_modified IS NULL",
        set={c: f"src.{c}" for c in cols}
    )
    .whenNotMatchedInsertAll()
    .execute()
)

count_orders = spark.table(SILVER_ORDERS).count()
print(f"silver_orders row count: {count_orders:,}")

# COMMAND ----------

# MAGIC %md ## 4. Build silver_order_lines (explode productItems)

# COMMAND ----------

product_item_schema = ArrayType(StructType([
    StructField("itemId",                   StringType()),
    StructField("productId",                StringType()),
    StructField("productName",              StringType()),
    StructField("itemText",                 StringType()),
    StructField("brand",                    StringType()),
    StructField("position",                 IntegerType()),
    StructField("quantity",                 DoubleType()),
    StructField("basePrice",                DoubleType()),
    StructField("grossPrice",               DoubleType()),
    StructField("netPrice",                 DoubleType()),
    StructField("priceAfterItemDiscount",   DoubleType()),
    StructField("priceAfterOrderDiscount",  DoubleType()),
    StructField("tax",                      DoubleType()),
    StructField("adjustedTax",              DoubleType()),
    StructField("taxBasis",                 DoubleType()),
    StructField("taxRate",                  DoubleType()),
    StructField("shipmentId",               StringType()),
    StructField("gift",                     BooleanType()),
    StructField("bonusProductLineItem",     BooleanType()),
    StructField("minOrderQuantity",         DoubleType()),
    StructField("stepQuantity",             DoubleType()),
]))

lines = (
    bronze
    .withColumn(
        "product_items",
        F.from_json(F.get_json_object(F.col("raw_payload"), "$.productItems"), product_item_schema)
    )
    .withColumn("line", F.explode_outer(F.col("product_items")))
    .select(
        F.col("order_no"),
        F.col("site_id"),
        F.col("status"),
        F.to_timestamp(F.col("last_modified")).alias("last_modified"),
        F.to_timestamp(F.col("ingestion_timestamp")).alias("ingestion_timestamp"),
        F.col("line.itemId").alias("item_id"),
        F.col("line.productId").alias("product_id"),
        F.col("line.productName").alias("product_name"),
        F.col("line.brand").alias("brand"),
        F.col("line.position").alias("position"),
        F.col("line.quantity").alias("quantity"),
        F.col("line.basePrice").alias("base_price"),
        F.col("line.grossPrice").alias("gross_price"),
        F.col("line.netPrice").alias("net_price"),
        F.col("line.priceAfterItemDiscount").alias("price_after_item_discount"),
        F.col("line.priceAfterOrderDiscount").alias("price_after_order_discount"),
        F.col("line.tax").alias("tax"),
        F.col("line.adjustedTax").alias("adjusted_tax"),
        F.col("line.taxBasis").alias("tax_basis"),
        F.col("line.taxRate").alias("tax_rate"),
        F.col("line.shipmentId").alias("shipment_id"),
        F.col("line.gift").alias("is_gift"),
        F.col("line.bonusProductLineItem").alias("is_bonus_item"),
        F.current_timestamp().alias("silver_updated_at"),
    )
)

# COMMAND ----------

# MAGIC %md ## 5. Create silver_order_lines table and MERGE

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_LINES} (
  order_no                    STRING     NOT NULL,
  site_id                     STRING     NOT NULL,
  item_id                     STRING     NOT NULL,
  status                      STRING,
  last_modified               TIMESTAMP,
  product_id                  STRING,
  product_name                STRING,
  brand                       STRING,
  position                    INT,
  quantity                    DOUBLE,
  base_price                  DOUBLE,
  gross_price                 DOUBLE,
  net_price                   DOUBLE,
  price_after_item_discount   DOUBLE,
  price_after_order_discount  DOUBLE,
  tax                         DOUBLE,
  adjusted_tax                DOUBLE,
  tax_basis                   DOUBLE,
  tax_rate                    DOUBLE,
  shipment_id                 STRING,
  is_gift                     BOOLEAN,
  is_bonus_item               BOOLEAN,
  ingestion_timestamp         TIMESTAMP,
  silver_updated_at           TIMESTAMP
)
USING DELTA
PARTITIONED BY (site_id)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

silver_lines_dt = DeltaTable.forName(spark, SILVER_LINES)
line_cols = [f.name for f in silver_lines_dt.toDF().schema.fields if f.name not in ("order_no", "site_id", "item_id")]

(
    silver_lines_dt.alias("tgt")
    .merge(
        lines.alias("src"),
        "tgt.order_no = src.order_no AND tgt.site_id = src.site_id AND tgt.item_id = src.item_id"
    )
    .whenMatchedUpdate(
        condition="src.last_modified > tgt.last_modified OR tgt.last_modified IS NULL",
        set={c: f"src.{c}" for c in line_cols}
    )
    .whenNotMatchedInsertAll()
    .execute()
)

count_lines = spark.table(SILVER_LINES).count()
print(f"silver_order_lines row count: {count_lines:,}")

# COMMAND ----------

# MAGIC %md ## 6. Summary

# COMMAND ----------

print("=" * 50)
print(f"Silver transform complete")
print(f"  {SILVER_ORDERS}:      {count_orders:,} orders")
print(f"  {SILVER_LINES}: {count_lines:,} order lines")
print(f"  Avg lines per order: {count_lines / max(count_orders, 1):.2f}")
