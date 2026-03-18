# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Reference: FX Rates → SEK
# MAGIC
# MAGIC Skapar och underhåller tabellen `b2c_ref_fx_rates` med växelkurser till SEK.
# MAGIC Kör detta notebook för att uppdatera kurserna (t.ex. månadsvis).
# MAGIC
# MAGIC Korn: en rad per (currency, valid_from). Senaste raden per valuta är aktiv kurs.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import date

CATALOG   = "marketing_insight_prod"
SCHEMA    = "salesmanagement"
FX_TABLE  = f"{CATALOG}.{SCHEMA}.b2c_ref_fx_rates"

# COMMAND ----------

# MAGIC %md ## Uppdatera kurserna här

# COMMAND ----------

# Kurser till SEK — uppdatera vid behov (källa: Riksbanken / ECB)
# Gäller fr.o.m. valid_from nedan
VALID_FROM = date(2026, 3, 18)

FX_RATES = [
    # currency, rate_to_sek (1 enhet av valutan = X SEK)
    ("SEK", 1.0),
    ("EUR", 11.23),   # Euro (DE, AT, FR, NL, BE, FI)
    ("GBP", 13.48),   # Brittiska pund (UK)
    ("AUD", 6.67),    # Australisk dollar (AU)
    ("NZD", 6.06),    # Nyzeeländsk dollar (NZ)
    ("NOK", 0.996),   # Norsk krona (NO)
    ("DKK", 1.505),   # Dansk krona (DK)
    ("CHF", 12.38),   # Schweizisk franc (CH)
    ("JPY", 0.0683),  # Japansk yen (JP)
]

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FX_TABLE} (
  currency      STRING    NOT NULL,
  rate_to_sek   DOUBLE    NOT NULL,
  valid_from    DATE      NOT NULL,
  updated_at    TIMESTAMP NOT NULL
)
USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

new_rates = spark.createDataFrame(
    [(c, r, VALID_FROM, __import__('datetime').datetime.utcnow()) for c, r in FX_RATES],
    ["currency", "rate_to_sek", "valid_from", "updated_at"]
)

fx_dt = DeltaTable.forName(spark, FX_TABLE)
(
    fx_dt.alias("tgt")
    .merge(
        new_rates.alias("src"),
        "tgt.currency = src.currency AND tgt.valid_from = src.valid_from"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("FX rates table updated:")
spark.table(FX_TABLE).orderBy("currency").show()
