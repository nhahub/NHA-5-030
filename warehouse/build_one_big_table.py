# Databricks notebook source
# DBTITLE 1,Gold — One Big Table (Warehouse)
import os
from pyspark.sql import functions as F

CATALOG = os.getenv("UC_CATALOG", "workspace")
SILVER_SCHEMA = os.getenv("UC_SILVER_SCHEMA", "default")
GOLD_SCHEMA = os.getenv("UC_GOLD_SCHEMA", "gold")
GOLD_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.obt_egypt_energy"

# 1. Create Gold schema if it doesn't exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{GOLD_SCHEMA}`")

# 2. Load Silver tables
wb_df    = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.clean_wb_indicators")
irena_df = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.clean_irena_capacity")
eia_df   = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.clean_energy_mix")

# 3. Aggregate World Bank indicators per year
wb_yearly = (
    wb_df.groupBy("year")
    .agg(
        F.max(F.when(F.col("indicator_id") == "EG.ELC.ACCS.ZS", F.col("value"))).alias("electricity_access_pct"),
        F.max(F.when(F.col("indicator_id") == "EG.FEC.RNEW.ZS", F.col("value"))).alias("renewable_consumption_pct"),
        F.max(F.when(F.col("indicator_id") == "EG.USE.PCAP.KG.OE", F.col("value"))).alias("energy_use_kg_oil_eq_pc"),
    )
)

# 4. Aggregate IRENA renewable capacity per year (total + by technology group)
irena_yearly = (
    irena_df.groupBy("year")
    .agg(
        F.round(F.sum("capacity_mw"), 2).alias("total_renewable_capacity_mw"),
        F.round(F.sum(F.when(F.col("technology_group") == "Solar", F.col("capacity_mw")).otherwise(0)), 2).alias("solar_capacity_mw"),
        F.round(F.sum(F.when(F.col("technology_group") == "Wind", F.col("capacity_mw")).otherwise(0)), 2).alias("wind_capacity_mw"),
        F.round(F.sum(F.when(F.col("technology_group") == "Hydro", F.col("capacity_mw")).otherwise(0)), 2).alias("hydro_capacity_mw"),
    )
)

# 5. Aggregate EIA energy mix per year (total + fossil vs renewable)
eia_yearly = (
    eia_df.groupBy("year")
    .agg(
        F.round(F.sum("value"), 2).alias("total_eia_energy_value"),
        F.round(F.sum(F.when(F.col("source_category") == "Renewable", F.col("value")).otherwise(0)), 2).alias("eia_renewable_value"),
        F.round(F.sum(F.when(F.col("source_category") == "Fossil", F.col("value")).otherwise(0)), 2).alias("eia_fossil_value"),
    )
)

# 6. Build unified One Big Table (OBT) across all available years
all_years = (
    wb_yearly.select("year")
    .union(irena_yearly.select("year"))
    .union(eia_yearly.select("year"))
    .distinct()
)

obt_df = (
    all_years
    .join(wb_yearly, on="year", how="left")
    .join(irena_yearly, on="year", how="left")
    .join(eia_yearly, on="year", how="left")
    .withColumn("country_iso3", F.lit("EGY"))
    .withColumn("country_name", F.lit("Egypt"))
    .withColumn("region", F.lit("Middle East & North Africa"))
    .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
    .orderBy(F.desc("year"))
)

# 7. Save as Delta Table in Gold schema
(
    obt_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_TABLE)
)

print(f"[✔] Saved {GOLD_TABLE} successfully!")
display(spark.table(GOLD_TABLE).limit(15))
