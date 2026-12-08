# Databricks notebook source
# MAGIC %md
# MAGIC ### irena_egypt_raw

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver 
# MAGIC

# COMMAND ----------

# ==============================================================================
# Pipeline: Egypt Energy Transition - Silver Layer & Delta Lake Exporter
# Role: Transformation & Data Quality Engineer (Member 2)
# Environment: Databricks (PySpark + Delta Lake)
# Target: Clean Silver Tables exported to Databricks Metastore / Catalog
# ==============================================================================

import json
import os
from datetime import datetime, timezone
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType


# ------------------------------------------------------------------------------
# 1. Spark Session Initialization
# ------------------------------------------------------------------------------
def get_spark() -> SparkSession:
    """Obtain the existing Databricks SparkSession or create a Delta-compatible one."""
    active_spark = SparkSession.getActiveSession()
    if active_spark is not None:
        return active_spark

    return (
        SparkSession.builder.appName("EgyptEnergySilverDatabricks")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


# ------------------------------------------------------------------------------
# 2. Silver Transformers
# ------------------------------------------------------------------------------
class SilverTransformer:
    """Clean, flatten, harmonize units to TWh, and map energy sources."""

    def __init__(self, mapping_df: DataFrame) -> None:
        self.mapping_df = mapping_df.withColumn(
            "conversion_factor_to_twh",
            F.col("conversion_factor_to_twh").cast(DoubleType()),
        )

    def transform_eia(self, raw_df: DataFrame) -> DataFrame:
        """Standardize EIA raw records, map productId, unify to TWh, and compute annual share_pct."""
        eia_map = (
            self.mapping_df.filter(F.col("source_system") == "EIA")
            .select(
                "raw_source_name",
                "standardized_source",
                "category",
                "target_unit",
                "conversion_factor_to_twh",
            )
        )

        df = (
            raw_df.withColumnRenamed("period", "year")
            .withColumnRenamed("countryRegionId", "country_iso3")
            .withColumnRenamed("countryRegionName", "country_name")
            .withColumnRenamed("productName", "raw_source_name")
            .withColumnRenamed("unit", "raw_unit")
            .withColumnRenamed("value", "raw_value")
            .withColumn("year_num", F.col("year").cast(IntegerType()))
            .withColumn("raw_value", F.col("raw_value").cast(DoubleType()))
            .join(eia_map, on="raw_source_name", how="left")
            .withColumn(
                "value_twh",
                F.round(F.col("raw_value") * F.col("conversion_factor_to_twh"), 4),
            )
        )

        year_window = Window.partitionBy("year_num")
        df = df.withColumn(
            "yearly_total_twh", F.sum("value_twh").over(year_window)
        ).withColumn(
            "share_pct",
            F.when(
                F.col("yearly_total_twh") > 0,
                F.round(
                    (F.col("value_twh") / F.col("yearly_total_twh")) * 100.0, 2
                ),
            ).otherwise(F.lit(0.0)),
        )

        return df.select(
            F.col("year_num").alias("year"),
            "country_iso3",
            "country_name",
            "raw_source_name",
            "standardized_source",
            "category",
            "raw_value",
            "raw_unit",
            "value_twh",
            "target_unit",
            "share_pct",
        )

    def transform_worldbank(self, raw_df: DataFrame) -> DataFrame:
        """Clean World Bank records and order by year and indicator_id."""
        return (
            raw_df.withColumn("year", F.col("year").cast(IntegerType()))
            .withColumn("value", F.col("value").cast(DoubleType()))
            .select(
                "year",
                "country_iso3",
                "country_name",
                "indicator_id",
                "indicator_name",
                "value",
            )
            .orderBy("year", "indicator_id")
        )

    def transform_irena(self, raw_df: DataFrame) -> DataFrame:
        """Standardize IRENA capacity records and map renewable technologies."""
        irena_map = (
            self.mapping_df.filter(F.col("source_system") == "IRENA")
            .select("raw_source_name", "standardized_source", "category")
        )

        return (
            raw_df.withColumnRenamed("Country", "country_name")
            .withColumnRenamed("Year", "year")
            .withColumnRenamed("Technology", "raw_source_name")
            .withColumnRenamed("Variable", "variable")
            .withColumnRenamed("Unit", "unit")
            .withColumnRenamed("Value", "capacity_mw")
            .withColumn("country_iso3", F.lit("EGY"))
            .withColumn("year", F.col("year").cast(IntegerType()))
            .withColumn("capacity_mw", F.col("capacity_mw").cast(DoubleType()))
            .join(irena_map, on="raw_source_name", how="left")
            .select(
                "year",
                "country_iso3",
                "country_name",
                "raw_source_name",
                "standardized_source",
                "category",
                "variable",
                "capacity_mw",
                "unit",
            )
        )


# ------------------------------------------------------------------------------
# 3. Data Quality Validator & Quarantine Engine
# ------------------------------------------------------------------------------
class DataQualityValidator:
    """Execute data quality rules, isolate rejected rows to quarantine, and check tolerances."""

    def __init__(self, cross_check_tolerance_pct: float = 15.0) -> None:
        self.cross_check_tolerance_pct = cross_check_tolerance_pct

    def validate_dataset(
        self,
        df: DataFrame,
        dataset_name: str,
        key_cols: list,
        value_col: str,
        is_percentage_col: str = None,
        require_mapping: bool = False,
        pct_indicator_ids: list = None,
    ) -> tuple:
        """Split records into clean_df and quarantine_df based on schema, range, null, and uniqueness rules."""
        rows_in = df.count()
        rules = [
            F.when(F.col("year").isNull(), F.lit("NULL_OR_INVALID_YEAR; ")).otherwise(F.lit("")),
            F.when(F.col(value_col).isNull(), F.lit(f"NULL_VALUE({value_col}); ")).otherwise(F.lit("")),
            F.when(
                F.col(value_col).isNotNull() & (F.col(value_col) < 0),
                F.lit("NEGATIVE_VALUE_OUT_OF_RANGE; "),
            ).otherwise(F.lit("")),
        ]

        if require_mapping:
            rules.append(
                F.when(
                    F.col("standardized_source").isNull(),
                    F.lit("UNMAPPED_ENERGY_SOURCE; "),
                ).otherwise(F.lit(""))
            )

        if is_percentage_col and is_percentage_col in df.columns:
            rules.append(
                F.when(
                    F.col(is_percentage_col).isNotNull()
                    & ((F.col(is_percentage_col) < 0) | (F.col(is_percentage_col) > 100)),
                    F.lit("PERCENTAGE_OUT_OF_RANGE_0_100; "),
                ).otherwise(F.lit(""))
            )

        if pct_indicator_ids and "indicator_id" in df.columns:
            rules.append(
                F.when(
                    F.col("indicator_id").isin(pct_indicator_ids)
                    & F.col(value_col).isNotNull()
                    & ((F.col(value_col) < 0) | (F.col(value_col) > 100)),
                    F.lit("PERCENTAGE_OUT_OF_RANGE_0_100; "),
                ).otherwise(F.lit(""))
            )

        # Flag duplicate entries on business primary keys
        dup_window = Window.partitionBy(*key_cols).orderBy(F.lit(1))
        df_ranked = df.withColumn("_row_num", F.row_number().over(dup_window))
        rules.append(
            F.when(
                F.col("_row_num") > 1,
                F.lit(f"DUPLICATE_KEY({'+'.join(key_cols)}); "),
            ).otherwise(F.lit(""))
        )

        concat_stmt = "concat(" + ", ".join([r._jc.toString() for r in rules]) + ")"
        evaluated_df = df_ranked.withColumn(
            "rejection_reason",
            F.trim(F.expr(f"regexp_replace({concat_stmt}, ';\\\\s*$', '')")),
        ).drop("_row_num")

        quarantine_df = evaluated_df.filter(F.col("rejection_reason") != "")
        clean_df = evaluated_df.filter(F.col("rejection_reason") == "").drop("rejection_reason")

        rows_clean = clean_df.count()
        rows_quarantined = quarantine_df.count()

        # Check year continuity across the cleaned range
        missing_years = []
        if rows_clean > 0:
            bounds = clean_df.agg(
                F.min("year").alias("min_y"), F.max("year").alias("max_y")
            ).collect()[0]
            if bounds["min_y"] is not None and bounds["max_y"] is not None:
                expected_years = set(range(int(bounds["min_y"]), int(bounds["max_y"]) + 1))
                actual_years = {
                    row["year"]
                    for row in clean_df.select("year").distinct().collect()
                    if row["year"] is not None
                }
                missing_years = sorted(list(expected_years - actual_years))

        reason_counts = {}
        if rows_quarantined > 0:
            for row in quarantine_df.select("rejection_reason").collect():
                for token in str(row["rejection_reason"]).split(";"):
                    cleaned_token = token.strip()
                    if cleaned_token:
                        reason_counts[cleaned_token] = reason_counts.get(cleaned_token, 0) + 1

        metrics = {
            "dataset": dataset_name,
            "rows_in": rows_in,
            "rows_clean": rows_clean,
            "rows_quarantined": rows_quarantined,
            "rejection_reasons_breakdown": reason_counts,
            "completeness_check": {
                "missing_years_in_range": missing_years,
                "status": "PASSED" if not missing_years else "WARNING_MISSING_YEARS",
            },
        }
        return clean_df, quarantine_df, metrics

    def run_cross_source_sanity_check(
        self, eia_clean: DataFrame, wb_clean: DataFrame
    ) -> dict:
        """Compare EIA Renewable share against World Bank renewable energy indicator."""
        if eia_clean.rdd.isEmpty() or wb_clean.rdd.isEmpty():
            return {"status": "SKIPPED", "reason": "One of the datasets is empty"}

        eia_ren = (
            eia_clean.filter(F.col("category") == "Renewable")
            .groupBy("year")
            .agg(F.round(F.sum("share_pct"), 2).alias("eia_renewable_pct"))
        )
        wb_ren = wb_clean.filter(F.col("indicator_id") == "EG.FEC.RNEW.ZS").select(
            "year", F.col("value").alias("wb_renewable_pct")
        )

        joined = (
            eia_ren.join(wb_ren, on="year", how="inner")
            .withColumn(
                "abs_diff_pct",
                F.round(
                    F.abs(F.col("eia_renewable_pct") - F.col("wb_renewable_pct")), 2
                ),
            )
            .withColumn(
                "within_tolerance",
                F.col("abs_diff_pct") <= F.lit(self.cross_check_tolerance_pct),
            )
        )

        records = [r.asDict() for r in joined.orderBy("year").collect()]
        if not records:
            return {"status": "NO_OVERLAPPING_YEARS", "comparisons": []}

        divergent_years = [r["year"] for r in records if not r["within_tolerance"]]
        return {
            "indicator_compared": "EG.FEC.RNEW.ZS vs EIA Renewable Share (%)",
            "tolerance_threshold_pct": self.cross_check_tolerance_pct,
            "overlapping_years_count": len(records),
            "flagged_years_exceeding_tolerance": divergent_years,
            "status": "PASSED" if not divergent_years else "WARNING_DIVERGENCE_DETECTED",
            "yearly_comparison": records,
        }


# ------------------------------------------------------------------------------
# 4. Pipeline Runner & Delta Exporter
# ------------------------------------------------------------------------------
def run_silver_pipeline(
    base_dir: str = ".",
    catalog: str = "hive_metastore",
    schema: str = "energy_staging",
    delta_root: str = "/tmp/delta/energy_staging",
    tolerance_pct: float = 15.0,
) -> dict:
    """Run full Silver transformations, validate data quality, and export to Databricks Delta tables."""
    spark = get_spark()
    base_dir = base_dir.rstrip("/")
    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    clean_dir = f"{base_dir}/data/processed/clean"
    quarantine_dir = f"{base_dir}/data/processed/quarantine"
    reports_dir = f"{base_dir}/data/processed/reports"
    for path in [clean_dir, quarantine_dir, reports_dir]:
        os.makedirs(path, exist_ok=True)

    if catalog and catalog.lower() != "hive_metastore":
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
        schema_qualifier = f"`{catalog}`.`{schema}`"
    else:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS `{schema}`")
        schema_qualifier = f"`{schema}`"

    mapping_path = f"{base_dir}/config/energy_source_mapping.csv"
    mapping_df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(mapping_path)
    )

    transformer = SilverTransformer(mapping_df)
    validator = DataQualityValidator(cross_check_tolerance_pct=tolerance_pct)

    manifest_index = f"{base_dir}/data/raw/_manifests/latest_bronze_index.json"
    if not os.path.exists(manifest_index):
        raise FileNotFoundError(
            f"Bronze manifest index not found at {manifest_index}. Run Bronze ingestion first."
        )

    with open(manifest_index, "r", encoding="utf-8") as f:
        manifest_entries = json.load(f)
    bronze_paths = {
        item["source"]: item["csv_file_path"]
        for item in manifest_entries
        if item.get("status") == "SUCCESS" and item.get("csv_file_path")
    }

    # 1. Transform and Validate EIA
    eia_raw = spark.read.option("header", True).csv(bronze_paths["eia"])
    eia_clean, eia_quarantine, eia_metrics = validator.validate_dataset(
        df=transformer.transform_eia(eia_raw),
        dataset_name="energy_mix",
        key_cols=["year", "standardized_source"],
        value_col="value_twh",
        is_percentage_col="share_pct",
        require_mapping=True,
    )

    # 2. Transform and Validate World Bank
    wb_raw = spark.read.option("header", True).csv(bronze_paths["worldbank"])
    wb_clean, wb_quarantine, wb_metrics = validator.validate_dataset(
        df=transformer.transform_worldbank(wb_raw),
        dataset_name="wb_indicators",
        key_cols=["year", "indicator_id"],
        value_col="value",
        require_mapping=False,
        pct_indicator_ids=["EG.FEC.RNEW.ZS", "EG.ELC.ACCS.ZS"],
    )

    # 3. Transform and Validate IRENA
    irena_raw = spark.read.option("header", True).csv(bronze_paths["irena"])
    irena_clean, irena_quarantine, irena_metrics = validator.validate_dataset(
        df=transformer.transform_irena(irena_raw),
        dataset_name="irena_capacity",
        key_cols=["year", "standardized_source"],
        value_col="capacity_mw",
        require_mapping=True,
    )

    # Save CSV copies for audit and download
    eia_clean.toPandas().to_csv(f"{clean_dir}/energy_mix_clean.csv", index=False)
    wb_clean.toPandas().to_csv(f"{clean_dir}/wb_indicators_clean.csv", index=False)
    irena_clean.toPandas().to_csv(f"{clean_dir}/irena_capacity_clean.csv", index=False)

    eia_quarantine.toPandas().to_csv(f"{quarantine_dir}/energy_mix_quarantine.csv", index=False)
    wb_quarantine.toPandas().to_csv(f"{quarantine_dir}/wb_indicators_quarantine.csv", index=False)
    irena_quarantine.toPandas().to_csv(f"{quarantine_dir}/irena_capacity_quarantine.csv", index=False)

    # Export clean DataFrames directly as Delta Tables into Databricks
    tables_to_export = [
        ("stg_energy_mix", eia_clean),
        ("stg_worldbank_indicators", wb_clean),
        ("stg_irena_capacity", irena_clean),
    ]

    exported_tables = {}
    for tbl_name, df_clean in tables_to_export:
        target_table = f"{schema_qualifier}.`{tbl_name}`"
        delta_path = f"{delta_root.rstrip('/')}/{tbl_name}"
        (
            df_clean.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("path", delta_path)
            .saveAsTable(target_table)
        )
        exported_tables[tbl_name] = target_table
        print(f"[+] Exported Delta Table: {target_table} -> Path: {delta_path}")

    # Cross-source sanity reconciliation
    cross_check = validator.run_cross_source_sanity_check(eia_clean, wb_clean)

    # Build and persist Data Quality Report
    report_data = {
        "report_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "run_date": run_date,
        "exported_databricks_delta_tables": exported_tables,
        "datasets_summary": [eia_metrics, wb_metrics, irena_metrics],
        "cross_source_sanity_check": cross_check,
    }
    report_file = f"{reports_dir}/data_quality_report_{run_date}.json"
    with open(report_file, "w", encoding="utf-8") as f:
        json.dump(report_data, f, ensure_ascii=False, indent=2)

    report_data["report_file_path"] = report_file
    return report_data


# ------------------------------------------------------------------------------
# 5. Direct Execution (Run in Databricks Notebook)
# ------------------------------------------------------------------------------
if __name__ == "__main__":
    # If project files are located in a Databricks Volume or Workspace path, set base_dir accordingly:
    # Example: base_dir = "/Volumes/workspace/default/egypt_energy"
    summary = run_silver_pipeline(
        base_dir=".",
        catalog="hive_metastore",
        schema="energy_staging",
        delta_root="/tmp/delta/energy_staging",
        tolerance_pct=15.0,
    )
    print("\n" + "=" * 80)
    print("SILVER PIPELINE EXECUTION & DELTA EXPORT SUMMARY:")
    print("=" * 80)
    print(json.dumps(summary, indent=2, ensure_ascii=False))


