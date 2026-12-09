display(spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}"))

display(spark.sql(f"""
    SELECT 'clean_energy_mix'     AS table_name, COUNT(*) AS total_rows FROM {CATALOG}.{SCHEMA}.clean_energy_mix
    UNION ALL
    SELECT 'clean_wb_indicators',                COUNT(*)               FROM {CATALOG}.{SCHEMA}.clean_wb_indicators
    UNION ALL
    SELECT 'clean_irena_capacity',               COUNT(*)               FROM {CATALOG}.{SCHEMA}.clean_irena_capacity
    UNION ALL
    SELECT 'quarantine_rows',                    COUNT(*)               FROM {CATALOG}.{SCHEMA}.quarantine_rows
    UNION ALL
    SELECT 'dq_report_summary',                  COUNT(*)               FROM {CATALOG}.{SCHEMA}.dq_report_summary
"""))

display(spark.sql(f"""
    SELECT 'clean_energy_mix' AS table_name, MIN(year) AS min_year, MAX(year) AS max_year
    FROM {CATALOG}.{SCHEMA}.clean_energy_mix
    UNION ALL
    SELECT 'clean_wb_indicators', MIN(year), MAX(year) FROM {CATALOG}.{SCHEMA}.clean_wb_indicators
    UNION ALL
    SELECT 'clean_irena_capacity', MIN(year), MAX(year) FROM {CATALOG}.{SCHEMA}.clean_irena_capacity
"""))

display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.clean_energy_mix     ORDER BY year DESC, energy_source LIMIT 100"))
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.clean_wb_indicators  ORDER BY year DESC, indicator_id LIMIT 100"))
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.clean_irena_capacity ORDER BY year DESC, technology LIMIT 100"))
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.quarantine_rows      ORDER BY quarantined_at_utc DESC LIMIT 100"))
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.dq_report_summary    ORDER BY run_ts_utc DESC LIMIT 100"))

display(spark.sql(f"DESCRIBE DETAIL {CATALOG}.{SCHEMA}.clean_energy_mix"))
