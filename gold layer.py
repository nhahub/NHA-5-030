# Databricks notebook source
df_clean_energy_mix  = spark.read.table('workspace.default.clean_energy_mix')
df_clean_energy_mix.show()

# COMMAND ----------

df_clean_irena_capacity = spark.read.table('workspace.default.clean_irena_capacity')
df_clean_irena_capacity.show()

# COMMAND ----------



# COMMAND ----------

df_clean_wb_indicators = spark.read.table('workspace.default.clean_wb_indicators')
df_clean_wb_indicators.show()

# COMMAND ----------

# keep from the second table only its non-duplicated columns (plus the join key)
dup_cols = (set(df_clean_energy_mix.columns) & set(df_clean_wb_indicators.columns)) - {'Year'}
cols_to_keep = ['Year'] + [c for c in df_clean_wb_indicators.columns if c not in dup_cols]
print('Duplicated columns skipped:', sorted(dup_cols))

df_final = df_clean_energy_mix.join(df_clean_wb_indicators.select(*cols_to_keep), on='Year')
df_final.show()


# COMMAND ----------

# keep from the second table only its non-duplicated columns (plus the join key)
dup_cols = (set(df_final.columns) & set(df_clean_irena_capacity.columns)) - {'Year'}
cols_to_keep = ['Year'] + [c for c in df_clean_irena_capacity.columns if c not in dup_cols]
print('Duplicated columns skipped:', sorted(dup_cols))

df_final = df_final.join(df_clean_irena_capacity.select(*cols_to_keep), how='inner', on='Year')
df_final.show()


# COMMAND ----------

df_final.write.mode('overwrite').format('delta').saveAsTable('workspace.default.dwh')
