# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql.functions import col, when, sum

# COMMAND ----------

df_2009_2010 = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("sep", ",")
    .load("/Volumes/ecommerce_catalog/raw/source_files/csv/year_2009_2010.csv")
)

# COMMAND ----------

display(df_2009_2010.limit(10)) # se não colocar o f"string" não mostra q qtde de linhas
df_2009_2010.printSchema()
print(f"Registros: {df_2009_2010.count()}")
print(f"Colunas: {len(df_2009_2010.columns)}")
print(df_2009_2010.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim