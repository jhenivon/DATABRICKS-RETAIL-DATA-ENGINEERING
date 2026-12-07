# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, when, col, trim

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lendo tabela DELTA da camada Bronze

# COMMAND ----------

df_silver = spark.read.table("ecommerce_catalog.bronze.tb_bronze_2009_2010")

# COMMAND ----------

total_registros = df_silver.count()
registros_distintos = df_silver.distinct().count()
total_registros_unicos = total_registros - registros_distintos
print(f"Total de registros: {total_registros}")
print(f"Total de registros unicos: {registros_distintos}")
print("Schema de dados:", df_silver.printSchema() )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tranformações - 
# MAGIC
# MAGIC ## 1. Colunas Snack Case - Minusculas

# COMMAND ----------

df_silver = df_silver

df_silver = df_silver.toDF(
    *[c.lower().replace(" ", "_") for c in df_silver.columns]
)

display(df_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.2 - Padronizando tipagem de dados

# COMMAND ----------

from pyspark.sql.types import (
    StringType, IntegerType, TimestampType, DecimalType
)

df_silver = (
    df_silver
    .withColumn("invoice", col("invoice").cast(StringType()))
    .withColumn("stockcode", col("stockcode").cast(StringType()))
    .withColumn("description", col("description").cast(StringType()))
    .withColumn("quantity", col("quantity").cast(IntegerType()))
    .withColumn("invoicedate", col("invoicedate").cast(TimestampType()))
    .withColumn("price", col("price").cast(DecimalType(10, 2)))
    .withColumn("customerid", col("customerid").cast(StringType()))
    .withColumn("country", col("country").cast(StringType()))
)

print(df_silver.printSchema() )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.3 Removendo duplicidade

# COMMAND ----------

df_silver = df_silver.dropDuplicates()
print("Total Distinto", df_silver.count() )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. 4 Removendo expaços excedentes

# COMMAND ----------

df_silver = (
    df_silver
    .withColumn("description", trim(col("description")))
    .withColumn("stockcode", trim(col("stockcode")))
    .withColumn("country", trim(col("country")))
    .withColumn("invoice", trim(col("invoice")))
    .withColumn("customerid", trim(col("customerid")))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.4 Validando dados após transformações

# COMMAND ----------

total_registros = df_silver.count()
#registros_distintos = df_silver.distinct().count()
#total_registros_unicos = total_registros - registros_distintos
print(f"Total de registros: {total_registros}")
#print(f"Total de registros unicos: {registros_distintos}")
print("Schema de dados:", df_silver.printSchema() )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validando transformações acimas

# COMMAND ----------

df_gold_sales = spark.read.table("ecommerce_catalog.silver.tb_silver_2009_2010")
display(df_gold_sales.limit(5))

# COMMAND ----------

print(f"Total de registros unicos:", df_gold_sales.count())
print("Schema de dados:", df_gold_sales.printSchema() )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim