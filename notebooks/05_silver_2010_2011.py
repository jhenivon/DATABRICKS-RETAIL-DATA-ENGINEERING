# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, when
from pyspark.sql.types import (
    StringType, IntegerType, TimestampType, DecimalType
)

# Leitura da Bronze
df_silver_2010_2011 = spark.read.table(
    "ecommerce_catalog.bronze.tb_bronze_2010_2011"
)

# Padronização dos nomes das colunas
df_silver_2010_2011 = df_silver_2010_2011.toDF(
    *[c.lower().replace(" ", "_") for c in df_silver_2010_2011.columns]
)

# Padronização dos tipos
df_silver_2010_2011 = (
    df_silver_2010_2011
    .withColumn("invoice", col("invoice").cast(StringType()))
    .withColumn("stockcode", col("stockcode").cast(StringType()))
    .withColumn("description", col("description").cast(StringType()))
    .withColumn("quantity", col("quantity").cast(IntegerType()))
    .withColumn("invoicedate", col("invoicedate").cast(TimestampType()))
    .withColumn("price", col("price").cast(DecimalType(10, 2)))
    .withColumn("customerid", col("customerid").cast(StringType()))
    .withColumn("country", col("country").cast(StringType()))
)

# Remoção de duplicidades de linhas completas
df_silver_2010_2011 = df_silver_2010_2011.dropDuplicates()

# Remoção de espaços excedentes
df_silver_2010_2011 = (
    df_silver_2010_2011
    .withColumn("description", trim(col("description")))
    .withColumn("stockcode", trim(col("stockcode")))
    .withColumn("country", trim(col("country")))
    .withColumn("invoice", trim(col("invoice")))
    .withColumn("customerid", trim(col("customerid")))
)

# Validação
print("Total de registros:", df_silver_2010_2011.count())

df_silver_2010_2011.printSchema()

# Gravação na Silver
df_silver_2010_2011.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_catalog.silver.tb_silver_2010_2011")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validações Silver: df_silver_2010_2011

# COMMAND ----------

df_silver_2010_2011 = spark.read.table("ecommerce_catalog.silver.tb_silver_2010_2011")
display(df_silver_2010_2011.limit(5))
print(df_silver_2010_2011.printSchema() )
df_silver_2010_2011.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim