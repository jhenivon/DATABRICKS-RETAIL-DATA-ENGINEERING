# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql.functions import col, when, sum

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lendo dados da Camada RAW para gravar na Silver

# COMMAND ----------

df_bronze_2010_2011 = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("sep", ",")
    .load("/Volumes/ecommerce_catalog/raw/source_files/csv/year_2010_2011.csv")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Padronizando col CustomerID

# COMMAND ----------

df_bronze_2010_2011 = df_bronze_2010_2011 \
    .withColumnRenamed("Customer ID", "CustomerID")

# COMMAND ----------

print("Registros:", df_bronze_2010_2011.count())
print("Colunas:", len(df_bronze_2010_2011.columns))
print(df_bronze_2010_2011.printSchema() )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravando tb_bronze_2010_2011 como tabela DELTA

# COMMAND ----------

df_bronze_2010_2011.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_catalog.bronze.tb_bronze_2010_2011")
    

# COMMAND ----------

df_bronze_2010_2011 = spark.read.table("ecommerce_catalog.bronze.tb_bronze_2010_2011")
display(df_bronze_2010_2011.limit(5))
print(df_bronze_2010_2011.printSchema() )
df_bronze_2010_2011.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim