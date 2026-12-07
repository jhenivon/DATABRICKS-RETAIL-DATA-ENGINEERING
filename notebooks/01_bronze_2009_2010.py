# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, when

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lendo dados da Camada RAW para gravar na Bronze

# COMMAND ----------

df_bronze = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("sep", ",")
    .load("/Volumes/ecommerce_catalog/raw/source_files/csv/year_2009_2010.csv")
)

# COMMAND ----------

print(f"Registros: {df_bronze.count()}")
print(f"Colunas: {len(df_bronze.columns)}")
print(f"Qtde de cols: df_bronze.columns)")
print(f"Schama de dados", df_bronze.printSchema())
display(df_bronze.limit(5) )

# COMMAND ----------

total_registros = df_bronze.count()
registros_distintos = df_bronze.distinct().count()
total_distintos = total_registros - registros_distintos
print(f"Total de registros: {total_registros}")
print(f"Total de registros distintos: {registros_distintos}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Renomear col para gravar na bronze
# MAGIC Estava dando erro na hora de gravar, dai renomeiei eliminando o espaco para gravacao.
# MAGIC
# MAGIC Essa é uma adequação técnica do nome da coluna para permitir a persistência, não um tratamento dos dados.

# COMMAND ----------

df_bronze = df_bronze \
    .withColumnRenamed("Customer ID", "CustomerID")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Salvar Dataset na Camada Bronze como tabela DELTA

# COMMAND ----------

df_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_catalog.bronze.tb_bronze_2009_2010")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ler via Pyspark - Validando Leitura

# COMMAND ----------

df_bronze = spark.read.table("ecommerce_catalog.bronze.tb_bronze_2009_2010")
display(df_bronze.limit(5))
df_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim