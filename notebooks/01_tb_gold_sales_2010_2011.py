# Databricks notebook source
# MAGIC %md
# MAGIC ## Consolidacao da Gold final

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, when, col, trim, year

# COMMAND ----------

df_silver_2009_2010 = spark.read.table(
    "ecommerce_catalog.silver.tb_silver_2009_2010"
)

df_silver_2010_2011 = spark.read.table(
    "ecommerce_catalog.silver.tb_silver_2010_2011"
)

df_gold = df_silver_2009_2010.unionByName(
    df_silver_2010_2011
)

print("Total de registros:", df_gold.count())
print("Total de colunas:", len(df_gold.columns))

df_gold.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Criando medidas de negócio e colunas derivadas na camada gold

# COMMAND ----------

# Col Valor total por item
df_gold = df_gold.withColumn("total_amount", F.col("quantity") * F.col("price"))
# Col Ano da venda
df_gold = df_gold.withColumn("sales_year", F.year(F.col("invoicedate")) )
# Col Mes da venda
df_gold = df_gold.withColumn("sales_month", F.month(F.col("invoicedate")) )
# Ano e Mes da venda
df_gold = df_gold.withColumn("year_month", F.date_format(F.col("invoicedate"), "yyyy-MM") )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Salvando gold como TB

# COMMAND ----------

df_gold.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_catalog.gold.tb_gold_sales_2009_2011_final")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lendo e validando Gold Final

# COMMAND ----------

df_god_final = spark.read.table("ecommerce_catalog.gold.tb_gold_sales_2009_2011_final3")
print("Total de registros:", df_god_final.count())
print("Total de colunas:", len(df_god_final.columns))
print("Tipo de dados", df_god_final.printSchema() )
print("Amostra de dados", display(df_god_final.limit(5)) )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim