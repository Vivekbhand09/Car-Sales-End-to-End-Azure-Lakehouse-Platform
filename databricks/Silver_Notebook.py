# Databricks notebook source
# MAGIC %md
# MAGIC ## DATA READING 

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

df= spark.read.format('parquet')\
    .option("inferSchema",True)\
    .load("abfss://bronze@vivstandardisedzone.dfs.core.windows.net/rawData")

# COMMAND ----------

df=df.withColumn("Model_Category",split(col("Model_ID"),"-").getItem(0))

# COMMAND ----------

df=df.withColumn("RevPerUnit",col("Revenue")/col("Units_Sold"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## AD - HOC

# COMMAND ----------

from pyspark.sql.functions import *

display(df.groupBy("Year","BranchName").agg(sum("Units_Sold").alias("Total_Units")).orderBy(col("Year"),col("Total_Units"),ascending=[1,0]))

# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## DATA WRITING

# COMMAND ----------

df.write.format('parquet')\
    .mode('overwrite')\
    .option("path","abfss://silver@vivstandardisedzone.dfs.core.windows.net/carsData")\
    .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quering Silver Data

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from parquet.`abfss://silver@vivstandardisedzone.dfs.core.windows.net/carsData`