# Databricks notebook source
# MAGIC %md
# MAGIC ### Reading data from DimUser parquet file in ADLS Gen2
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### AutoLoader

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

import os
import sys

project_path = os.path.join(os.getcwd(),'..','..')
sys.path.append(project_path)

# COMMAND ----------

import importlib
import utils.transform

importlib.reload(utils.transform)
from utils.transform import Reusable

# COMMAND ----------

df_user = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@projectazureadls.dfs.core.windows.net/DimUser/checkpoint")\
    .load("abfss://bronze@projectazureadls.dfs.core.windows.net/DimUser")

# COMMAND ----------

# DBTITLE 1,Cell 8
for column_name in df_user.dtypes:
    df_user = df_user.withColumn(column_name[0],trim(col(column_name[0])))
display(df_user, checkpointLocation="abfss://silver@projectazureadls.dfs.core.windows.net/DimUser/trim_display_checkpoint")

# COMMAND ----------

# DBTITLE 1,Cell 10
db_obj = Reusable()
df_user = Reusable.dropColumns(df_user, ['_rescued_data'])

df_user = db_obj.dropDuplicates(df_user, ['user_id'])


# COMMAND ----------

df_user.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver@projectazureadls.dfs.core.windows.net/DimUser/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@projectazureadls.dfs.core.windows.net/DimUser/data")\
    .toTable("spotify_project_catalog.silver_schema.DimUser")


# COMMAND ----------

# MAGIC %md
# MAGIC ### DimArtist

# COMMAND ----------

df_artist = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@projectazureadls.dfs.core.windows.net/DimArtist/checkpoint")\
    .load("abfss://bronze@projectazureadls.dfs.core.windows.net/DimArtist")

# COMMAND ----------

db_obj = Reusable()
df_artist = db_obj.dropDuplicates(df_artist, ['artist_id'])
df_artist = Reusable.dropColumns(df_artist,['_rescued_data'])

# COMMAND ----------

df_artist.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver@projectazureadls.dfs.core.windows.net/DimArtist/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@projectazureadls.dfs.core.windows.net/DimAtist/data")\
    .toTable("spotify_project_catalog.silver_schema.DimArtist")


# COMMAND ----------

# MAGIC %md
# MAGIC ### DimTrack

# COMMAND ----------

df_track = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@projectazureadls.dfs.core.windows.net/DimTrack/checkpoint")\
    .load("abfss://bronze@projectazureadls.dfs.core.windows.net/DimTrack")

# COMMAND ----------

df_track = df_track.withColumn("durationFlag",when(col("duration_sec")<150, "low")\
    .when(col("duration_sec")<300,"medium").otherwise("high"))

df_track

# COMMAND ----------

df_track = df_track.withColumn("track_name",regexp_replace(col("track_name"),'-',' '))

# COMMAND ----------

db_obj = Reusable()
df_track = db_obj.dropDuplicates(df_track, ['track_id'])
df_track = Reusable.dropColumns(df_track,['_rescued_data'])

# COMMAND ----------

df_track.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver@projectazureadls.dfs.core.windows.net/DimTrack/checkpoint")\
    .trigger(once=True)\
        .option("path","abfss://silver@projectazureadls.dfs.core.windows.net/DimTrack/data")\
    .toTable("spotify_project_catalog.silver_schema.DimTrack")

# COMMAND ----------

# MAGIC %md
# MAGIC ### DimDate

# COMMAND ----------

df_date = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@projectazureadls.dfs.core.windows.net/DimDate/checkpoint")\
    .load("abfss://bronze@projectazureadls.dfs.core.windows.net/DimDate")

# COMMAND ----------

df_date = Reusable.dropColumns(df_date,['_rescued_data'])


# COMMAND ----------

df_date.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver@projectazureadls.dfs.core.windows.net/DimDate/checkpoint")\
    .trigger(once=True)\
        .option("path","abfss://silver@projectazureadls.dfs.core.windows.net/DimDate/data")\
    .toTable("spotify_project_catalog.silver_schema.DimDate")

# COMMAND ----------

# MAGIC %md
# MAGIC ### FactStream

# COMMAND ----------

df_fact = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@projectazureadls.dfs.core.windows.net/FactStream/checkpoint")\
    .load("abfss://bronze@projectazureadls.dfs.core.windows.net/FactStream")

# COMMAND ----------

df_fact = Reusable.dropColumns(df_fact,['_rescued_data'])
df_fact.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver@projectazureadls.dfs.core.windows.net/FactStream/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@projectazureadls.dfs.core.windows.net/FactStream/data")\
    .table("spotify_project_catalog.silver_schema.FactStream")