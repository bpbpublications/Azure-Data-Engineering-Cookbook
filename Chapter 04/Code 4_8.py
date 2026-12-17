# Databricks notebook source
df_users = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("abfss://raw@stgazdeci.dfs.core.windows.net/users_with_json.csv")

df_users.show(5, truncate=False)


# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, BooleanType

preferences_schema = StructType([
    StructField("language", StringType(), True),
    StructField("theme", StringType(), True),
    StructField("notifications", StructType([
        StructField("email", BooleanType(), True),
        StructField("sms", BooleanType(), True)
    ]))
])


# COMMAND ----------

from pyspark.sql.functions import from_json, col

df_parsed = df_users.withColumn(
    "preferences_parsed",
    from_json(col("preferences"), preferences_schema)
)

df_parsed.select("user_id", "name", "email", "signup_date", "country", "preferences_parsed.*").display()


# COMMAND ----------

df_flattened = df_parsed.select(
    "user_id", "name", "email", "signup_date", "country",
    col("preferences_parsed.language").alias("language"),
    col("preferences_parsed.theme").alias("theme"),
    col("preferences_parsed.notifications.email").alias("email_opt_in"),
    col("preferences_parsed.notifications.sms").alias("sms_opt_in")
)

df_flattened.display()

# COMMAND ----------

# Recommended Delta format
output_path = "abfss://silver@stgazdeci.dfs.core.windows.net/users_flattened_by_country"

# COMMAND ----------

# Helps improve query performance on filtered columns

df_flattened.write.format("delta") \
    .mode("overwrite") \
    .partitionBy("country") \
    .save(output_path)

# COMMAND ----------

df_saved = spark.read.format("delta").load(output_path)
df_saved.show(5, truncate=False)
df_saved.printSchema()

# Optional: register as Delta table for SQL/BI consumption
spark.sql("CREATE TABLE IF NOT EXISTS main.silver.users_flattened_by_country USING DELTA LOCATION '{}'".format(output_path))
