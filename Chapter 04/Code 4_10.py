from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

txn_schema = StructType([
    StructField("txn_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("campaign_id", StringType(), True),
    StructField("txn_time", TimestampType(), True)
])

streaming_txn = (spark.readStream.format("delta")
    .schema(txn_schema)
    .load("abfss://raw@stgazdeci.dfs.core.windows.net/streaming_transactions"))



# Enrich with users and campaigns (static datasets)
df_users = spark.read.format("delta").load("abfss://silver@stgazdeci.dfs.core.windows.net /users_flattened")
df_campaign = spark.read.format("delta").load("abfss://raw@stgazdeci.dfs.core.windows.net /campaigns")

from pyspark.sql.functions import broadcast

# Join streaming transactions with static data
df_enriched_stream = streaming_txn.join(broadcast(df_users), on="user_id", how="inner") \
                                  .join(broadcast(df_campaign), on="campaign_id", how="left")



from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

def categorize_transaction(amount):
    if amount >= 500:
        return "High"
    elif amount >= 300:
        return "Medium"
    else:
        return "Low"

categorize_txn_udf = udf(categorize_transaction, StringType())

df_enriched_stream = df_enriched_stream.withColumn("TransactionCategory", categorize_txn_udf("amount"))



query = (df_enriched_stream.writeStream
         .format("delta")
         .outputMode("append")           # Options: append, update, complete
         .option("checkpointLocation", "abfss://silver@stgazdeci.dfs.core.windows.net/checkpoints/enriched_txn_stream")
         .start("abfss://silver@stgazdeci.dfs.core.windows.net/enriched_txn_stream"))


from pyspark.sql.functions import window, sum, countDistinct

campaign_metrics_stream = (df_enriched_stream
    .withWatermark("txn_time", "10 minutes")
    .groupBy("campaign_id", "campaign_name", window("txn_time", "1 hour"))
    .agg(
        countDistinct("user_id").alias("UniqueUsers"),
        sum("amount").alias("TotalRevenue")
    ))

campaign_metrics_stream.writeStream \
    .format("delta") \
    .outputMode("update") \
    .option("checkpointLocation", "abfss://gold@stgazdeci.dfs.core.windows.net/checkpoints/streaming_campaign_metrics") \
    .start("abfss://gold@stgazdeci.dfs.core.windows.net/streaming_campaign_metrics")

