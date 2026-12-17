# Load enriched dataset
df_enriched = spark.read.format("delta") \
    .load("abfss://silver@stgazdeci.dfs.core.windows.net/enriched_users_data")

df_enriched.display()

from pyspark.sql.functions import sum, avg, countDistinct, max, min

campaign_metrics = (df_enriched
    .groupBy("campaign_id", "campaign_name")
    .agg(
        countDistinct("user_id").alias("UniqueUsers"),
        countDistinct("txn_id").alias("TotalTransactions"),
        sum("amount").alias("TotalRevenue"),
        avg("amount").alias("AvgTransaction"),
        max("amount").alias("MaxTransaction"),
        min("amount").alias("MinTransaction")
    ))

campaign_metrics.display()

campaign_metrics.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stgazdeci.dfs.core.windows.net/campaign_metrics")


campaign_metrics.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stgazdeci.dfs.core.windows.net/campaign_metrics")