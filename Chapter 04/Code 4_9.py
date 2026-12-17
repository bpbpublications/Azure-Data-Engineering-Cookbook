# Cleaned User profile data from CSV
df_users = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .load("abfss://silver@stgazdeci.dfs.core.windows.net/cleaned_users")

# Transactions data from CSV
df_txn = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("abfss://raw@stgazdeci.dfs.core.windows.net/transactions.csv")

# Campaign metadata
df_campaign = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("abfss://raw@stgazdeci.dfs.core.windows.net/campaigns.csv")


# Standardize column names
df_users = df_users.withColumnRenamed("id", "user_id")
df_txn = df_txn.withColumnRenamed("uid", "user_id")


# Inner join users & transactions
df_user_txn = df_users.join(df_txn, on="user_id", how="inner")

# Left join with campaigns (broadcast for performance)
from pyspark.sql.functions import broadcast
df_enriched = df_user_txn.join(broadcast(df_campaign), on="campaign_id", how="left")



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

df_enriched = df_enriched.withColumn("TransactionCategory", categorize_txn_udf(df_enriched["amount"]))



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



# Enriched dataset (Silver layer)
df_enriched.write.format("delta").mode("overwrite").save("abfss://silver@stgazdeci.dfs.core.windows.net/enriched_user_data")

# Aggregated metrics (Gold layer)
campaign_metrics.write.format("delta").mode("overwrite").save("abfss://silver@stgazdeci.dfs.core.windows.net/campaign_metrics")


# Register as Delta tables
spark.sql("""
CREATE TABLE IF NOT EXISTS main.silver.enriched_user_data
USING DELTA
LOCATION 'abfss://silver@stgazdeci.dfs.core.windows.net/enriched_user_data'
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS main.gold.campaign_metrics
USING DELTA
LOCATION 'abfss://gold@stgazdeci.dfs.core.windows.net/campaign_metrics'
""")
