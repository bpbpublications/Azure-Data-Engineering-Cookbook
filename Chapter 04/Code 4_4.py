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

df_users = df_users.withColumnRenamed("id", "user_id")
df_txn = df_txn.withColumnRenamed("uid", "user_id")

df_user_txn = df_users.join(df_txn, on="user_id", how="inner")

df_enriched = df_user_txn.join(df_campaign, on="campaign_id", how="left")

df_enriched.printSchema()
# Preview records
df_enriched.display()
# Count records
print("Total records after join:", df_enriched.count())


from pyspark.sql.functions import broadcast
df_enriched = df_user_txn.join(broadcast(df_campaign), on="campaign_id", how="left")


df_enriched.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://silver@stgazdeci.dfs.core.windows.net/enriched_users_data")

df_enriched.display()
# Count records
print("Total records after join:", df_enriched.count())
