# Load enriched dataset
df_enriched = spark.read.format("delta") \
    .load("abfss://silver@stgazdeci.dfs.core.windows.net/enriched_users_data")

df_enriched.display()

def categorize_transaction(amount):
    if amount >= 500:
        return "High"
    elif amount >= 300:
        return "Medium"
    else:
        return "Low"
    
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

categorize_txn_udf = udf(categorize_transaction, StringType())

df_with_category = df_enriched.withColumn(
    "TransactionCategory", categorize_txn_udf(df_enriched["amount"])
)


df_with_category.select("txn_id", "amount", "TransactionCategory").display()



spark.udf.register("categorize_txn", categorize_transaction, StringType())

df_enriched.createOrReplaceTempView("enriched_users_data")

spark.sql("""
SELECT txn_id, amount, categorize_txn(amount) AS TransactionCategory
FROM enriched_users_data
""").show()



df_with_category.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stgazdeci.dfs.core.windows.net/transactions_with_category")