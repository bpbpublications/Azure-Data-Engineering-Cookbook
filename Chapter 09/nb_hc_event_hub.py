# =========================================================
# Notebook: Event Hubs → Spark Structured Streaming → Delta
# Dataset: Healthcare Events
# =========================================================

from pyspark.sql.types import *
from pyspark.sql.functions import *
from pyspark.sql import SparkSession

# ------------------------------------
# Event Hubs Connection Configuration
# ------------------------------------

event_hubs_connection_string = (
    "Endpoint=sb://rt-ingestion-ns.servicebus.windows.net/;"
    "SharedAccessKeyName=hc-consumer-listen-policy;"
    "SharedAccessKey=05v3B1awKwqpzDFZ+qjlPejVUSwvIVZhV+AEhNzP9Bg=;"
    "EntityPath=hc-events-eh"
)

eh_conf = {
    "eventhubs.connectionString": spark._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(
        event_hubs_connection_string
    ),
    "startingPositions": """{"offset": "-1"}"""
}

# --------------------------------------------
# Read Stream from Azure Event Hubs
# --------------------------------------------

raw_stream_df = (
    spark.readStream
         .format("eventhubs")
         .options(**eh_conf)
         .load()
)

# --------------------------------------------
# Healthcare Event Schema
# --------------------------------------------

healthcare_schema = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType()),   # parse later
    StructField("source_system", StringType()),
    StructField("patient_id", StringType()),
    StructField("encounter_id", StringType()),
    StructField("provider_id", StringType()),
    StructField("department", StringType()),
    StructField("encounter_type", StringType()),
    StructField("estimated_cost", IntegerType()),
    StructField("severity_level", StringType())
])

#------------------------------------
# Parse JSON Payload & Transform
# -----------------------------------

parsed_stream_df = (
    raw_stream_df
        .selectExpr("CAST(body AS STRING) AS json_payload")
        .select(from_json(col("json_payload"), ArrayType(healthcare_schema)).alias("events"))
        .selectExpr("explode(events) as event")
        .select("event.*")
        .withColumn("event_time", to_timestamp("event_time"))
        .withColumn("ingestion_time", current_timestamp())
)

# --------------------------------------------
# Write Stream to Delta with Checkpointing
# --------------------------------------------

query = (
    parsed_stream_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", "Files/checkpoints/hc_events")
        .trigger(processingTime="30 seconds")
        .toTable("hc_events")
)

# -------------------------------
# Display records from the table
# -------------------------------

display(spark.read.table("hc_events"))
