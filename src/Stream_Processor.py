from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, when, window, avg
import json

# 1. Schema Enforcement
iot_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("soil_moisture", DoubleType(), True),
    StructField("water_level", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# 2. Auto Loader with Backpressure Tuning
# maxFilesPerTrigger = 500 prevents metadata bottlenecks from the 3.2k+ small files
raw_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.maxFilesPerTrigger", 500) 
    .schema(iot_schema)
    .load("/Volumes/workspace/crop_project/iot_landing_zone/"))

# 3. Stateful Analytics (Windowing & Watermarking)
# 5-minute sliding windows smooth out sensor noise; Watermark manages State memory
analytics_stream = (raw_stream
    .withColumn("event_time", col("timestamp").cast("timestamp"))
    .withWatermark("event_time", "10 minutes") 
    .groupBy(
        window(col("event_time"), "5 minutes", "2 minutes"),
        col("device_id")
    )
    .agg(
        avg("soil_moisture").alias("avg_moisture"),
        avg("water_level").alias("avg_water")
    )
    .withColumn("status", when(col("avg_moisture") < 25, "CRITICAL").otherwise("NORMAL")))

# 4. Checkpoint Configuration for Fault-Tolerance
checkpoint_path = "/Volumes/workspace/crop_project/iot_landing_zone/checkpoints/final_v1/"
dbutils.fs.mkdirs(checkpoint_path)

# 5. Incremental Sink to Delta Lake
query = (analytics_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True) # Optimized for batch-burst processing
    .toTable("workspace.crop_project.final_iot_analytics"))

query.awaitTermination()

# 6. Extract Performance Metrics
print(json.dumps(query.lastProgress, indent=2, default=lambda o: str(o)))