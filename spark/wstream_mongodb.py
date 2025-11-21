# spark_streaming/streaming_app.py
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import from_json, col, window, avg, sum as spark_sum
from pyspark.ml.tuning import CrossValidatorModel

# ---- 1. Spark session ----
spark = SparkSession.builder \
    .appName("DeliveryRiskStreaming") \
    .getOrCreate()

# ---- 2. Schema for incoming JSON ----
schema = StructType([
    StructField("Days for shipment (scheduled)", IntegerType()),
    StructField("Order Region", StringType()),
    StructField("Sales", DoubleType()),
    StructField("Order Item Quantity", IntegerType()),
    StructField("Order Item Profit Ratio", DoubleType()),
    StructField("Order City", StringType()),
    StructField("Latitude", DoubleType()),
    StructField("Longitude", DoubleType()),
    StructField("Customer Segment", StringType()),
    StructField("Category Name", StringType()),
    StructField("Sales per customer", DoubleType()),
    StructField("event_time", StringType())
])

# ---- 3. Read streaming from TCP bridge ----
raw_df = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

# ---- 4. Parse JSON ----
json_df = raw_df.select(from_json(col("value"), schema).alias("data")).select("data.*")

# ---- 5. Load your saved ML pipeline ----
model = CrossValidatorModel.load("../models/rf_model")

# ---- 6. Apply model ----

# Keep all columns except event_time for the pipeline do not expect it
pred_df = model.transform(json_df.drop("event_time"))

# add event_time back for windowing
pred_df = pred_df.withColumn("event_time", json_df["event_time"])

# pred_df = model.transform(json_df)

# ---- 7. Keep prediction + raw features ----
features_cols = [f.name for f in schema.fields if f.name != "event_time"]
pred_df = pred_df.select("prediction", *features_cols, col("event_time").alias("timestamp"))

# ---- 8. Write raw predictions to Postgres ----
def write_to_postgres(batch_df, batch_id):
    batch_df.write.jdbc(
        url="jdbc:postgresql://localhost:5432/delivery_streaming",
        table="predictions",
        mode="append",
        properties={"user": "postgres", "password": "kaoutar2002", "driver": "org.postgresql.Driver"}
    )

pred_df.writeStream.foreachBatch(write_to_postgres).start()

# ---- 9. Aggregation over 10-min sliding window, updated every 5 min ----
agg_df = pred_df.withColumn("event_time", col("timestamp").cast("timestamp")) \
    .groupBy(
        window(col("event_time"), "10 minutes", "5 minutes"),
        col("Order Region")
    ).agg(
        avg("Sales").alias("avg_sales"),
        avg("Sales per customer").alias("avg_sales_per_customer"),
        spark_sum("Order Item Quantity").alias("total_quantity"),
        avg("prediction").alias("avg_risk")  # avg of 0/1 = % high risk
    )

# ---- 10. Write aggregated insights to MongoDB ----
from pymongo import MongoClient

client = MongoClient("mongodb://localhost:27017/")
db = client["delivery_analytics"]
collection = db["aggregates"]

def write_to_mongo(batch_df, batch_id):
    records = batch_df.toPandas().to_dict("records")
    if records:
        collection.insert_many(records)

agg_df.writeStream.foreachBatch(write_to_mongo).outputMode("update").start()

spark.streams.awaitAnyTermination()
