# spark_stream.py
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import from_json, col
from pyspark.ml.tuning import CrossValidatorModel 

# ---- 1. Spark session ----
# AJOUT CRITIQUE : Inclusion du pilote PostgreSQL via spark.jars.packages
spark = SparkSession.builder \
    .appName("SparkStreaming") \
    .config("spark.hadoop.fs.permissions.umask-mode", "022") \
    .config("spark.hadoop.fs.file.impl.disable.cache", "true") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointOutput", "true") \
    .getOrCreate()


# ---- 2. Schema ----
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
# CORRECTION : Utilisation du nom du service "bridge" au lieu de "localhost"
raw_df = spark.readStream \
    .format("socket") \
    .option("host", "bridge") \
    .option("port", 9000)\
    .load()

# ---- 4. Convert JSON to columns ----
json_df = raw_df.select(from_json(col("value"), schema).alias("data")).select("data.*")

# ---- 5. Load your trained ML pipeline ----
try:
    model = CrossValidatorModel.load("/app/model/rf_model")
except Exception as e:
    # Arrête l'application si le modèle ne charge pas
    print(f"FATAL ERROR: Failed to load model from /app/model/rf_model. Error: {e}")
    spark.stop()
    exit(1)


# ---- 6. Apply model ----
# CORRECTION DÉFINITIVE : Passe le DataFrame entier (y compris event_time) au modèle.
# Le modèle ajoute les prédictions et conserve event_time.
pred_df = model.transform(json_df)


# ---- 7. Select output columns ----
# event_time est maintenant directement dans pred_df
output_cols = ["prediction", *[f.name for f in schema.fields]]
pred_df = pred_df.select(*output_cols)


# ---- 8. Write to console (debug) ----
query_console = pred_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("checkpointLocation", "/tmp/spark_checkpoint/console") \
    .start()


# ---- 9. Write to Postgres ----
def write_to_postgres(batch_df, batch_id):
    print(f"Writing batch {batch_id} to Postgres (URL: jdbc:postgresql://postgres:5432/sparkdb)...")

    if batch_df.count() == 0:
        print(f"Batch {batch_id} is empty. Skipping write.")
        return

    # Utilisation du nom du service 'postgres' dans l'URL JDBC
    batch_df.write.format("jdbc").options(
        url="jdbc:postgresql://postgres:5432/sparkdb",
        dbtable="predictions",
        user="spark",
        password="spark",
        driver="org.postgresql.Driver",
    ).mode("append").save()
    
    print(f"Batch {batch_id} written successfully.")


query_postgres = pred_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "/tmp/spark_checkpoint/postgres") \
    .start()


# Attend la fin de tous les flux
spark.streams.awaitAnyTermination()