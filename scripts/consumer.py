from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import *
import great_expectations as ge
import psycopg2
import json
from datetime import datetime

# --- Config ---
KAFKA_BROKER = 'localhost:9092'
TOPIC = 'raw_records'
PG_HOST = 'localhost'
PG_DB = 'observability'
PG_USER = 'postgres'
PG_PASSWORD = 'postgres'
PARQUET_OUTPUT = '../data/validated/'

# --- Spark Session ---
spark = SparkSession.builder \
    .appName("DataObservability") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --- Schema matching our producer columns ---
schema = StructType([
    StructField("passenger_count",        DoubleType()),
    StructField("trip_distance",          DoubleType()),
    StructField("fare_amount",            DoubleType()),
    StructField("total_amount",           DoubleType()),
    StructField("tpep_pickup_datetime",   StringType()),
    StructField("tpep_dropoff_datetime",  StringType()),
    StructField("PULocationID",           IntegerType()),
    StructField("DOLocationID",           IntegerType()),
])

# --- Read stream from Kafka ---
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# --- Parse JSON messages ---
parsed_stream = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# --- Validation function run on each micro-batch ---
def validate_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Convert to pandas for GE
    pandas_df = batch_df.toPandas()
    total = len(pandas_df)

    # Run GE validations
    ge_df = ge.from_pandas(pandas_df)

    results = {
        "passenger_count_not_null": ge_df.expect_column_values_to_not_be_null("passenger_count").success,
        "passenger_count_range":    ge_df.expect_column_values_to_be_between("passenger_count", 1, 6).success,
        "trip_distance_range":      ge_df.expect_column_values_to_be_between("trip_distance", 0.1, 100).success,
        "fare_amount_positive":     ge_df.expect_column_values_to_be_between("fare_amount", 0, 500).success,
        "total_amount_positive":    ge_df.expect_column_values_to_be_between("total_amount", 0, 500).success,
        "pickup_location_valid":    ge_df.expect_column_values_to_be_between("PULocationID", 1, 265).success,
        "dropoff_location_valid":   ge_df.expect_column_values_to_be_between("DOLocationID", 1, 265).success,
    }

    passed = sum(results.values())
    failed = len(results) - passed
    quality_score = round(passed / len(results), 4)

    print(f"Batch {batch_id} | Records: {total} | Quality score: {quality_score}")

    # Write metrics to PostgreSQL
    conn = psycopg2.connect(
        host=PG_HOST, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD
    )
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO quality_metrics
            (batch_id, total_records, passed_checks, failed_checks, quality_score, column_errors)
        VALUES (%s, %s, %s, %s, %s, %s)
    """, (
        batch_id,
        total,
        passed,
        failed,
        quality_score,
        json.dumps(results)
    ))
    conn.commit()
    cur.close()
    conn.close()

    # Write valid rows to Parquet
    valid_df = batch_df.filter(
        col("passenger_count").isNotNull() &
        (col("passenger_count") >= 1) &
        (col("trip_distance") >= 0.1) &
        (col("fare_amount") >= 0)
    )
    if not valid_df.isEmpty():
        valid_df.write.mode("append").parquet(PARQUET_OUTPUT)

# --- Start the stream ---
query = parsed_stream.writeStream \
    .foreachBatch(validate_batch) \
    .option("checkpointLocation", "/tmp/checkpoint") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
