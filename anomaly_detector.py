from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, avg, stddev,
    abs as spark_abs, lit, current_timestamp,
    to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, BooleanType
)

KAFKA_BROKER = "localhost:9092"
INPUT_TOPIC = "sensor-readings"
OUTPUT_TOPIC = "anomaly-alerts"
CHECKPOINT_DIR = "/tmp/spark-checkpoints/anomaly-detector"

Z_SCORE_THRESHOLD = 2.5

print("starting spark detector")
print(f"z threshold: {Z_SCORE_THRESHOLD}")

def build_spark():
    spark = (
        SparkSession.builder
        .appName("SensorAnomalyDetector")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

sensor_schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("timestamp", DoubleType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("pressure", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("anomaly_injected", BooleanType(), True),
])

def run():
    spark = build_spark()

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream
        .select(from_json(col("value").cast("string"), sensor_schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("timestamp").cast("long")))
        .filter(col("sensor_id").isNotNull())
    )

    def process_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        print(f"batch {batch_id} -- {batch_df.count()} rows")

        stats = (
            batch_df
            .groupBy("sensor_id")
            .agg(
                avg("temperature").alias("avg_temp"),
                stddev("temperature").alias("std_temp"),
                avg("pressure").alias("avg_pressure"),
                stddev("pressure").alias("std_pressure"),
                avg("humidity").alias("avg_humidity"),
                stddev("humidity").alias("std_humidity"),
            )
        )

        scored = batch_df.join(stats, on="sensor_id", how="left")

        flagged = (
            scored
            .withColumn("temp_z", spark_abs((col("temperature") - col("avg_temp")) / (col("std_temp") + lit(1e-6))))
            .withColumn("pressure_z", spark_abs((col("pressure") - col("avg_pressure")) / (col("std_pressure") + lit(1e-6))))
            .withColumn("humidity_z", spark_abs((col("humidity") - col("avg_humidity")) / (col("std_humidity") + lit(1e-6))))
            .withColumn("is_anomaly",
                (col("temp_z") > Z_SCORE_THRESHOLD) |
                (col("pressure_z") > Z_SCORE_THRESHOLD) |
                (col("humidity_z") > Z_SCORE_THRESHOLD)
            )
            .withColumn("detected_at", current_timestamp())
        )

        anomalies = flagged.filter(col("is_anomaly") == True)
        n = anomalies.count()

        if n > 0:
            print(f">>> {n} anomalies in batch {batch_id}")
            anomalies.select(
                "sensor_id", "timestamp",
                "temperature", "temp_z",
                "pressure", "pressure_z",
                "humidity", "humidity_z",
                "anomaly_injected"
            ).show(truncate=False)

            from pyspark.sql.functions import to_json, struct
            (
                anomalies
                .select(
                    col("sensor_id").alias("key"),
                    to_json(struct(
                        "sensor_id", "timestamp", "detected_at",
                        "temperature", "temp_z",
                        "pressure", "pressure_z",
                        "humidity", "humidity_z",
                        "is_anomaly", "anomaly_injected"
                    )).alias("value")
                )
                .write
                .format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BROKER)
                .option("topic", OUTPUT_TOPIC)
                .save()
            )
        else:
            print(f"batch {batch_id} clean")

    query = (
        parsed
        .writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()

if __name__ == "__main__":
    run()
