from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


BROKERS = (
    "boot-l79.msc53014msk2.ep3mbd.c5.kafka.us-east-2.amazonaws.com:9098,"
    "boot-67v.msc53014msk2.ep3mbd.c5.kafka.us-east-2.amazonaws.com:9098,"
    "boot-kh3.msc53014msk2.ep3mbd.c5.kafka.us-east-2.amazonaws.com:9098"
)

TOPIC = "lzhang16_cta_trains"


# schema matching the normalized JSON via cta_producer.py
TRAIN_SCHEMA = StructType([
    StructField("observed_at", StringType(), True),
    StructField("route", StringType(), True),
    StructField("run_number", StringType(), True),
    StructField("destination", StringType(), True),
    StructField("direction", StringType(), True),
    StructField("next_station_id", StringType(), True),
    StructField("next_station", StringType(), True),
    StructField("prediction_time", StringType(), True),
    StructField("arrival_time", StringType(), True),
    StructField("is_approaching", BooleanType(), True),
    StructField("is_delayed", BooleanType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("heading", IntegerType(), True),
])


def main():
    """read live CTA train data from kafka via spark"""
    spark = (
        SparkSession.builder
        .appName("CTA Train Streaming")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # read Kafka topic--streaming df
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BROKERS)
        .option("subscribe", TOPIC)

        # AWS MSK 
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "AWS_MSK_IAM")
        .option(
            "kafka.sasl.jaas.config",
            "software.amazon.msk.auth.iam.IAMLoginModule required;"
        )
        .option(
            "kafka.sasl.client.callback.handler.class",
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        )

        # consume msgs arriving after this stream starts
        .option("startingOffsets", "latest")
        .load()
    )

    # kafka's val col w JSON as binary 
    json_stream = kafka_stream.select(
        col("value").cast("string").alias("json")
    )

    # convert ea json str into structured schema
    parsed_stream = (
        json_stream
        .select(
            from_json(col("json"), TRAIN_SCHEMA).alias("train")
        )
        .select("train.*")
    )

    HDFS_BASE = (
        "hdfs://ip-172-31-28-224.us-east-2.compute.internal:8020"
        "/user/hadoop/lzhang16_cta"
    )

    query = (
        parsed_stream.writeStream
        .format("parquet")
        .outputMode("append")
        .option(
            "path",
            f"{HDFS_BASE}/raw"
        )
        .option(
            "checkpointLocation",
            f"{HDFS_BASE}/checkpoints/raw"
        )
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()