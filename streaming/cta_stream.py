import happybase

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, from_json, max, sum, when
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

HDFS_BASE = (
    "hdfs://ip-172-31-28-224.us-east-2.compute.internal:8020"
    "/user/hadoop/lzhang16_cta"
)

LIVE_TABLE = "lzhang16_cta_live_routes"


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


def write_live_routes(batch_df, batch_id):
    """write live route stats to HBase"""

    # skip empty batch
    if batch_df.isEmpty():
        return

    # calculate live stats for ea route
    route_stats = (
        batch_df.groupBy("route")
        .agg(
            count("*").alias("trains"),
            sum(
                when(col("is_delayed"), 1).otherwise(0)
            ).alias("delayed"),
            sum(
                when(col("is_approaching"), 1).otherwise(0)
            ).alias("approaching"),
            max("observed_at").alias("updated_at"),
        )
    )

    connection = happybase.Connection("localhost")
    connection.open()

    table = connection.table(LIVE_TABLE)

    # write ea route as one HBase row
    for row in route_stats.collect():
        table.put(
            row.route,
            {
                "stats:trains": str(row.trains),
                "stats:delayed": str(row.delayed),
                "stats:approaching": str(row.approaching),
                "stats:updated_at": str(row.updated_at),
            },
        )

    connection.close()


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

    # master data -> HDFS
    raw_query = (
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

    # speed layer -> HBase
    live_query = (
        parsed_stream.writeStream
        .foreachBatch(write_live_routes)
        .option(
            "checkpointLocation",
            f"{HDFS_BASE}/checkpoints/live"
        )
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()