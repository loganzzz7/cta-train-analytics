from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    hour,
    round,
    sum,
    to_timestamp,
    when,
)


HDFS_BASE = (
    "hdfs://ip-172-31-28-224.us-east-2.compute.internal:8020"
    "/user/hadoop/lzhang16_cta"
)

RAW_PATH = f"{HDFS_BASE}/raw"
BATCH_PATH = f"{HDFS_BASE}/batch"


def get_delay_stats(df, group_cols):
    """get delay stats grouped by given cols"""
    return (
        df.groupBy(*group_cols)
        .agg(
            count("*").alias("total_observations"),
            sum(
                when(col("is_delayed"), 1).otherwise(0)
            ).alias("delayed_observations"),
        )
        .withColumn(
            "delay_percentage",
            round(
                col("delayed_observations")
                / col("total_observations")
                * 100,
                2,
            ),
        )
    )


def main():
    """run batch over historical CTA data"""
    spark = (
        SparkSession.builder
        .appName("CTA Batch Analysis")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # CTA is chicago time
    spark.conf.set("spark.sql.session.timeZone", "America/Chicago")

    # read historical data from HDFS
    df = spark.read.parquet(RAW_PATH)

    print(f"Historical observations: {df.count()}")

    # convert observed time str -> timestamp
    df = df.withColumn(
        "observed_timestamp",
        to_timestamp("observed_at", "yyyy-MM-dd'T'HH:mm:ss")
    )

    # route stats
    route_stats = (
        get_delay_stats(df, ["route"])
        .orderBy("route")
    )

    # station stats
    station_stats = (
        get_delay_stats(df, ["next_station_id", "next_station"])
        .orderBy(
            col("delay_percentage").desc(),
            col("total_observations").desc(),
        )
    )

    # hourly stats
    hourly_df = df.withColumn(
        "hour",
        hour("observed_timestamp")
    )

    hourly_stats = (
        get_delay_stats(hourly_df, ["hour"])
        .orderBy("hour")
    )

    # route activity
    route_activity = (
        df.groupBy("route")
        .agg(
            count("*").alias("total_observations"),
            countDistinct("run_number").alias("unique_trains"),
        )
        .orderBy("route")
    )

    # show res
    print("\nroute stats")
    route_stats.show(truncate=False)

    print("\nstation stats")
    station_stats.show(20, truncate=False)

    print("\nhourly stats")
    hourly_stats.show(truncate=False)

    print("\nroute activity")
    route_activity.show(truncate=False)

    # write batch res to HDFS
    route_stats.write.mode("overwrite").parquet(
        f"{BATCH_PATH}/route_stats"
    )

    station_stats.write.mode("overwrite").parquet(
        f"{BATCH_PATH}/station_stats"
    )

    hourly_stats.write.mode("overwrite").parquet(
        f"{BATCH_PATH}/hourly_stats"
    )

    route_activity.write.mode("overwrite").parquet(
        f"{BATCH_PATH}/route_activity"
    )

    print(f"\nbatch res written to {BATCH_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()