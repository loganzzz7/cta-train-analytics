import happybase
from pyspark.sql import SparkSession


HDFS_BASE = (
    "hdfs://ip-172-31-28-224.us-east-2.compute.internal:8020"
    "/user/hadoop/lzhang16_cta"
)

BATCH_PATH = f"{HDFS_BASE}/batch"


def put_row(table, row_key, data):
    """put one row into HBase"""
    table.put(
        str(row_key),
        {
            f"stats:{key}": str(value)
            for key, value in data.items()
        },
    )


def main():
    """publish batch res from HDFS -> HBase"""
    spark = (
        SparkSession.builder
        .appName("CTA HBase Publisher")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    connection = happybase.Connection("localhost")
    connection.open()

    # route stats
    df = spark.read.parquet(f"{BATCH_PATH}/route_stats")
    table = connection.table("lzhang16_cta_route_stats")

    for row in df.collect():
        put_row(
            table,
            row.route,
            {
                "total": row.total_observations,
                "delayed": row.delayed_observations,
                "delay_pct": row.delay_percentage,
            },
        )

    # station stats
    df = spark.read.parquet(f"{BATCH_PATH}/station_stats")
    table = connection.table("lzhang16_cta_station_stats")

    for row in df.collect():
        put_row(
            table,
            row.next_station_id,
            {
                "name": row.next_station,
                "total": row.total_observations,
                "delayed": row.delayed_observations,
                "delay_pct": row.delay_percentage,
            },
        )

    # hourly stats
    df = spark.read.parquet(f"{BATCH_PATH}/hourly_stats")
    table = connection.table("lzhang16_cta_hourly_stats")

    for row in df.collect():
        put_row(
            table,
            row.hour,
            {
                "total": row.total_observations,
                "delayed": row.delayed_observations,
                "delay_pct": row.delay_percentage,
            },
        )

    # route activity
    df = spark.read.parquet(f"{BATCH_PATH}/route_activity")
    table = connection.table("lzhang16_cta_route_activity")

    for row in df.collect():
        put_row(
            table,
            row.route,
            {
                "total": row.total_observations,
                "unique_trains": row.unique_trains,
            },
        )

    connection.close()
    spark.stop()

    print("batch res published to HBase")


if __name__ == "__main__":
    main()