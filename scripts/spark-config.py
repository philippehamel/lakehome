#!/usr/bin/env python3
"""
Spark standalone-cluster writing to catalog test

docker compose exec spark-master \
    /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark/scripts/spark-config.py

docker compose run --rm awscli s3 ls s3://lakehome/ --recursive

"""


from pyspark.sql import SparkSession, Row
from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType, TimestampType
from pyspark.sql.functions import days
from datetime import datetime
import os


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("session-config")  # type: ignore
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehome",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehome.type", "rest")
        .config("spark.sql.catalog.lakehome.uri", "http://rest-catalog:8181")
        .config("spark.sql.catalog.lakehome.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lakehome.s3.endpoint", "http://seaweed-s3:8333")
        .config("spark.sql.catalog.lakehome.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehome.s3.access-key-id",
                os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.sql.catalog.lakehome.s3.secret-access-key",
                os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.sql.catalog.lakehome.client.region", "us-east-1")
        .config("spark.sql.defaultCatalog", "lakehome")
        .getOrCreate()
    )


def main() -> None:
    spark = get_spark()
    print(f"Spark version: {spark.version}")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehome.demo")

    schema = StructType([
        StructField("id",         LongType(),      nullable=False),
        StructField("user_id",    LongType(),      nullable=False),
        StructField("event_type", StringType(),    nullable=False),
        StructField("amount",     DoubleType(),    nullable=False),
        StructField("ts",         TimestampType(), nullable=False),
    ])

    (
        spark.createDataFrame([], schema)
        .writeTo("lakehome.demo.events")
        .partitionedBy(days("ts"))  # type: ignore
        .tableProperty("write.format.default", "parquet")
        .createOrReplace()
    )

    rows = [
        Row(id=1, user_id=101, event_type="purchase", amount=49.99,
            ts=datetime(2024, 1, 15, 10, 0, 0)),
        Row(id=2, user_id=102, event_type="refund",   amount=19.99,
            ts=datetime(2024, 1, 15, 11, 0, 0)),
        Row(id=3, user_id=101, event_type="purchase", amount=99.00,
            ts=datetime(2024, 2,  3,  9, 0, 0)),
    ]
    spark.createDataFrame(rows, schema).writeTo("lakehome.demo.events").append()

    spark.table("lakehome.demo.events").show(truncate=False)


if __name__ == "__main__":
    main()