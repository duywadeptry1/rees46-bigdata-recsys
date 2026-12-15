import os
from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "REES46_BigData_RecSys") -> SparkSession:
    os.makedirs("tmp_spark", exist_ok=True)
    local_dir = os.path.abspath("tmp_spark")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[4]")
        .config("spark.driver.memory", "6g")
        .config("spark.driver.maxResultSize", "2g")
        .config("spark.memory.fraction", "0.6")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.local.dir", local_dir)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
