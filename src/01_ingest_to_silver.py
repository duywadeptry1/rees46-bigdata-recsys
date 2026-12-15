import os
import time
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, FloatType
)
from spark_config import get_spark_session

BRONZE_PATH = "data/bronze/2019-Oct.csv"
SILVER_PATH = "data/silver/events_parquet"


def get_dir_size_mb(path: str) -> float:
    if os.path.isfile(path):
        return os.path.getsize(path) / (1024 * 1024)
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return total / (1024 * 1024)


def main():
    t0 = time.time()
    spark = get_spark_session("01_Ingest_Bronze_To_Silver")

    raw_schema = StructType([
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", FloatType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("user_session", StringType(), True),
    ])

    df_raw = spark.read.csv(BRONZE_PATH, header=True, schema=raw_schema)
    cat_parts = F.split(F.col("category_code"), r"\.")

    df_silver = (
        df_raw
        .filter(
            F.col("event_type").isin("view", "cart", "purchase")
            & F.col("product_id").isNotNull()
            & F.col("user_id").isNotNull()
            & F.col("user_session").isNotNull()
            & (F.col("price") >= 0.0)
        )
        .withColumn(
            "event_ts",
            F.to_timestamp(F.substring(F.col("event_time"), 1, 19), "yyyy-MM-dd HH:mm:ss")
        )
        .filter(F.col("event_ts").isNotNull())
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("event_hour", F.hour(F.col("event_ts")).cast("tinyint"))
        .withColumn("cat_l1", F.coalesce(cat_parts.getItem(0), F.lit("unknown")))
        .withColumn("cat_l2", F.coalesce(cat_parts.getItem(1), F.lit("unknown")))
        .withColumn("cat_l3", F.coalesce(cat_parts.getItem(2), F.lit("unknown")))
        .withColumn(
            "brand",
            F.lower(F.trim(F.coalesce(F.col("brand"), F.lit("unknown"))))
        )
        .withColumn("session_id", F.xxhash64(F.col("user_session")))
        .select(
            "event_ts",
            "event_date",
            "event_hour",
            "event_type",
            "product_id",
            "category_id",
            "cat_l1",
            "cat_l2",
            "cat_l3",
            "brand",
            "price",
            "user_id",
            "session_id",
        )
    )

    (
        df_silver
        .repartition("event_date")
        .write
        .mode("overwrite")
        .partitionBy("event_date")
        .parquet(SILVER_PATH)
    )

    df_check = spark.read.parquet(SILVER_PATH)
    total_rows = df_check.count()
    n_users = df_check.select("user_id").distinct().count()
    n_products = df_check.select("product_id").distinct().count()

    print("\n=== BÁO CÁO CHUYỂN ĐỔI BRONZE -> SILVER ===")
    bronze_mb = get_dir_size_mb(BRONZE_PATH)
    silver_mb = get_dir_size_mb(SILVER_PATH)
    reduction = (1 - silver_mb / bronze_mb) * 100 if bronze_mb > 0 else 0

    print(f"Thời gian chạy        : {time.time() - t0:.1f} giây")
    print(f"Dung lượng Bronze CSV : {bronze_mb:,.1f} MB")
    print(f"Dung lượng Silver PQ  : {silver_mb:,.1f} MB (giảm {reduction:.1f}%)")
    print(f"Tổng số dòng sạch     : {total_rows:,}")
    print(f"Số người dùng duy nhất: {n_users:,}")
    print(f"Số sản phẩm duy nhất  : {n_products:,}")

    print("\nPhân bố theo loại hành vi (event_type):")
    df_check.groupBy("event_type").count().orderBy(F.desc("count")).show()

    spark.stop()


if __name__ == "__main__":
    main()
