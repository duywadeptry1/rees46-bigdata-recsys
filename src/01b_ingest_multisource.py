import json
import os
import time
import urllib.request
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, FloatType
from spark_config import get_spark_session

SILVER_EVENTS = "data/silver/events_parquet"
SILVER_OLIST = "data/silver/olist_orders_parquet"
SILVER_FX = "data/silver/external_fx_parquet"
SILVER_CAL = "data/silver/external_calendar_parquet"


def fetch_ecb_fx_rates():
    print("\n[1/3] Goi API ty gia lich su ECB (Frankfurter) cho thang 10-11/2019...")
    url = "https://api.frankfurter.app/2019-10-01..2019-11-30?from=USD&to=EUR,GBP"
    os.makedirs("data/bronze/external", exist_ok=True)
    os.makedirs(SILVER_FX, exist_ok=True)
    os.makedirs(SILVER_CAL, exist_ok=True)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        with open("data/bronze/external/fx_rates_ecb.json", "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        rates = payload["rates"]
    except Exception as e:
        print(f"Canh bao API ({e}), dung ty gia tham chieu.")
        rates = {"2019-10-01": {"EUR": 0.917, "GBP": 0.815}}

    all_dates = pd.date_range("2019-10-01", "2019-11-30", freq="D")
    df_fx = pd.DataFrame([{"event_date": d, "usd_to_eur": float(v["EUR"]), "usd_to_gbp": float(v["GBP"])} for d, v in rates.items()])
    df_fx["event_date"] = pd.to_datetime(df_fx["event_date"])
    df_fx = df_fx.set_index("event_date").reindex(all_dates).ffill().bfill().reset_index().rename(columns={"index": "event_date"})
    df_fx["event_date"] = df_fx["event_date"].dt.date
    df_fx.to_parquet(f"{SILVER_FX}/fx.parquet", index=False)
    print(f"Da luu ty gia ECB: {len(df_fx)} ngay -> {SILVER_FX}")

    events_cal = [
        ("2019-10-10", "10.10 Sale"), ("2019-10-31", "Halloween"),
        ("2019-11-11", "Singles Day 11.11"), ("2019-11-15", "Pre-Black Friday Peak"),
        ("2019-11-16", "Pre-Black Friday Peak"), ("2019-11-17", "Pre-Black Friday Peak"),
        ("2019-11-29", "Black Friday"), ("2019-11-30", "Black Friday Weekend"),
    ]
    df_cal = pd.DataFrame(events_cal, columns=["event_date", "holiday_event"])
    df_cal["event_date"] = pd.to_datetime(df_cal["event_date"]).dt.date
    df_cal.to_parquet(f"{SILVER_CAL}/calendar.parquet", index=False)
    print(f"Da luu lich su kien: {len(df_cal)} ngay -> {SILVER_CAL}")


def ingest_rees46_nov(spark):
    print("\n[2/3] Nap tang truong 2019-Nov.csv vao Parquet (Dynamic Partition Overwrite)...")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    schema = StructType([
        StructField("event_time", StringType(), True), StructField("event_type", StringType(), True),
        StructField("product_id", IntegerType(), True), StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True), StructField("brand", StringType(), True),
        StructField("price", FloatType(), True), StructField("user_id", IntegerType(), True),
        StructField("user_session", StringType(), True),
    ])
    df_raw = spark.read.csv("data/bronze/2019-Nov.csv", header=True, schema=schema)
    cp = F.split(F.col("category_code"), r"\.")
    df_nov = (
        df_raw.filter(
            F.col("event_type").isin("view", "cart", "purchase")
            & F.col("product_id").isNotNull() & F.col("user_id").isNotNull()
            & F.col("user_session").isNotNull() & (F.col("price") >= 0.0)
        )
        .withColumn("event_ts", F.to_timestamp(F.substring("event_time", 1, 19), "yyyy-MM-dd HH:mm:ss"))
        .filter(F.col("event_ts").isNotNull())
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_hour", F.hour("event_ts").cast("tinyint"))
        .withColumn("cat_l1", F.coalesce(cp.getItem(0), F.lit("unknown")))
        .withColumn("cat_l2", F.coalesce(cp.getItem(1), F.lit("unknown")))
        .withColumn("cat_l3", F.coalesce(cp.getItem(2), F.lit("unknown")))
        .withColumn("brand", F.lower(F.trim(F.coalesce(F.col("brand"), F.lit("unknown")))))
        .withColumn("session_id", F.xxhash64("user_session"))
        .select("event_ts", "event_date", "event_hour", "event_type", "product_id", "category_id", "cat_l1", "cat_l2", "cat_l3", "brand", "price", "user_id", "session_id")
    )
    df_nov.repartition("event_date").write.mode("overwrite").partitionBy("event_date").parquet(SILVER_EVENTS)
    print(f"Tong so dong REES46 (Thang 10 + 11): {spark.read.parquet(SILVER_EVENTS).count():,}")


def ingest_olist(spark):
    print("\n[3/3] Tich hop 6 bang quan he Olist -> Silver Parquet...")
    d = "data/bronze/olist"
    orders = spark.read.csv(f"{d}/olist_orders_dataset.csv", header=True, inferSchema=True)
    items = spark.read.csv(f"{d}/olist_order_items_dataset.csv", header=True, inferSchema=True)
    products = spark.read.csv(f"{d}/olist_products_dataset.csv", header=True, inferSchema=True)
    trans = spark.read.csv(f"{d}/product_category_name_translation.csv", header=True, inferSchema=True)
    reviews = spark.read.csv(f"{d}/olist_order_reviews_dataset.csv", header=True, inferSchema=True) \
        .groupBy("order_id").agg(F.avg("review_score").alias("review_score"))
    payments = spark.read.csv(f"{d}/olist_order_payments_dataset.csv", header=True, inferSchema=True) \
        .groupBy("order_id").agg(
            F.first("payment_type").alias("payment_type"),
            F.sum("payment_value").alias("payment_value"),
            F.max("payment_installments").alias("payment_installments"),
        )
    df_olist = (
        orders.filter(F.col("order_status") == "delivered")
        .join(items, "order_id", "inner")
        .join(products.select("product_id", "product_category_name"), "product_id", "left")
        .join(trans, "product_category_name", "left")
        .join(reviews, "order_id", "left")
        .join(payments, "order_id", "left")
        .withColumn("category_en", F.coalesce(F.col("product_category_name_english"), F.lit("unknown")))
        .withColumn("delivery_days", F.datediff(F.to_date("order_delivered_customer_date"), F.to_date("order_purchase_timestamp")))
        .select("order_id", "customer_id", "product_id", "category_en", F.col("price").cast("float").alias("price_brl"), F.col("freight_value").cast("float").alias("freight_brl"), "payment_type", "payment_installments", F.round("review_score", 2).alias("review_score"), "delivery_days", F.to_date("order_purchase_timestamp").alias("order_date"))
    )
    df_olist.write.mode("overwrite").parquet(SILVER_OLIST)
    print(f"Tong so dong Olist sach (delivered): {df_olist.count():,}")


def main():
    t0 = time.time()
    fetch_ecb_fx_rates()
    spark = get_spark_session("01b_MultiSource_Ingestion")
    ingest_rees46_nov(spark)
    ingest_olist(spark)
    print(f"\nHoan tat tich hop da nguon trong {time.time() - t0:.1f} giay.")
    spark.stop()


if __name__ == "__main__":
    main()
