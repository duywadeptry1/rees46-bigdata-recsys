import os
import time
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F
from spark_config import get_spark_session

GOLD_DIR = "data/gold"
FIG_DIR = "report/figures"


def main():
    t0 = time.time()
    os.makedirs(GOLD_DIR, exist_ok=True)
    os.makedirs(FIG_DIR, exist_ok=True)

    spark = get_spark_session("04_MultiSource_Analytics")
    df_ev = spark.read.parquet("data/silver/events_parquet")
    df_fx = spark.read.parquet("data/silver/external_fx_parquet")
    df_cal = spark.read.parquet("data/silver/external_calendar_parquet")
    df_ol = spark.read.parquet("data/silver/olist_orders_parquet")

    print("\n[1/3] JOIN REES46 (110M dong) + Ty gia ECB + Lich su kien (61 ngay)...")
    daily = (
        df_ev.groupBy("event_date")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("revenue_usd"),
        )
        .join(F.broadcast(df_fx), on="event_date", how="left")
        .join(F.broadcast(df_cal), on="event_date", how="left")
        .withColumn("revenue_eur", F.round(F.col("revenue_usd") * F.col("usd_to_eur"), 2))
        .withColumn("holiday_event", F.coalesce(F.col("holiday_event"), F.lit("Normal Day")))
        .orderBy("event_date")
    )
    pdf_daily = daily.toPandas()
    pdf_daily.to_csv(f"{GOLD_DIR}/daily_multisource_fx.csv", index=False)

    print("\n--- TOP 7 NGAY DOANH THU CAO NHAT (THANG 10-11/2019) ---")
    daily.orderBy(F.desc("revenue_usd")).select(
        "event_date", "holiday_event", "purchases", "revenue_usd", "revenue_eur"
    ).show(7, truncate=False)

    normal_avg = pdf_daily[pdf_daily["holiday_event"] == "Normal Day"]["revenue_usd"].mean()
    peak_max = pdf_daily["revenue_usd"].max()
    peak_row = pdf_daily.loc[pdf_daily["revenue_usd"].idxmax()]
    print(f"Doanh thu TB ngay thuong: ${normal_avg/1e6:.2f}M | Dinh cao nhat ({peak_row['event_date']} - {peak_row['holiday_event']}): ${peak_max/1e6:.2f}M (gap {peak_max/normal_avg:.2f}x)")

    print("\n[2/3] Phan tich hau mai Olist (Thanh toan & Giao hang vs Diem danh gia)...")
    ol_pay = (
        df_ol.filter(F.col("payment_type").isNotNull())
        .groupBy("payment_type")
        .agg(
            F.countDistinct("order_id").alias("num_orders"),
            F.round(F.avg("price_brl"), 2).alias("avg_item_price_brl"),
            F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        )
        .orderBy(F.desc("num_orders"))
    )
    ol_pay.toPandas().to_csv(f"{GOLD_DIR}/olist_payment_summary.csv", index=False)
    print("\n--- PHUONG THUC THANH TOAN OLIST ---")
    ol_pay.show(truncate=False)

    ol_del = (
        df_ol.filter((F.col("delivery_days") >= 0) & (F.col("delivery_days") <= 60) & F.col("review_score").isNotNull())
        .withColumn(
            "delivery_bucket",
            F.when(F.col("delivery_days") <= 5, "1. <= 5 ngay")
             .when(F.col("delivery_days") <= 10, "2. 6-10 ngay")
             .when(F.col("delivery_days") <= 15, "3. 11-15 ngay")
             .when(F.col("delivery_days") <= 25, "4. 16-25 ngay")
             .otherwise("5. > 25 ngay")
        )
        .groupBy("delivery_bucket")
        .agg(
            F.count("*").alias("num_items"),
            F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        )
        .orderBy("delivery_bucket")
    )
    pdf_del = ol_del.toPandas()
    pdf_del.to_csv(f"{GOLD_DIR}/olist_delivery_review.csv", index=False)
    print("\n--- TAC DONG THOI GIAN GIAO HANG LEN DIEM DANH GIA (OLIST) ---")
    ol_del.show(truncate=False)

    print("\n[3/3] Doi chieu cheo REES46 (2 thang) vs Olist & ve 2 bieu do 300 DPI...")
    r_stats = df_ev.filter(F.col("event_type") == "purchase").agg(
        F.count("*").alias("purchased_items"),
        F.countDistinct("user_id").alias("buyers"),
        F.round(F.avg("price"), 2).alias("avg_price"),
    ).collect()[0]

    r_repeat = (
        df_ev.filter(F.col("event_type") == "purchase")
        .groupBy("user_id").agg(F.countDistinct("session_id").alias("n_sess"))
        .agg(F.round(F.avg(F.when(F.col("n_sess") >= 2, 1.0).otherwise(0.0)) * 100, 2).alias("repeat_pct"))
        .collect()[0]["repeat_pct"]
    )

    o_stats = df_ol.agg(
        F.count("*").alias("purchased_items"),
        F.countDistinct("customer_id").alias("buyers"),
        F.round(F.avg("price_brl"), 2).alias("avg_price"),
        F.round(F.avg("review_score"), 2).alias("avg_review"),
    ).collect()[0]

    cross_df = pd.DataFrame([
        {
            "platform": "REES46 (10-11/2019)",
            "data_type": "Clickstream (110M events)",
            "purchased_items": int(r_stats["purchased_items"]),
            "unique_buyers": int(r_stats["buyers"]),
            "avg_item_price": f"${r_stats['avg_price']:.2f} USD",
            "repeat_buyer_pct": f"{r_repeat:.2f}%",
            "extra_signals": "Funnel, Session, Implicit Feedback",
        },
        {
            "platform": "Olist Brazil (2016-2018)",
            "data_type": "Relational (9 tables)",
            "purchased_items": int(o_stats["purchased_items"]),
            "unique_buyers": int(o_stats["buyers"]),
            "avg_item_price": f"R${o_stats['avg_price']:.2f} BRL",
            "repeat_buyer_pct": "~3.00% (unique customer)",
            "extra_signals": f"Review ({o_stats['avg_review']}/5), Payment, Delivery",
        },
    ])
    cross_df.to_csv(f"{GOLD_DIR}/cross_platform_comparison.csv", index=False)
    print("\n--- BANG DOI CHIEU CHEO DA NGUON ---")
    print(cross_df.to_string(index=False))

    # Bieu do 1: Doanh thu 61 ngay USD & EUR + danh dau dinh su kien
    pdf_daily["event_date"] = pd.to_datetime(pdf_daily["event_date"])
    fig, ax = plt.subplots(figsize=(10, 4.8))
    ax.plot(pdf_daily["event_date"], pdf_daily["revenue_usd"] / 1e6, color="#1d4ed8", linewidth=1.8, label="Doanh thu (Triệu USD)")
    ax.plot(pdf_daily["event_date"], pdf_daily["revenue_eur"] / 1e6, color="#047857", linestyle="--", linewidth=1.4, label="Quy đổi ECB (Triệu EUR)")
    peaks = pdf_daily[pdf_daily["holiday_event"] != "Normal Day"]
    ax.scatter(peaks["event_date"], peaks["revenue_usd"] / 1e6, color="#dc2626", zorder=5, s=36, label="Ngày sự kiện / Lễ hội")
    ax.set_ylabel("Doanh thu (Triệu)")
    ax.set_title("Biến động doanh thu 61 ngày (REES46 110M dòng + Tỷ giá ECB + Lịch sự kiện)")
    ax.legend()
    ax.grid(alpha=0.3)
    plt.xticks(rotation=25)
    plt.tight_layout()
    plt.savefig(f"{FIG_DIR}/fig3_4_blackfriday_multisource.png", dpi=300)
    plt.close()

    # Bieu do 2: Thoi gian giao hang vs Diem danh gia Olist
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.bar(pdf_del["delivery_bucket"], pdf_del["avg_review_score"], color="#1e3a5f", width=0.55)
    ax.set_ylim(0, 5.2)
    ax.set_ylabel("Điểm đánh giá trung bình (1 - 5 sao)")
    ax.set_title("Tác động của thời gian giao hàng đến điểm hài lòng khách hàng (Olist)")
    for i, v in enumerate(pdf_del["avg_review_score"]):
        ax.text(i, v + 0.1, f"{v:.2f}★", ha="center", fontsize=9, fontweight="bold")
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(f"{FIG_DIR}/fig3_5_olist_delivery_review.png", dpi=300)
    plt.close()

    print(f"\nHoan tat phan tich da nguon trong {time.time() - t0:.1f} giay.")
    spark.stop()


if __name__ == "__main__":
    main()
