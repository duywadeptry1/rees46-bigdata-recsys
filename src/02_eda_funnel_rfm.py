import json
import os
import time
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import seaborn as sns
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.fpm import FPGrowth
from spark_config import get_spark_session

SILVER_PATH = "data/silver/events_parquet"
GOLD_DIR = "data/gold"
FIG_DIR = "report/figures"


def assign_rfm_labels(pdf_rfm):
    df = pdf_rfm.copy()
    labels = {}
    vip_idx = df["avg_monetary_usd"].idxmax()
    labels[vip_idx] = "VIP / Trung thành"
    rem = df.drop(index=[vip_idx])
    low_idx = rem["avg_monetary_usd"].idxmin()
    labels[low_idx] = "Phổ thông / Chi tiêu thấp"
    rem2 = rem.drop(index=[low_idx])
    risk_idx = rem2["avg_recency_days"].idxmax()
    labels[risk_idx] = "Nguy cơ rời bỏ"
    for idx in rem2.index:
        if idx not in labels:
            labels[idx] = "Khách mới tiềm năng"
    df["segment"] = df.index.map(labels)
    return df


def main():
    t0 = time.time()
    os.makedirs(GOLD_DIR, exist_ok=True)
    os.makedirs(FIG_DIR, exist_ok=True)

    spark = get_spark_session("02_EDA_Funnel_RFM_2Months")
    df = spark.read.parquet(SILVER_PATH)

    print("\n[1/3] Tinh KPI tong & Pheu chuyen doi tren tron bo 2 thang (109.95M dong)...")
    kpi_row = df.agg(
        F.count("*").alias("total_events"),
        F.countDistinct("user_id").alias("total_users"),
        F.countDistinct("product_id").alias("total_products"),
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_views"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("total_purchases"),
        F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
    ).collect()[0]

    funnel_cat = (
        df.groupBy("cat_l1")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("revenue_usd"),
        )
        .withColumn("view_to_purchase_pct", F.round(F.col("purchases") / F.col("views") * 100, 3))
        .orderBy(F.desc("revenue_usd"))
    )
    pdf_cat = funnel_cat.toPandas()
    pdf_cat.to_csv(f"{GOLD_DIR}/funnel_by_category.csv", index=False)

    hourly = (
        df.groupBy("event_hour")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("revenue_usd"),
        )
        .orderBy("event_hour")
    )
    pdf_hourly = hourly.toPandas()
    pdf_hourly.to_csv(f"{GOLD_DIR}/hourly_trend.csv", index=False)

    top_brands = (
        df.filter(F.col("brand") != "unknown")
        .groupBy("brand")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("revenue_usd"),
        )
        .withColumn("conversion_pct", F.round(F.col("purchases") / F.col("views") * 100, 3))
        .orderBy(F.desc("revenue_usd")).limit(15)
    )
    top_brands.toPandas().to_csv(f"{GOLD_DIR}/top_brands.csv", index=False)

    print("\n[2/3] Chay RFM + K-Means (k=4, moc 2019-12-01) tren toan bo khach mua hang 2 thang...")
    df_purchase = df.filter((F.col("event_type") == "purchase") & (F.col("price") > 0))
    rfm = (
        df_purchase.groupBy("user_id")
        .agg(
            F.datediff(F.lit("2019-12-01").cast("date"), F.max("event_date")).alias("recency"),
            F.countDistinct("session_id").alias("frequency"),
            F.round(F.sum("price"), 2).alias("monetary"),
        )
        .withColumn("log_f", F.log1p(F.col("frequency")))
        .withColumn("log_m", F.log1p(F.col("monetary")))
    )
    vec = VectorAssembler(inputCols=["recency", "log_f", "log_m"], outputCol="raw_features").transform(rfm)
    scaled = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True).fit(vec).transform(vec).cache()

    km_model = KMeans(k=4, seed=42, featuresCol="features", predictionCol="cluster").fit(scaled)
    clustered = km_model.transform(scaled)
    silhouette = round(float(ClusteringEvaluator(featuresCol="features", predictionCol="cluster", metricName="silhouette").evaluate(clustered)), 4)

    clustered.select("user_id", "recency", "frequency", "monetary", "cluster").write.mode("overwrite").parquet(f"{GOLD_DIR}/user_rfm_parquet")

    rfm_summary = (
        clustered.groupBy("cluster")
        .agg(
            F.count("*").alias("num_users"),
            F.round(F.avg("recency"), 2).alias("avg_recency_days"),
            F.round(F.avg("frequency"), 2).alias("avg_frequency"),
            F.round(F.avg("monetary"), 2).alias("avg_monetary_usd"),
            F.round(F.sum("monetary"), 2).alias("total_revenue_usd"),
        )
        .orderBy(F.desc("avg_monetary_usd"))
    )
    pdf_rfm = assign_rfm_labels(rfm_summary.toPandas())
    pdf_rfm.to_csv(f"{GOLD_DIR}/rfm_clusters_summary.csv", index=False)
    scaled.unpersist()

    print(f"Silhouette Score (2 thang, k=4): {silhouette}")
    print(f"Tong khach hang trong RFM: {int(pdf_rfm['num_users'].sum()):,} | Tong doanh thu: ${pdf_rfm['total_revenue_usd'].sum():,.2f}")
    print(pdf_rfm.to_string(index=False))

    with open(f"{GOLD_DIR}/overview_kpi.json", "w", encoding="utf-8") as f:
        json.dump({
            "total_events": int(kpi_row["total_events"]),
            "total_users": int(kpi_row["total_users"]),
            "total_products": int(kpi_row["total_products"]),
            "total_purchases": int(kpi_row["total_purchases"]),
            "total_revenue": float(kpi_row["total_revenue"]),
            "conversion_rate": round((int(kpi_row["total_purchases"]) / int(kpi_row["total_views"])) * 100, 2),
            "rfm_buyers": int(pdf_rfm["num_users"].sum()),
            "silhouette": silhouette,
        }, f, indent=2)

    print("\n[3/3] Chay FP-Growth tren toan bo gio hang 2 thang & ve lai 3 bieu do 300 DPI...")
    baskets = df_purchase.filter(F.col("cat_l2") != "unknown").groupBy("session_id").agg(F.collect_set("cat_l2").alias("items")).filter(F.size("items") >= 2)
    print(f"So phien mua hang >= 2 danh muc (2 thang): {baskets.count():,}")
    rules = (
        FPGrowth(itemsCol="items", minSupport=0.002, minConfidence=0.05).fit(baskets).associationRules
        .filter(F.col("lift") > 1.0)
        .withColumn("antecedent", F.concat_ws(", ", "antecedent"))
        .withColumn("consequent", F.concat_ws(", ", "consequent"))
        .withColumn("confidence", F.round("confidence", 4))
        .withColumn("lift", F.round("lift", 4))
        .withColumn("support", F.round("support", 4))
        .orderBy(F.desc("lift"), F.desc("confidence"))
    )
    rules.limit(30).toPandas().to_csv(f"{GOLD_DIR}/fpgrowth_rules.csv", index=False)

    sns.set_theme(style="whitegrid")
    top10 = pdf_cat[pdf_cat["cat_l1"] != "unknown"].head(10).sort_values("revenue_usd")
    fig, ax = plt.subplots(figsize=(9, 5))
    ax.barh(top10["cat_l1"], top10["revenue_usd"] / 1e6, color="#1d4ed8")
    ax.set_xlabel("Doanh thu (Triệu USD)")
    ax.set_title("Top 10 ngành hàng cấp 1 theo doanh thu (Tháng 10–11/2019)")
    plt.tight_layout(); plt.savefig(f"{FIG_DIR}/fig3_1_revenue_by_category.png", dpi=300); plt.close()

    fig, ax1 = plt.subplots(figsize=(9, 4.5))
    ax1.plot(pdf_hourly["event_hour"], pdf_hourly["views"] / 1e6, marker="o", color="#1d4ed8")
    ax1.set_xlabel("Khung giờ (UTC)"); ax1.set_ylabel("Lượt xem (Triệu)", color="#1d4ed8"); ax1.set_xticks(range(0, 24, 2))
    ax2 = ax1.twinx()
    ax2.plot(pdf_hourly["event_hour"], pdf_hourly["purchases"] / 1e3, marker="s", color="#dc2626")
    ax2.set_ylabel("Lượt mua (Nghìn)", color="#dc2626")
    plt.title("Xu hướng lượt xem và lượt mua theo khung giờ (Tháng 10–11/2019)")
    plt.tight_layout(); plt.savefig(f"{FIG_DIR}/fig3_2_hourly_behavior.png", dpi=300); plt.close()

    fig, ax1 = plt.subplots(figsize=(8.5, 4.5))
    ax1.bar(pdf_rfm["segment"], pdf_rfm["num_users"] / 1e3, color="#60a5fa", alpha=0.88)
    ax1.set_ylabel("Số khách hàng (Nghìn)", color="#1d4ed8"); plt.xticks(rotation=12, ha="right")
    ax2 = ax1.twinx()
    ax2.plot(pdf_rfm["segment"], pdf_rfm["avg_monetary_usd"], color="#d97706", marker="D", linewidth=2)
    ax2.set_ylabel("Chi tiêu trung bình (USD)", color="#d97706")
    plt.title(f"Phân khúc khách hàng RFM - K-Means 2 tháng (Silhouette = {silhouette:.4f})")
    plt.tight_layout(); plt.savefig(f"{FIG_DIR}/fig3_3_rfm_clusters.png", dpi=300); plt.close()

    print(f"\nHoan tat dong bo 2 thang trong {time.time() - t0:.1f} giay.")
    spark.stop()


if __name__ == "__main__":
    main()
