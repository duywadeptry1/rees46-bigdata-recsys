import os
import time
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.recommendation import ALS
from spark_config import get_spark_session

SILVER_PATH = "data/silver/events_parquet"
GOLD_DIR = "data/gold"
FIG_DIR = "report/figures"
SPLIT_DATE = "2019-10-25"
TOP_K = 10


def evaluate_recs(recs_df, gt_df, gt_counts_df, n_train_items: int, model_name: str) -> dict:
    """
    Tính Precision@K, Recall@K, HitRate@K, NDCG@K và Catalog Coverage bằng Spark SQL thuần.
    recs_df phải có các cột: user_id, product_id, rank (1..K)
    """
    scored = (
        recs_df
        .join(gt_df.withColumn("hit", F.lit(1.0)), on=["user_id", "product_id"], how="left")
        .withColumn("hit", F.coalesce(F.col("hit"), F.lit(0.0)))
        .withColumn("dcg_term", F.col("hit") / F.log2(F.col("rank").cast("double") + F.lit(1.0)))
        .groupBy("user_id")
        .agg(
            F.sum("hit").alias("hits"),
            F.sum("dcg_term").alias("dcg"),
        )
        .join(gt_counts_df, on="user_id", how="inner")
        .withColumn(
            "idcg",
            F.expr("aggregate(sequence(1, least(n_gt, 10)), cast(0.0 as double), (acc, x) -> acc + 1.0 / log2(cast(x + 1 as double)))")
        )
        .withColumn("precision_k", F.col("hits") / F.lit(float(TOP_K)))
        .withColumn("recall_k", F.col("hits") / F.col("n_gt"))
        .withColumn("hitrate_k", F.when(F.col("hits") > 0, F.lit(1.0)).otherwise(F.lit(0.0)))
        .withColumn("ndcg_k", F.when(F.col("idcg") > 0, F.col("dcg") / F.col("idcg")).otherwise(F.lit(0.0)))
    )

    metrics = scored.agg(
        F.avg("precision_k").alias("precision_at_10"),
        F.avg("recall_k").alias("recall_at_10"),
        F.avg("hitrate_k").alias("hitrate_at_10"),
        F.avg("ndcg_k").alias("ndcg_at_10"),
    ).collect()[0]

    n_rec_items = recs_df.select("product_id").distinct().count()
    coverage_pct = (n_rec_items / n_train_items) * 100.0 if n_train_items > 0 else 0.0

    return {
        "model": model_name,
        "precision_at_10": round(float(metrics["precision_at_10"]), 5),
        "recall_at_10": round(float(metrics["recall_at_10"]), 5),
        "hitrate_at_10": round(float(metrics["hitrate_at_10"]), 5),
        "ndcg_at_10": round(float(metrics["ndcg_at_10"]), 5),
        "coverage_pct": round(coverage_pct, 3),
    }


def main():
    t0 = time.time()
    os.makedirs(GOLD_DIR, exist_ok=True)
    os.makedirs(FIG_DIR, exist_ok=True)

    spark = get_spark_session("03_Train_Evaluate_RecSys")
    df = spark.read.parquet(SILVER_PATH)

    # ==========================================================
    # 1. CHIA TẬP THEO THỜI GIAN (TIME-BASED SPLIT) & TẠO CATALOG
    # ==========================================================
    print(f"\n[1/5] Chia tập Train (< {SPLIT_DATE}) và Test (>= {SPLIT_DATE})...")

    df_train_raw = df.filter(F.col("event_date") < F.lit(SPLIT_DATE).cast("date"))
    df_test_raw = df.filter(F.col("event_date") >= F.lit(SPLIT_DATE).cast("date"))

    # Lưu danh mục sản phẩm (Product Catalog) phục vụ Hybrid & Web App
    catalog = (
        df.groupBy("product_id")
        .agg(
            F.first("cat_l1").alias("cat_l1"),
            F.first("cat_l2").alias("cat_l2"),
            F.first("brand").alias("brand"),
            F.round(F.avg("price"), 2).alias("avg_price"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("total_views"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("total_purchases"),
        )
    )
    catalog.write.mode("overwrite").parquet(f"{GOLD_DIR}/product_catalog.parquet")
    catalog_light = spark.read.parquet(f"{GOLD_DIR}/product_catalog.parquet").select("product_id", "cat_l1").cache()

    # Tạo điểm tương tác Implicit Feedback trên tập Train
    train_interactions = (
        df_train_raw
        .withColumn(
            "weight",
            F.when(F.col("event_type") == "purchase", F.lit(5.0))
             .when(F.col("event_type") == "cart", F.lit(3.0))
             .otherwise(F.lit(1.0))
        )
        .groupBy("user_id", "product_id")
        .agg(F.log1p(F.sum("weight")).cast("float").alias("rating"))
    )

    # Lọc nhẹ để giảm thưa và tránh nhiễu (item >= 5 users, user >= 3 items)
    active_items = train_interactions.groupBy("product_id").count().filter(F.col("count") >= 5).select("product_id")
    active_users = train_interactions.groupBy("user_id").count().filter(F.col("count") >= 3).select("user_id")

    train_filtered = (
        train_interactions
        .join(active_items, on="product_id", how="inner")
        .join(active_users, on="user_id", how="inner")
        .cache()
    )

    n_train_rows = train_filtered.count()
    n_train_users = train_filtered.select("user_id").distinct().count()
    n_train_items = train_filtered.select("product_id").distinct().count()
    print(f"Tập Train sau lọc: {n_train_rows:,} tương tác | {n_train_users:,} users | {n_train_items:,} products")

    # Nhãn thật (Ground Truth) trên tập Test: các sản phẩm user thực sự thêm giỏ hoặc mua
    gt_df = (
        df_test_raw
        .filter(F.col("event_type").isin("cart", "purchase"))
        .select("user_id", "product_id")
        .distinct()
        .join(active_users, on="user_id", how="inner")
        .join(active_items, on="product_id", how="inner")
        .cache()
    )

    gt_counts_df = gt_df.groupBy("user_id").agg(F.count("*").alias("n_gt")).cache()
    eval_users = gt_counts_df.select("user_id").cache()
    n_eval_users = eval_users.count()
    print(f"Số người dùng Warm-Start có cart/purchase ở 7 ngày Test: {n_eval_users:,}")

    # ==========================================================
    # 2. MÔ HÌNH 1: POPULARITY BASELINE (TOÀN SÀN + THEO NGÀNH HÀNG)
    # ==========================================================
    print("\n[2/5] Xây dựng Mô hình 1: Popularity Baseline...")

    pop_items = (
        train_filtered.groupBy("product_id")
        .agg(F.sum("rating").alias("pop_score"))
        .orderBy(F.desc("pop_score"))
    )

    top10_global = (
        pop_items.limit(TOP_K)
        .withColumn("rank", F.row_number().over(Window.orderBy(F.desc("pop_score"))))
        .select("product_id", "rank")
    )

    # Lưu Top-20 sản phẩm phổ biến phục vụ Cold-Start cho Web App
    pop_items.limit(20).join(
        spark.read.parquet(f"{GOLD_DIR}/product_catalog.parquet"), on="product_id", how="left"
    ).orderBy(F.desc("pop_score")).toPandas().to_csv(f"{GOLD_DIR}/top_popular_products.csv", index=False)

    recs_pop = eval_users.crossJoin(F.broadcast(top10_global))
    res_pop = evaluate_recs(recs_pop, gt_df, gt_counts_df, n_train_items, "Popularity Baseline")
    print("Kết quả Popularity:", res_pop)

    # ==========================================================
    # 3. MÔ HÌNH 2: SPARK MLLIB ALS (IMPLICIT COLLABORATIVE FILTERING)
    # ==========================================================
    print("\n[3/5] Đang huấn luyện Mô hình 2: Spark MLlib ALS (rank=32, maxIter=10)...")
    t_als = time.time()

    als = ALS(
        userCol="user_id",
        itemCol="product_id",
        ratingCol="rating",
        implicitPrefs=True,
        rank=32,
        maxIter=10,
        regParam=0.1,
        alpha=10.0,
        coldStartStrategy="drop",
        nonnegative=True,
        seed=42,
    )
    als_model = als.fit(train_filtered)
    print(f"Huấn luyện ALS xong trong {time.time() - t_als:.1f} giây.")

    # Sinh Top-30 ứng viên cho tập eval_users (dùng chung cho cả ALS Top-10 và Hybrid Re-ranking)
    als_top30 = (
        als_model.recommendForUserSubset(eval_users, 30)
        .select("user_id", F.posexplode("recommendations").alias("pos", "rec"))
        .select(
            "user_id",
            F.col("rec.product_id").alias("product_id"),
            F.col("rec.rating").cast("double").alias("als_score"),
            (F.col("pos") + 1).alias("rank"),
        )
        .cache()
    )

    recs_als = als_top30.filter(F.col("rank") <= TOP_K).select("user_id", "product_id", "rank")
    res_als = evaluate_recs(recs_als, gt_df, gt_counts_df, n_train_items, "Spark ALS (Implicit)")
    print("Kết quả Spark ALS:", res_als)

    # ==========================================================
    # 4. MÔ HÌNH 3: HYBRID (ALS + CATEGORY AFFINITY RE-RANKING)
    # ==========================================================
    print("\n[4/5] Đang chạy Mô hình 3: Hybrid (ALS + Category Affinity Re-ranking)...")

    # Tìm ngành hàng cấp 1 ưa thích nhất của từng user trong tập Train
    user_cat_pref = (
        train_filtered.join(F.broadcast(catalog_light), on="product_id", how="left")
        .filter(F.col("cat_l1") != "unknown")
        .groupBy("user_id", "cat_l1")
        .agg(F.sum("rating").alias("cat_score"))
    )
    w_cat = Window.partitionBy("user_id").orderBy(F.desc("cat_score"))
    user_top_cat = (
        user_cat_pref
        .withColumn("rn", F.row_number().over(w_cat))
        .filter(F.col("rn") == 1)
        .select("user_id", F.col("cat_l1").alias("fav_cat_l1"))
    )

    # Kết hợp điểm ALS chuẩn hóa + thưởng +0.25 nếu sản phẩm thuộc ngành hàng ưa thích của user
    w_user_max = Window.partitionBy("user_id")
    w_hybrid = Window.partitionBy("user_id").orderBy(F.desc("hybrid_score"))

    recs_hybrid = (
        als_top30
        .join(F.broadcast(catalog_light), on="product_id", how="left")
        .join(user_top_cat, on="user_id", how="left")
        .withColumn("max_als", F.max("als_score").over(w_user_max))
        .withColumn("norm_als", F.when(F.col("max_als") > 0, F.col("als_score") / F.col("max_als")).otherwise(0.0))
        .withColumn(
            "cat_bonus",
            F.when(F.col("cat_l1") == F.col("fav_cat_l1"), F.lit(0.25)).otherwise(F.lit(0.0))
        )
        .withColumn("hybrid_score", F.col("norm_als") + F.col("cat_bonus"))
        .withColumn("rank", F.row_number().over(w_hybrid))
        .filter(F.col("rank") <= TOP_K)
        .select("user_id", "product_id", "rank", F.round("hybrid_score", 4).alias("hybrid_score"))
        .cache()
    )

    res_hybrid = evaluate_recs(
        recs_hybrid.select("user_id", "product_id", "rank"),
        gt_df, gt_counts_df, n_train_items, "Hybrid (ALS + Category)"
    )
    print("Kết quả Hybrid:", res_hybrid)

    # Lưu kết quả gợi ý của Hybrid ra tầng Gold để phục vụ Web App Demo (Bước 5)
    recs_hybrid.write.mode("overwrite").parquet(f"{GOLD_DIR}/user_recommendations.parquet")

    # ==========================================================
    # 5. LƯU BẢNG SO SÁNH & VẼ BIỂU ĐỒ BÁO CÁO
    # ==========================================================
    print("\n[5/5] Tổng hợp kết quả & vẽ biểu đồ so sánh...")
    pdf_eval = pd.DataFrame([res_pop, res_als, res_hybrid])
    pdf_eval.to_csv(f"{GOLD_DIR}/recsys_evaluation.csv", index=False)

    print("\n=== BẢNG SO SÁNH HIỆU NĂNG HỆ THỐNG GỢI Ý (K=10) ===")
    print(pdf_eval.to_string(index=False))

    # Vẽ biểu đồ so sánh HitRate@10, Recall@10, NDCG@10
    metrics_plot = pdf_eval.set_index("model")[["hitrate_at_10", "recall_at_10", "ndcg_at_10"]] * 100
    ax = metrics_plot.plot(kind="bar", figsize=(9, 5), color=["#2563EB", "#10B981", "#F59E0B"])
    ax.set_ylabel("Giá trị chỉ số (%)")
    ax.set_xlabel("")
    ax.set_title("So sánh hiệu năng 3 mô hình gợi ý trên tập Test 7 ngày cuối (K = 10)")
    ax.legend(["HitRate@10 (%)", "Recall@10 (%)", "NDCG@10 (%)"])
    plt.xticks(rotation=12, ha="right")
    for container in ax.containers:
        ax.bar_label(container, fmt="%.2f%%", fontsize=8, padding=2)
    plt.tight_layout()
    plt.savefig(f"{FIG_DIR}/fig4_1_recsys_comparison.png", dpi=300)
    plt.close()

    print(f"\nHoàn tất Bước 4 trong {time.time() - t0:.1f} giây.")
    print(f"Đã lưu bảng đánh giá tại: {GOLD_DIR}/recsys_evaluation.csv")
    print(f"Đã lưu gợi ý cá nhân hóa tại: {GOLD_DIR}/user_recommendations.parquet")
    print(f"Đã lưu biểu đồ tại: {FIG_DIR}/fig4_1_recsys_comparison.png")

    spark.stop()


if __name__ == "__main__":
    main()
