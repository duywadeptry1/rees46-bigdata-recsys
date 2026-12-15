import json
from pathlib import Path
import duckdb
import pandas as pd
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse

app = FastAPI(title="REES46 E-commerce Analytics")
GOLD = Path("data/gold")
STATIC = Path("app/static")


def safe_csv(name: str):
    df = pd.read_csv(GOLD / name)
    return df.astype(object).where(pd.notnull(df), None).to_dict(orient="records")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/overview")
def api_overview():
    df_cat = pd.read_csv(GOLD / "funnel_by_category.csv")
    kpi = json.loads((GOLD / "overview_kpi.json").read_text(encoding="utf-8"))
    return {
        "kpi": kpi,
        "categories": df_cat.assign(cat_l1=df_cat["cat_l1"].replace({
            "electronics": "Điện tử", "unknown": "Chưa phân loại", "appliances": "Gia dụng",
            "computers": "Máy tính", "furniture": "Nội thất", "auto": "Ô tô & Phụ kiện",
            "construction": "Xây dựng", "apparel": "Thời trang", "kids": "Mẹ & Bé",
            "sport": "Thể thao", "accessories": "Phụ kiện"
        })).head(10).to_dict(orient="records"),
        "hourly": safe_csv("hourly_trend.csv"),
        "brands": safe_csv("top_brands.csv"),
    }


@app.get("/api/rfm-basket")
def api_rfm_basket():
    kpi = json.loads((GOLD / "overview_kpi.json").read_text(encoding="utf-8"))
    return {"rfm": safe_csv("rfm_clusters_summary.csv"), "rules": safe_csv("fpgrowth_rules.csv"), "silhouette": kpi.get("silhouette")}


@app.get("/api/recsys/meta")
def api_recsys_meta():
    with duckdb.connect(":memory:") as db:
        users = db.execute(f"""
            SELECT DISTINCT r.user_id
            FROM read_parquet('{GOLD}/user_recommendations.parquet/*.parquet') r
            INNER JOIN read_parquet('{GOLD}/user_rfm_parquet/*.parquet') f ON r.user_id = f.user_id
            ORDER BY f.monetary DESC LIMIT 30
        """).df()["user_id"].tolist()
        cats = db.execute(f"""
            SELECT DISTINCT cat_l1 FROM read_parquet('{GOLD}/product_catalog.parquet/*.parquet')
            WHERE cat_l1 != 'unknown' ORDER BY cat_l1
        """).df()["cat_l1"].tolist()
    return {"evaluation": safe_csv("recsys_evaluation.csv"), "sample_users": users, "categories": ["all"] + cats}


@app.get("/api/recsys/recommend")
def api_recommend(user_id: int = Query(...), category: str = Query("all")):
    with duckdb.connect(":memory:") as db:
        rfm_df = db.execute(f"""
            SELECT recency, frequency, monetary, cluster
            FROM read_parquet('{GOLD}/user_rfm_parquet/*.parquet') WHERE user_id = ?
        """, [user_id]).df()
        rfm = rfm_df.iloc[0].to_dict() if len(rfm_df) > 0 else None

        recs = db.execute(f"""
            SELECT r.rank, r.product_id, c.cat_l1, c.cat_l2, c.brand, c.avg_price, r.hybrid_score AS score, c.total_purchases
            FROM read_parquet('{GOLD}/user_recommendations.parquet/*.parquet') r
            LEFT JOIN read_parquet('{GOLD}/product_catalog.parquet/*.parquet') c ON r.product_id = c.product_id
            WHERE r.user_id = ? ORDER BY r.rank ASC
        """, [user_id]).df()

        if len(recs) > 0:
            return {"mode": "warm", "user_id": user_id, "rfm": rfm, "items": recs.to_dict(orient="records")}

        if category != "all":
            fb = db.execute(f"""
                SELECT ROW_NUMBER() OVER (ORDER BY total_purchases DESC, total_views DESC) AS rank,
                       product_id, cat_l1, cat_l2, brand, avg_price, total_purchases AS score, total_purchases
                FROM read_parquet('{GOLD}/product_catalog.parquet/*.parquet')
                WHERE cat_l1 = ? ORDER BY total_purchases DESC, total_views DESC LIMIT 10
            """, [category]).df()
        else:
            fb = db.execute(f"""
                SELECT ROW_NUMBER() OVER (ORDER BY total_purchases DESC, total_views DESC) AS rank,
                       product_id, cat_l1, cat_l2, brand, avg_price, total_purchases AS score, total_purchases
                FROM read_parquet('{GOLD}/product_catalog.parquet/*.parquet')
                ORDER BY total_purchases DESC, total_views DESC LIMIT 10
            """).df()
    return {"mode": "cold", "user_id": user_id, "rfm": rfm, "category": category, "items": fb.to_dict(orient="records")}


@app.get("/api/multisource")
def api_multisource():
    df_daily = pd.read_csv(GOLD / "daily_multisource_fx.csv")
    df_daily = df_daily.astype(object).where(pd.notnull(df_daily), None)
    df_holidays = df_daily[df_daily["holiday_event"] != "Normal Day"].copy()
    with duckdb.connect(":memory:") as db:
        rr_funnel = safe_csv("retailrocket_funnel.csv")

    manifest = [
        {"id": 1, "source": "REES46 Clickstream (10–11/2019)", "format": "CSV -> Parquet", "records": "109,950,731", "role": "Hành vi duyệt web, Phễu, RFM, FP-Growth, ALS/Hybrid"},
        {"id": 2, "source": "Olist Brazilian E-Commerce", "format": "9 bảng CSV -> Parquet", "records": "110,197 đơn giao", "role": "Đánh giá 1–5 sao, Thanh toán, Thời gian giao hàng"},
        {"id": 3, "source": "Retailrocket Ecommerce", "format": "CSV -> Parquet", "records": "2,756,101 sự kiện", "role": "Đối chiếu phễu chuyển đổi Clickstream (0.843%)"},
        {"id": 4, "source": "UCI Online Retail II (UK)", "format": "CSV -> Parquet", "records": "1,067,371 dòng", "role": "Bán lẻ xuyên biên giới 43 quốc gia & Tỷ lệ hủy đơn"},
        {"id": 5, "source": "ECB / Frankfurter FX API", "format": "JSON REST API", "records": "61 ngày tỷ giá", "role": "Quy đổi doanh thu đa tiền tệ USD -> EUR, GBP"},
        {"id": 6, "source": "World Bank Open Data API", "format": "JSON REST API", "records": "5 quốc gia (2022)", "role": "Vĩ mô kinh tế số (Internet %, GDP/người, có VN)"},
        {"id": 7, "source": "Shopping Calendar Events", "format": "JSON -> Parquet", "records": "8 mốc sự kiện", "role": "Gắn nhãn 10.10, 11.11, Pre-Black Friday, Black Friday"},
    ]

    return {
        "manifest": manifest,
        "daily": df_daily.to_dict(orient="records"),
        "holidays": df_holidays.to_dict(orient="records"),
        "payments": safe_csv("olist_payment_summary.csv"),
        "delivery": safe_csv("olist_delivery_review.csv"),
        "cross": safe_csv("cross_platform_comparison.csv"),
        "rr_funnel": rr_funnel,
        "uci_countries": safe_csv("uci_country_revenue.csv"),
        "worldbank": safe_csv("worldbank_macro.csv"),
    }
