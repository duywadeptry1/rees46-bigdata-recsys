import duckdb
from fastapi import APIRouter, Query
from app.config import GOLD
from app.db import safe_csv

router = APIRouter()


def _has_rfm_parquet() -> bool:
    d = GOLD / "user_rfm_parquet"
    return d.exists() and any(d.glob("*.parquet"))


@router.get("/api/recsys/meta")
def api_recsys_meta():
    with duckdb.connect(":memory:") as db:
        if _has_rfm_parquet():
            users = db.execute(f"""
                SELECT DISTINCT r.user_id
                FROM read_parquet('{GOLD}/user_recommendations.parquet/*.parquet') r
                INNER JOIN read_parquet('{GOLD}/user_rfm_parquet/*.parquet') f ON r.user_id = f.user_id
                ORDER BY f.monetary DESC LIMIT 30
            """).df()["user_id"].tolist()
        else:
            users = db.execute(f"""
                SELECT user_id
                FROM read_parquet('{GOLD}/user_recommendations.parquet/*.parquet')
                GROUP BY user_id
                ORDER BY MAX(hybrid_score) DESC
                LIMIT 30
            """).df()["user_id"].tolist()
        cats = db.execute(f"""
            SELECT DISTINCT cat_l1 FROM read_parquet('{GOLD}/product_catalog.parquet/*.parquet')
            WHERE cat_l1 != 'unknown' ORDER BY cat_l1
        """).df()["cat_l1"].tolist()
    return {"evaluation": safe_csv("recsys_evaluation.csv"), "sample_users": users, "categories": ["all"] + cats}


@router.get("/api/recsys/recommend")
def api_recommend(user_id: int = Query(...), category: str = Query("all")):
    with duckdb.connect(":memory:") as db:
        rfm = None
        if _has_rfm_parquet():
            rfm_df = db.execute(f"""
                SELECT recency, frequency, monetary, cluster
                FROM read_parquet('{GOLD}/user_rfm_parquet/*.parquet') WHERE user_id = ?
            """, [user_id]).df()
            rfm = rfm_df.iloc[0].to_dict() if len(rfm_df) > 0 else None

        if category != "all":
            recs = db.execute(f"""
                SELECT ROW_NUMBER() OVER (ORDER BY r.rank ASC) AS rank,
                       r.product_id, c.cat_l1, c.cat_l2, c.brand, c.avg_price, r.hybrid_score AS score, c.total_purchases
                FROM read_parquet('{GOLD}/user_recommendations.parquet/*.parquet') r
                INNER JOIN read_parquet('{GOLD}/product_catalog.parquet/*.parquet') c ON r.product_id = c.product_id
                WHERE r.user_id = ? AND c.cat_l1 = ?
                ORDER BY r.rank ASC LIMIT 10
            """, [user_id, category]).df()
        else:
            recs = db.execute(f"""
                SELECT r.rank, r.product_id, c.cat_l1, c.cat_l2, c.brand, c.avg_price, r.hybrid_score AS score, c.total_purchases
                FROM read_parquet('{GOLD}/user_recommendations.parquet/*.parquet') r
                LEFT JOIN read_parquet('{GOLD}/product_catalog.parquet/*.parquet') c ON r.product_id = c.product_id
                WHERE r.user_id = ? ORDER BY r.rank ASC
            """, [user_id]).df()

        if len(recs) > 0:
            return {"mode": "warm", "user_id": user_id, "category": category, "rfm": rfm, "items": recs.to_dict(orient="records")}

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
        is_warm = db.execute(f"""
            SELECT 1 FROM read_parquet('{GOLD}/user_recommendations.parquet/*.parquet')
            WHERE user_id = ? LIMIT 1
        """, [user_id]).fetchone() is not None
    mode = "warm_fallback" if (is_warm and category != "all") else "cold"
    return {"mode": mode, "user_id": user_id, "rfm": rfm, "category": category, "items": fb.to_dict(orient="records")}
