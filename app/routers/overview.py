import json, math
import duckdb, pandas as pd
from fastapi import APIRouter, Query
from app.config import GOLD
from app.db import query_duckdb, safe_csv, load_json

router = APIRouter()

@router.get("/api/overview")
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


