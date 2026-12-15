import json, math
import duckdb, pandas as pd
from fastapi import APIRouter, Query
from app.config import GOLD
from app.db import query_duckdb, safe_csv, load_json

router = APIRouter()

@router.get("/api/multisource")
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
