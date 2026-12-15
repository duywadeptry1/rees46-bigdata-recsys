import json, math
import duckdb, pandas as pd
from fastapi import APIRouter, Query
from app.config import GOLD
from app.db import query_duckdb, safe_csv, load_json

router = APIRouter()

@router.get("/api/rfm-basket")
def api_rfm_basket():
    kpi = json.loads((GOLD / "overview_kpi.json").read_text(encoding="utf-8"))
    return {"rfm": safe_csv("rfm_clusters_summary.csv"), "rules": safe_csv("fpgrowth_rules.csv"), "silhouette": kpi.get("silhouette")}


