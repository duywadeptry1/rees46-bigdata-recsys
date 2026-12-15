import json, math
import duckdb, pandas as pd
from app.config import GOLD

def query_duckdb(sql: str) -> list[dict]:
    with duckdb.connect(":memory:") as db:
        df = db.execute(sql).df()
    return df.where(pd.notnull(df), None).to_dict(orient="records")

def safe_csv(name: str) -> list[dict]:
    rows = pd.read_csv(GOLD / name).to_dict(orient="records")
    for r in rows:
        for k, v in r.items():
            if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                r[k] = None
    return rows

def load_json(name: str) -> dict:
    return json.loads((GOLD / name).read_text(encoding="utf-8"))
