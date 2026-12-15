import glob
import json
import os
import time
import urllib.request
import pandas as pd
from pyspark.sql import functions as F
from spark_config import get_spark_session

GOLD_DIR = "data/gold"


def fetch_worldbank_macro():
    print("\n[1/3] Goi World Bank Open Data API (Internet % & GDP/nguoi: BRA, KAZ, GBR, USA, VNM)...")
    os.makedirs("data/silver/external_worldbank_parquet", exist_ok=True)
    indicators = {"internet_pct": "IT.NET.USER.ZS", "gdp_per_capita_usd": "NY.GDP.PCAP.CD"}
    rows = {}
    for col_name, ind in indicators.items():
        url = f"https://api.worldbank.org/v2/country/BRA;KAZ;GBR;USA;VNM/indicator/{ind}?format=json&date=2019:2022&per_page=100"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8"))[1]
            for r in data:
                if r.get("value") is not None:
                    key = (r["countryiso3code"], r["country"]["value"], int(r["date"]))
                    rows.setdefault(key, {"iso3": key[0], "country": key[1], "year": key[2]})
                    rows[key][col_name] = round(float(r["value"]), 2)
        except Exception as e:
            print(f"Canh bao World Bank API ({ind}): {e}")

    df_wb = pd.DataFrame(list(rows.values()))
    if len(df_wb) > 0:
        df_wb = df_wb.sort_values(["iso3", "year"]).groupby("iso3", as_index=False).last()
        df_wb.to_parquet("data/silver/external_worldbank_parquet/macro.parquet", index=False)
        df_wb.to_csv(f"{GOLD_DIR}/worldbank_macro.csv", index=False)
        print(df_wb.to_string(index=False))


def process_retailrocket(spark):
    print("\n[2/3] Xu ly Retailrocket Clickstream -> Silver Parquet & Pheu chuyen doi...")
    df_rr = spark.read.csv("data/bronze/retailrocket/events.csv", header=True, inferSchema=True)
    df_rr.write.mode("overwrite").parquet("data/silver/retailrocket_events_parquet")

    counts = {r["event"]: int(r["count"]) for r in df_rr.groupBy("event").count().collect()}
    views, carts, tx = counts.get("view", 0), counts.get("addtocart", 0), counts.get("transaction", 0)
    n_users = df_rr.select("visitorid").distinct().count()
    n_items = df_rr.select("itemid").distinct().count()
    total = views + carts + tx
    conv = round((tx / views) * 100, 3) if views > 0 else 0.0
    print(f"Retailrocket: {total:,} su kien | {n_users:,} users | {n_items:,} items | View->Tx: {conv}%")
    return {"total": total, "tx": tx, "users": n_users, "items": n_items, "conv": conv}


def process_uci_retail(spark):
    print("\n[3/3] Xu ly UCI Online Retail II (UK & 43 quoc gia) -> Silver Parquet...")
    df_uci = spark.read.csv(glob.glob("data/bronze/uci_retail/*.csv")[0], header=True, inferSchema=True)
    df_clean = (
        df_uci
        .withColumn("is_cancelled", F.col("Invoice").cast("string").startswith("C"))
        .withColumn("line_total_gbp", F.col("Quantity").cast("double") * F.col("Price").cast("double"))
    )
    df_clean.write.mode("overwrite").parquet("data/silver/uci_retail_parquet")

    total_rows = df_clean.count()
    cancel_rate = round((df_clean.filter(F.col("is_cancelled")).count() / total_rows) * 100, 2)
    valid = df_clean.filter((~F.col("is_cancelled")) & (F.col("Quantity") > 0) & (F.col("Price") > 0))
    valid.groupBy("Country").agg(
        F.countDistinct("Invoice").alias("num_invoices"),
        F.round(F.sum("line_total_gbp"), 2).alias("revenue_gbp"),
    ).orderBy(F.desc("revenue_gbp")).limit(12).toPandas().to_csv(f"{GOLD_DIR}/uci_country_revenue.csv", index=False)

    n_countries = valid.select("Country").distinct().count()
    n_invoices = valid.select("Invoice").distinct().count()
    total_rev_gbp = valid.agg(F.sum("line_total_gbp")).collect()[0][0]
    print(f"UCI Online Retail II: {total_rows:,} dong | {n_invoices:,} hoa don | {n_countries} quoc gia | Huy don: {cancel_rate}% | Doanh thu: £{total_rev_gbp/1e6:.2f}M")
    return {"total": total_rows, "invoices": n_invoices, "countries": n_countries, "cancel_rate": cancel_rate, "rev_gbp": total_rev_gbp}


def main():
    t0 = time.time()
    os.makedirs(GOLD_DIR, exist_ok=True)
    fetch_worldbank_macro()
    spark = get_spark_session("01c_Extra_Sources")
    rr = process_retailrocket(spark)
    uci = process_uci_retail(spark)

    df_cross = pd.read_csv(f"{GOLD_DIR}/cross_platform_comparison.csv")
    df_cross = df_cross[~df_cross["platform"].str.startswith(("Retailrocket", "UCI Online"))]
    extra_rows = pd.DataFrame([
        {
            "platform": "Retailrocket (2015)",
            "data_type": f"Clickstream ({rr['total']/1e6:.2f}M events)",
            "purchased_items": rr["tx"],
            "unique_buyers": rr["users"],
            "avg_item_price": "N/A (Anonymized)",
            "repeat_buyer_pct": f"Conv: {rr['conv']}%",
            "extra_signals": f"{rr['items']:,} items, Funnel benchmark",
        },
        {
            "platform": "UCI Online Retail II (UK)",
            "data_type": f"Invoices ({uci['total']/1e6:.2f}M rows)",
            "purchased_items": uci["invoices"],
            "unique_buyers": uci["countries"],
            "avg_item_price": f"£{uci['rev_gbp']/1e6:.2f}M GBP",
            "repeat_buyer_pct": f"Cancel: {uci['cancel_rate']}%",
            "extra_signals": f"Cross-border ({uci['countries']} countries)",
        },
    ])
    pd.concat([df_cross, extra_rows], ignore_index=True).to_csv(f"{GOLD_DIR}/cross_platform_comparison.csv", index=False)
    print(f"\nHoan tat tich hop 7 nguon du lieu trong {time.time() - t0:.1f} giay.")
    spark.stop()


if __name__ == "__main__":
    main()
