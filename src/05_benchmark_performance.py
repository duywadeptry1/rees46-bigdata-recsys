import os, time, threading
from pathlib import Path
import duckdb, pandas as pd, matplotlib.pyplot as plt
from pyspark.sql import functions as F
import src.spark_config as _sc
get_spark = next(v for v in vars(_sc).values() if callable(v) and getattr(v, "__module__", "") == _sc.__name__)

SILVER, GOLD, FIGS = Path("data/silver/events_parquet"), Path("data/gold"), Path("report/figures")
FIGS.mkdir(parents=True, exist_ok=True)
TIERS = [("1 ngày", "2019-10-01"), ("7 ngày", "2019-10-07"), ("30 ngày", "2019-10-30"), ("61 ngày (Toàn bộ)", "2019-11-30")]

def get_tree_rss_mb(root_pid: int) -> float:
    children = {}
    for e in os.listdir("/proc"):
        if e.isdigit():
            try:
                ppid = int(open(f"/proc/{e}/stat").read().rsplit(")", 1)[1].split()[1])
                children.setdefault(ppid, []).append(int(e))
            except OSError:
                pass
    pids, stack = set(), [root_pid]
    while stack:
        p = stack.pop()
        if p not in pids:
            pids.add(p)
            stack.extend(children.get(p, []))
    kb = 0
    for p in pids:
        try:
            for line in open(f"/proc/{p}/status"):
                if line.startswith("VmRSS:"):
                    kb += int(line.split()[1]); break
        except OSError:
            pass
    return kb / 1024.0

def run_measured(fn):
    pid, stop = os.getpid(), threading.Event()
    peak = [get_tree_rss_mb(pid)]
    def mon():
        while not stop.is_set():
            peak[0] = max(peak[0], get_tree_rss_mb(pid))
            time.sleep(0.15)
    t = threading.Thread(target=mon, daemon=True); t.start()
    t0 = time.perf_counter(); res = fn(); dt = time.perf_counter() - t0
    stop.set(); t.join()
    return res, dt, peak[0] / 1024.0

def pq_mb(end_date: str) -> float:
    return sum(f.stat().st_size for d in SILVER.glob("event_date=*") if d.name.split("=", 1)[1] <= end_date for f in d.glob("*.parquet")) / (1024 * 1024)

spark = get_spark("Benchmark_16GB_RAM")
spark.sparkContext.setLogLevel("ERROR")
rows_out = []

for label, end_date in TIERS:
    mb = pq_mb(end_date)
    def run_sp():
        df = spark.read.parquet(str(SILVER)).filter(F.col("event_date") <= end_date)
        n = df.count()
        df.groupBy("cat_l1").agg(F.count("*"), F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0))).collect()
        return n
    def run_db():
        with duckdb.connect(":memory:") as db:
            return db.execute(f"SELECT cat_l1, COUNT(*), SUM(CASE WHEN event_type='purchase' THEN price ELSE 0 END) FROM read_parquet('{SILVER}/event_date=*/*.parquet', hive_partitioning=true) WHERE event_date <= '{end_date}' GROUP BY cat_l1").fetchall()
    n, sp_t, sp_ram = run_measured(run_sp)
    _, db_t, _ = run_measured(run_db)
    rows_out.append({"tier": label, "end_date": end_date, "rows": n, "parquet_mb": round(mb, 1), "spark_time_s": round(sp_t, 2), "spark_peak_ram_gb": round(sp_ram, 2), "duckdb_time_s": round(db_t, 2)})
    print(f"[{label}] {n:,} dong | Parquet {mb:.1f} MB | Spark: {sp_t:.2f}s (Peak RAM {sp_ram:.2f} GB) | DuckDB: {db_t:.2f}s")

spark.stop()
df_bm = pd.DataFrame(rows_out)
df_bm.to_csv(GOLD / "benchmark_metrics.csv", index=False)

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8), dpi=300)
xl = [f"{r['tier']}\n({r['rows']/1e6:.1f}M dòng)" for _, r in df_bm.iterrows()]
x = list(range(len(df_bm)))
ax1.plot(x, df_bm["spark_time_s"], marker="o", lw=2.2, color="#1d4ed8", label="PySpark (local[4], 6 GB Heap)")
ax1.plot(x, df_bm["duckdb_time_s"], marker="s", lw=2.2, color="#0f766e", label="DuckDB (Vectorized)")
for i, r in df_bm.iterrows():
    ax1.annotate(f"{r['spark_time_s']}s", (i, r["spark_time_s"]), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8.5, color="#1d4ed8")
    ax1.annotate(f"{r['duckdb_time_s']}s", (i, r["duckdb_time_s"]), textcoords="offset points", xytext=(0, -14), ha="center", fontsize=8.5, color="#0f766e")
ax1.set_xticks(x); ax1.set_xticklabels(xl, fontsize=8.5); ax1.set_ylabel("Thời gian thực thi (giây)")
ax1.set_title("Thời gian tổng hợp theo quy mô dữ liệu"); ax1.grid(axis="y", ls="--", alpha=0.4); ax1.legend(frameon=False, fontsize=8.5)

bars = ax2.bar(x, df_bm["spark_peak_ram_gb"], width=0.5, color="#1e3a5f", label="Peak RAM (Python + Spark JVM)")
ax2.axhline(16.0, color="#dc2626", ls="--", lw=1.6, label="Giới hạn RAM vật lý (16.0 GB)")
for b in bars:
    ax2.annotate(f"{b.get_height():.2f} GB", (b.get_x() + b.get_width()/2, b.get_height()), textcoords="offset points", xytext=(0, 5), ha="center", fontsize=8.5, fontweight="bold")
ax2.set_xticks(x); ax2.set_xticklabels(xl, fontsize=8.5); ax2.set_ylim(0, 18.0); ax2.set_ylabel("Peak RAM tiêu thụ (GB)")
ax2.set_title("Kiểm soát bộ nhớ RAM trên máy 16 GB"); ax2.grid(axis="y", ls="--", alpha=0.4); ax2.legend(frameon=False, fontsize=8.5, loc="upper left")
plt.tight_layout(); plt.savefig(FIGS / "fig3_6_benchmark_ram_time.png", dpi=300)
print("Da luu benchmark_metrics.csv va fig3_6_benchmark_ram_time.png")
