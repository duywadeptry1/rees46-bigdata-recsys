from pathlib import Path

# --- 1. Cap nhat /api/multisource trong app/server.py ---
srv_path = Path("app/server.py")
srv = srv_path.read_text(encoding="utf-8")
marker = '@app.get("/api/multisource")'
if marker in srv:
    srv = srv[:srv.index(marker)].rstrip()

srv += """

@app.get("/api/multisource")
def api_multisource():
    df_daily = pd.read_csv(GOLD / "daily_multisource_fx.csv")
    df_holidays = df_daily[df_daily["holiday_event"] != "Normal Day"].copy()
    rr_funnel = con.execute(\"\"\"
        SELECT event, COUNT(*) AS cnt
        FROM read_parquet('data/silver/retailrocket_events_parquet/*.parquet')
        GROUP BY event
        ORDER BY cnt DESC
    \"\"\").df().to_dict(orient="records")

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
        "payments": pd.read_csv(GOLD / "olist_payment_summary.csv").to_dict(orient="records"),
        "delivery": pd.read_csv(GOLD / "olist_delivery_review.csv").to_dict(orient="records"),
        "cross": pd.read_csv(GOLD / "cross_platform_comparison.csv").to_dict(orient="records"),
        "rr_funnel": rr_funnel,
        "uci_countries": pd.read_csv(GOLD / "uci_country_revenue.csv").to_dict(orient="records"),
        "worldbank": pd.read_csv(GOLD / "worldbank_macro.csv").to_dict(orient="records"),
    }
"""
srv_path.write_text(srv, encoding="utf-8")
print("Da cap nhat app/server.py voi du 7 nguon.")

# --- 2. Cap nhat tab view-multi trong app/static/index.html ---
html_path = Path("app/static/index.html")
html = html_path.read_text(encoding="utf-8")

old_sec_start = html.index('<section id="view-multi" class="view">')
old_sec_end = html.index('</section>', old_sec_start) + len('</section>')

new_sec = """<section id="view-multi" class="view">
      <div class="kpi-grid" id="multi-kpi"></div>
      <div class="card" style="margin-bottom:20px;">
        <div class="card-title">Danh mục 7 nguồn dữ liệu thực tế đã tích hợp <span>Tổng quy mô &gt; 113,88 triệu bản ghi</span></div>
        <div id="tbl-manifest"></div>
      </div>
      <div class="grid-2">
        <div class="card"><div class="card-title">REES46 + ECB API: Doanh thu 61 ngày (USD &amp; EUR) <span>Tháng 10–11/2019</span></div><div id="chart-daily" class="chart-box"></div></div>
        <div class="card"><div class="card-title">UCI Online Retail II: Top 10 quốc gia theo doanh thu <span>Đơn vị: £ GBP (43 quốc gia)</span></div><div id="chart-uci" class="chart-box"></div></div>
      </div>
      <div class="grid-2">
        <div class="card"><div class="card-title">Olist: Thời gian giao hàng vs Điểm hài lòng <span>Thang 1–5 sao</span></div><div id="chart-del" class="chart-box"></div></div>
        <div class="card"><div class="card-title">World Bank API (2022): Hạ tầng Internet &amp; GDP/người <span>Đối chiếu 5 thị trường (có Việt Nam)</span></div><div id="chart-wb" class="chart-box"></div></div>
      </div>
      <div class="card" style="margin-bottom:20px;"><div class="card-title">Đối chiếu chéo 4 sàn TMĐT (REES46 · Olist · Retailrocket · UCI)</div><div id="tbl-cross"></div></div>
      <div class="grid-2">
        <div class="card"><div class="card-title">Retailrocket: Phễu chuyển đổi thực tế <span>2,75 triệu sự kiện</span></div><div id="tbl-rr"></div></div>
        <div class="card"><div class="card-title">Olist: Phương thức thanh toán <span>96.478 đơn hàng</span></div><div id="tbl-pay"></div></div>
      </div>
      <div class="card"><div class="card-title">Shopping Calendar + ECB API: Doanh thu &amp; Tỷ giá thực tế các ngày lễ</div><div id="tbl-holidays"></div></div>
    </section>"""

html = html[:old_sec_start] + new_sec + html[old_sec_end:]

html = html.replace(
    "let allRules = [], chartCat, chartHour, chartDaily, chartDel;",
    "let allRules = [], chartCat, chartHour, chartDaily, chartDel, chartUci, chartWb;"
)
html = html.replace(
    "[chartCat, chartHour, chartDaily, chartDel].forEach(c => c && c.resize());",
    "[chartCat, chartHour, chartDaily, chartDel, chartUci, chartWb].forEach(c => c && c.resize());"
)

js_start = html.index("async function initMulti() {")
js_end = html.index("initOverview(); initRfm(); initRecsys(); initMulti();")

new_js = """async function initMulti() {
      const data = await (await fetch("/api/multisource")).json();
      const d = data.daily;
      const normal = d.filter(x => x.holiday_event === "Normal Day");
      const avgNorm = normal.reduce((s, x) => s + x.revenue_usd, 0) / normal.length;
      const peak = d.reduce((a, b) => a.revenue_usd > b.revenue_usd ? a : b);

      document.getElementById("multi-kpi").innerHTML = [
        ["Tổng hồ dữ liệu", "7 nguồn", "> 113,88 triệu bản ghi (Clickstream, SQL, API)"],
        ["Đỉnh " + peak.event_date, "$" + (peak.revenue_usd / 1e6).toFixed(2) + "M", "€" + (peak.revenue_eur / 1e6).toFixed(2) + "M (gấp " + (peak.revenue_usd / avgNorm).toFixed(2) + "x ngày thường)"],
        ["Retailrocket vs REES46", "0.84% vs 1.82%", "So sánh tỷ lệ chuyển đổi 2 sàn Clickstream"],
        ["UCI Cross-border", "£20.97M", "43 quốc gia · Tỷ lệ hủy đơn 1.83%"]
      ].map(([l, v, s]) => `<div class="card"><div class="kpi-label">${l}</div><div class="kpi-val">${v}</div><div class="kpi-sub">${s}</div></div>`).join("");

      document.getElementById("tbl-manifest").innerHTML = `<table><thead><tr><th>#</th><th>Nguồn dữ liệu</th><th>Định dạng</th><th>Quy mô thực tế</th><th>Vai trò trong phân tích</th></tr></thead><tbody>` +
        data.manifest.map(m => `<tr><td>${m.id}</td><td style="font-weight:600;">${m.source}</td><td>${m.format}</td><td style="font-weight:500;color:#1d4ed8;">${m.records}</td><td>${m.role}</td></tr>`).join("") + `</tbody></table>`;

      chartDaily = echarts.init(document.getElementById("chart-daily"));
      chartDaily.setOption({
        tooltip: { trigger: "axis", formatter: p => { const r = d[p[0].dataIndex]; return `<b>${r.event_date}</b> (${r.holiday_event})<br/>USD: $${(r.revenue_usd/1e6).toFixed(2)}M<br/>EUR: €${(r.revenue_eur/1e6).toFixed(2)}M<br/>Tỷ giá ECB: 1 USD = ${r.usd_to_eur} EUR`; } },
        legend: { top: 0, right: 8 },
        grid: { left: 54, right: 16, top: 32, bottom: 28 },
        xAxis: { type: "category", data: d.map(x => x.event_date.slice(5)) },
        yAxis: { type: "value", axisLabel: { formatter: v => "$" + v + "M" } },
        series: [
          { name: "USD", type: "line", smooth: true, data: d.map(x => +(x.revenue_usd/1e6).toFixed(2)), itemStyle: { color: "#1d4ed8" } },
          { name: "EUR (ECB)", type: "line", smooth: true, data: d.map(x => +(x.revenue_eur/1e6).toFixed(2)), lineStyle: { type: "dashed" }, itemStyle: { color: "#047857" } }
        ]
      });

      const uciTop = [...data.uci_countries.slice(0, 10)].reverse();
      chartUci = echarts.init(document.getElementById("chart-uci"));
      chartUci.setOption({
        tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
        grid: { left: 110, right: 24, top: 12, bottom: 28 },
        xAxis: { type: "value", axisLabel: { formatter: v => "£" + (v/1e6).toFixed(1) + "M" } },
        yAxis: { type: "category", data: uciTop.map(c => c.Country) },
        series: [{ type: "bar", data: uciTop.map(c => c.revenue_gbp), itemStyle: { color: "#0f766e", borderRadius: [0, 4, 4, 0] }, barMaxWidth: 18 }]
      });

      chartDel = echarts.init(document.getElementById("chart-del"));
      chartDel.setOption({
        tooltip: { trigger: "axis" },
        grid: { left: 44, right: 16, top: 20, bottom: 32 },
        xAxis: { type: "category", data: data.delivery.map(x => x.delivery_bucket.replace(/^\\d+\\.\\s*/, "")) },
        yAxis: { type: "value", min: 0, max: 5 },
        series: [{ type: "bar", barMaxWidth: 34, data: data.delivery.map(x => ({ value: x.avg_review_score, itemStyle: { color: x.avg_review_score < 3.5 ? "#dc2626" : "#1e3a5f", borderRadius: [4, 4, 0, 0] } })), label: { show: true, position: "top", formatter: "{c}" } }]
      });

      chartWb = echarts.init(document.getElementById("chart-wb"));
      chartWb.setOption({
        tooltip: { trigger: "axis" },
        legend: { top: 0, right: 8 },
        grid: { left: 46, right: 54, top: 34, bottom: 28 },
        xAxis: { type: "category", data: data.worldbank.map(w => w.iso3) },
        yAxis: [
          { type: "value", name: "Internet %", max: 100 },
          { type: "value", name: "GDP ($)", axisLabel: { formatter: v => "$" + (v/1000).toFixed(0) + "k" } }
        ],
        series: [
          { name: "Internet (%)", type: "bar", barMaxWidth: 26, data: data.worldbank.map(w => w.internet_pct), itemStyle: { color: "#3b82f6", borderRadius: [4, 4, 0, 0] } },
          { name: "GDP/người (USD)", type: "line", yAxisIndex: 1, data: data.worldbank.map(w => w.gdp_per_capita_usd), itemStyle: { color: "#b45309" }, lineStyle: { width: 2.5 } }
        ]
      });

      document.getElementById("tbl-cross").innerHTML = `<table><thead><tr><th>Sàn / Nguồn</th><th>Loại dữ liệu</th><th class="num">Lượt mua / HĐ</th><th class="num">Khách / QG</th><th class="num">Giá TB / Doanh thu</th><th class="num">Chỉ số đặc trưng</th><th>Tín hiệu bổ sung</th></tr></thead><tbody>` +
        data.cross.map(c => `<tr><td style="font-weight:600;">${c.platform}</td><td>${c.data_type}</td><td class="num">${fmtInt(c.purchased_items)}</td><td class="num">${fmtInt(c.unique_buyers)}</td><td class="num">${c.avg_item_price}</td><td class="num">${c.repeat_buyer_pct}</td><td>${c.extra_signals}</td></tr>`).join("") + `</tbody></table>`;

      const rrTotal = data.rr_funnel.reduce((s, r) => s + r.cnt, 0);
      document.getElementById("tbl-rr").innerHTML = `<table><thead><tr><th>Hành vi (Retailrocket)</th><th class="num">Số sự kiện</th><th class="num">Tỷ trọng</th></tr></thead><tbody>` +
        data.rr_funnel.map(r => `<tr><td style="font-weight:500;">${r.event}</td><td class="num">${fmtInt(r.cnt)}</td><td class="num">${((r.cnt/rrTotal)*100).toFixed(2)}%</td></tr>`).join("") + `</tbody></table>`;

      document.getElementById("tbl-pay").innerHTML = `<table><thead><tr><th>Phương thức</th><th class="num">Số đơn</th><th class="num">Giá TB (BRL)</th><th class="num">Đánh giá</th></tr></thead><tbody>` +
        data.payments.map(p => `<tr><td style="font-weight:500;">${p.payment_type}</td><td class="num">${fmtInt(p.num_orders)}</td><td class="num">R$${Number(p.avg_item_price_brl).toFixed(2)}</td><td class="num">${Number(p.avg_review_score).toFixed(2)} / 5</td></tr>`).join("") + `</tbody></table>`;

      document.getElementById("tbl-holidays").innerHTML = `<table><thead><tr><th>Ngày</th><th>Sự kiện</th><th class="num">Đơn mua</th><th class="num">Tỷ giá USD/EUR</th><th class="num">Tỷ giá USD/GBP</th><th class="num">Doanh thu (USD)</th><th class="num">Quy đổi (EUR)</th></tr></thead><tbody>` +
        data.holidays.map(h => `<tr><td>${h.event_date}</td><td style="font-weight:600;">${h.holiday_event}</td><td class="num">${fmtInt(h.purchases)}</td><td class="num">${Number(h.usd_to_eur).toFixed(4)}</td><td class="num">${Number(h.usd_to_gbp).toFixed(4)}</td><td class="num">${fmtUsd(h.revenue_usd)}</td><td class="num">€${Number(h.revenue_eur).toLocaleString("en-US", {minimumFractionDigits:2, maximumFractionDigits:2})}</td></tr>`).join("") + `</tbody></table>`;
    }

    """

html = html[:js_start] + new_js + html[js_end:]
html_path.write_text(html, encoding="utf-8")
print("Da cap nhat app/static/index.html hien thi du 7 nguon du lieu thuc te.")
