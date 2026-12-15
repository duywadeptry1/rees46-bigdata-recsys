const fmtInt = n => Number(n).toLocaleString("en-US");
    const fmtUsd = n => "$" + Number(n).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    let allRules = [], chartCat, chartHour, chartDaily, chartDel, chartUci, chartWb;

    function switchTab(id, btn) {
      document.querySelectorAll(".view").forEach(v => v.classList.remove("active"));
      document.querySelectorAll("nav button").forEach(b => b.classList.remove("active"));
      document.getElementById("view-" + id).classList.add("active");
      btn.classList.add("active");
      setTimeout(() => { [chartCat, chartHour, chartDaily, chartDel, chartUci, chartWb].forEach(c => c && c.resize()); }, 50);
    }

    async function initOverview() {
      const data = await (await fetch("/api/overview")).json();
      const k = data.kpi;
      document.getElementById("kpi-grid").innerHTML = [
        ["Tổng sự kiện xử lý", fmtInt(k.total_events), "109,95M dòng (2 tháng) — giảm 86,3% Parquet"],
        ["Tổng doanh thu", "$" + (k.total_revenue / 1e6).toFixed(2) + "M", fmtInt(k.total_purchases) + " đơn mua hoàn tất"],
        ["Tỷ lệ chuyển đổi", k.conversion_rate + "%", "Tính theo Purchase / View"],
        ["Quy mô sàn", (k.total_users / 1e6).toFixed(2) + "M khách", fmtInt(k.total_products) + " mã sản phẩm"]
      ].map(([l, v, s]) => `<div class="card"><div class="kpi-label">${l}</div><div class="kpi-val">${v}</div><div class="kpi-sub">${s}</div></div>`).join("");

      window._catData = [...data.categories].reverse();
      chartCat = echarts.init(document.getElementById("chart-cat"));
      window.renderCatChart = function() {
        const useLog = document.getElementById("chk-log") && document.getElementById("chk-log").checked;
        const cats = window._catData;
        chartCat.setOption({
          tooltip: { trigger: "axis", axisPointer: { type: "shadow" }, formatter: p => { const c = cats[p[0].dataIndex]; return `<b>${c.cat_l1}</b><br/>Doanh thu: ${fmtUsd(c.revenue_usd)}<br/>Lượt mua: ${fmtInt(c.purchases)}<br/>Chuyển đổi: ${c.view_to_purchase_pct}%`; } },
          grid: { left: 12, right: 68, top: 8, bottom: 24, containLabel: true },
          xAxis: { type: useLog ? "log" : "value", splitNumber: 3, axisLabel: { hideOverlap: true, formatter: v => '$' + (v >= 1e6 ? (v/1e6).toFixed(0)+'M' : v) }, min: useLog ? 1 : 0, splitLine: { lineStyle: { color: "#f1f5f9" } }, axisLabel: { color: "#6b7280", fontSize: 11, formatter: v => "$" + v + "M" } },
          yAxis: { type: "category", axisLine: { lineStyle: { color: "#e5e7eb" } }, axisTick: { show: false }, axisLabel: { color: "#374151", fontSize: 11.5 }, data: cats.map(c => c.cat_l1) },
          series: [{ type: "bar", data: cats.map(c => +(c.revenue_usd / 1e6).toFixed(2)), itemStyle: { color: "#1d4ed8", borderRadius: [0, 4, 4, 0] }, barMaxWidth: 15, label: { show: true, position: "right", fontSize: 11, color: "#374151", formatter: p => "$" + p.value + "M" } }]
        }, true);
      };
      window.renderCatChart();

      chartHour = echarts.init(document.getElementById("chart-hour"));
      chartHour.setOption({
        tooltip: { trigger: "axis" },
        grid: { left: 56, right: 20, top: 16, bottom: 28 },
        xAxis: { type: "category", data: data.hourly.map(h => h.event_hour + "h") },
        yAxis: { type: "value" },
        series: [{ type: "line", smooth: true, data: data.hourly.map(h => h.purchases), itemStyle: { color: "#047857" }, areaStyle: { color: "rgba(4,120,87,0.08)" } }]
      });

      document.getElementById("tbl-brands").innerHTML = `<table><thead><tr><th>Thương hiệu</th><th class="num">Lượt xem</th><th class="num">Lượt mua</th><th class="num">Doanh thu</th><th class="num">Chuyển đổi</th></tr></thead><tbody>` +
        data.brands.map(b => `<tr><td style="font-weight:500;text-transform:capitalize;">${b.brand}</td><td class="num">${fmtInt(b.views)}</td><td class="num">${fmtInt(b.purchases)}</td><td class="num">${fmtUsd(b.revenue_usd)}</td><td class="num">${b.conversion_pct}%</td></tr>`).join("") + `</tbody></table>`;
    }

    async function initRfm() {
      const data = await (await fetch("/api/rfm-basket")).json();
      document.getElementById("tbl-rfm").innerHTML = `<table><thead><tr><th>Cụm</th><th>Nhóm khách hàng</th><th class="num">Số khách</th><th class="num">Recency TB</th><th class="num">Số phiên TB</th><th class="num">Chi tiêu TB</th><th class="num">Tổng doanh thu</th></tr></thead><tbody>` +
        data.rfm.map(r => `<tr><td>Cụm ${r.cluster}</td><td style="font-weight:500;">${r.segment}</td><td class="num">${fmtInt(r.num_users)}</td><td class="num">${r.avg_recency_days} ngày</td><td class="num">${r.avg_frequency}</td><td class="num">${fmtUsd(r.avg_monetary_usd)}</td><td class="num">${fmtUsd(r.total_revenue_usd)}</td></tr>`).join("") + `</tbody></table>`;
      allRules = data.rules;
      renderRules();
    }

    function renderRules() {
      const minLift = parseFloat(document.getElementById("lift-range").value) || 1;
      const rows = allRules.filter(r => r.lift >= minLift);
      document.getElementById("tbl-rules").innerHTML = `<table><thead><tr><th>Danh mục đã mua</th><th>Thường mua kèm</th><th class="num">Confidence</th><th class="num">Lift</th><th class="num">Support</th></tr></thead><tbody>` +
        rows.map(r => `<tr><td>${r.antecedent}</td><td style="font-weight:500;">${r.consequent}</td><td class="num">${(r.confidence * 100).toFixed(2)}%</td><td class="num" style="font-weight:600;color:#1d4ed8;">${r.lift.toFixed(2)}x</td><td class="num">${r.support.toFixed(4)}</td></tr>`).join("") + `</tbody></table>`;
    }

    async function initRecsys() {
      const meta = await (await fetch("/api/recsys/meta")).json();
      document.getElementById("tbl-eval").innerHTML = `<table><thead><tr><th>Mô hình</th><th class="num">Precision@10</th><th class="num">Recall@10</th><th class="num">HitRate@10</th><th class="num">NDCG@10</th><th class="num">Độ phủ danh mục</th></tr></thead><tbody>` +
        meta.evaluation.map(e => `<tr><td style="font-weight:500;">${e.model}</td><td class="num">${e.precision_at_10.toFixed(5)}</td><td class="num">${(e.recall_at_10 * 100).toFixed(2)}%</td><td class="num">${(e.hitrate_at_10 * 100).toFixed(2)}%</td><td class="num">${e.ndcg_at_10.toFixed(5)}</td><td class="num">${e.coverage_pct}%</td></tr>`).join("") + `</tbody></table>`;
      document.getElementById("sel-user").innerHTML = meta.sample_users.map(u => `<option value="${u}">User #${u}</option>`).join("");
      document.getElementById("sel-cat").innerHTML = meta.categories.map(c => `<option value="${c}">${c === "all" ? "Tất cả ngành hàng" : c}</option>`).join("");
      loadRecs();
    }

    function testColdStart() {
      document.getElementById("inp-user").value = "999999999";
      loadRecs();
    }

    async function loadRecs() {
      const raw = document.getElementById("inp-user").value.trim();
      const uid = /^\d+$/.test(raw) ? raw : document.getElementById("sel-user").value;
      const cat = document.getElementById("sel-cat").value;
      const data = await (await fetch(`/api/recsys/recommend?user_id=${uid}&category=${cat}`)).json();

      const banner = document.getElementById("rec-banner");
      if (data.mode === "warm") {
        const rfmText = data.rfm ? `<span>Recency: <b>${data.rfm.recency} ngày</b> &middot; Phiên mua: <b>${data.rfm.frequency}</b> &middot; Chi tiêu: <b>${fmtUsd(data.rfm.monetary)}</b></span>` : "";
        banner.innerHTML = `<div class="banner warm"><span>Khách hàng <b>#${data.user_id}</b> (Warm-Start) — Đề xuất cá nhân hóa từ mô hình Hybrid</span>${rfmText}</div>`;
      } else {
        banner.innerHTML = `<div class="banner cold"><span>Khách hàng <b>#${data.user_id}</b> ${data.mode === "warm_fallback" ? "chưa có tương tác trong danh mục này — Gợi ý bán chạy theo bộ lọc" : "chưa có lịch sử tương tác (Cold-Start) — Chuyển sang danh sách bán chạy"} (${data.category === "all" ? "toàn sàn" : data.category})</span></div>`;
      }

      document.getElementById("prod-grid").innerHTML = data.items.map(it => `
        <div class="prod-card">
          <div class="rank-tag">#${it.rank}</div>
          <div class="prod-main">
            <div class="prod-id"><span class="pill">${it.brand || "unknown"}</span>Mã SP ${it.product_id}</div>
            <div class="prod-meta">${it.cat_l1} &rsaquo; ${it.cat_l2} &middot; ${fmtInt(it.total_purchases)} lượt mua tháng 10</div>
          </div>
          <div class="prod-price">
            <div class="price-val">${fmtUsd(it.avg_price)}</div>
            <div class="score-val">${data.mode === "warm" ? "Điểm Hybrid: " + Number(it.score).toFixed(3) : "Bán chạy"}</div>
          </div>
        </div>
      `).join("");
    }

    
    async function initMulti() {
      const data = await (await fetch("/api/multisource")).json();
      const d = data.daily;
      const normal = d.filter(x => x.holiday_event === "Normal Day");
      const avgNorm = normal.reduce((s, x) => s + x.revenue_usd, 0) / normal.length;
      const peak = d.reduce((a, b) => a.revenue_usd > b.revenue_usd ? a : b);

      document.getElementById("multi-kpi").innerHTML = [
        ["Tổng hồ dữ liệu", "7 nguồn", "> 113,88 triệu bản ghi (Clickstream, SQL, API)"],
        ["Đỉnh " + peak.event_date, "$" + (peak.revenue_usd / 1e6).toFixed(2) + "M", "€" + (peak.revenue_eur / 1e6).toFixed(2) + "M (gấp " + (peak.revenue_usd / avgNorm).toFixed(2) + "x ngày thường)"],
        ["Retailrocket vs REES46", "0.84% vs 1.59%", "So sánh tỷ lệ chuyển đổi 2 sàn Clickstream"],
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
        xAxis: { type: "category", axisLabel: { interval: 0, fontSize: 11 }, data: data.delivery.map(x => x.delivery_bucket.replace(/^\d+\.\s*/, "").replace(/ngay/g, "ngày")) },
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
          { type: "value", name: '', axisLabel: { formatter: v => "$" + (v/1000).toFixed(0) + "k" } }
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

    initOverview(); initRfm(); initRecsys(); initMulti();
    window.addEventListener("resize", () => { [chartCat, chartHour, chartDaily, chartDel, chartUci, chartWb].forEach(c => c && c.resize()); });
