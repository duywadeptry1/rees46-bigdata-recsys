import duckdb
import pandas as pd
import streamlit as st

st.set_page_config(
    page_title="Phân tích TMĐT & Gợi ý sản phẩm",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
    #MainMenu, footer {visibility: hidden;}
    .block-container {padding-top: 1.5rem; padding-bottom: 2rem;}
    div[data-testid="stMetric"] {
        background-color: #f8fafc;
        border: 1px solid #e2e8f0;
        border-radius: 6px;
        padding: 12px 16px;
    }
    div[data-testid="stMetricLabel"] {font-size: 0.85rem; color: #475569;}
    div[data-testid="stMetricValue"] {font-size: 1.6rem; color: #0f172a; font-weight: 600;}
    h1, h2, h3 {color: #0f172a; font-weight: 600; letter-spacing: -0.01em;}
</style>
""", unsafe_allow_html=True)

GOLD_DIR = "data/gold"


@st.cache_resource
def get_db():
    return duckdb.connect(database=":memory:")


@st.cache_data
def load_csv(name: str) -> pd.DataFrame:
    return pd.read_csv(f"{GOLD_DIR}/{name}")


@st.cache_data
def get_sample_users(limit: int = 50):
    df = get_db().execute(f"""
        SELECT DISTINCT user_id
        FROM read_parquet('{GOLD_DIR}/user_recommendations.parquet/*.parquet')
        LIMIT {limit}
    """).df()
    return df["user_id"].tolist()


@st.cache_data
def get_categories():
    df = get_db().execute(f"""
        SELECT DISTINCT cat_l1
        FROM read_parquet('{GOLD_DIR}/product_catalog.parquet/*.parquet')
        WHERE cat_l1 != 'unknown'
        ORDER BY cat_l1
    """).df()
    return ["Tất cả"] + df["cat_l1"].tolist()


def render_overview():
    st.header("Tổng quan hoạt động bán hàng (Tháng 10/2019)")
    df_cat = load_csv("funnel_by_category.csv")
    df_hour = load_csv("hourly_trend.csv")
    df_brands = load_csv("top_brands.csv")

    total_rev = df_cat["revenue_usd"].sum()
    total_views = int(df_cat["views"].sum())
    total_purchases = int(df_cat["purchases"].sum())

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Tổng sự kiện", "42,448,762")
    c2.metric("Doanh thu", f"${total_rev / 1e6:,.2f}M")
    c3.metric("Đơn mua hoàn tất", f"{total_purchases:,}")
    c4.metric("Tỷ lệ chuyển đổi", f"{(total_purchases / total_views) * 100:.2f}%")

    st.write("")
    col_l, col_r = st.columns([1.15, 1])
    with col_l:
        st.subheader("Doanh thu theo ngành hàng cấp 1 (USD)")
        chart_cat = (
            df_cat[df_cat["cat_l1"] != "unknown"]
            .head(10)
            .rename(columns={"cat_l1": "Ngành hàng", "revenue_usd": "Doanh thu"})
            .set_index("Ngành hàng")
        )
        st.bar_chart(chart_cat["Doanh thu"], color="#1e3a5f")

    with col_r:
        st.subheader("Số lượt mua theo khung giờ (UTC)")
        chart_hr = df_hour.rename(columns={"event_hour": "Giờ", "purchases": "Lượt mua"}).set_index("Giờ")
        st.line_chart(chart_hr["Lượt mua"], color="#0f766e")

    st.subheader("Top 15 thương hiệu theo doanh thu")
    brands_view = df_brands.rename(columns={
        "brand": "Thương hiệu",
        "views": "Lượt xem",
        "purchases": "Lượt mua",
        "revenue_usd": "Doanh thu (USD)",
        "conversion_pct": "Chuyển đổi (%)",
    })
    st.dataframe(
        brands_view,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Lượt xem": st.column_config.NumberColumn(format="%d"),
            "Lượt mua": st.column_config.NumberColumn(format="%d"),
            "Doanh thu (USD)": st.column_config.NumberColumn(format="$%,.2f"),
            "Chuyển đổi (%)": st.column_config.NumberColumn(format="%.2f%%"),
        },
    )


def render_rfm_basket():
    st.header("Phân khúc khách hàng & Luật mua kèm")
    df_rfm = load_csv("rfm_clusters_summary.csv")
    df_rules = load_csv("fpgrowth_rules.csv")

    label_map = {
        0: "VIP / Mua thường xuyên",
        3: "Khách mới tiềm năng",
        2: "Nguy cơ rời bỏ",
        1: "Phổ thông / Chi tiêu thấp",
    }
    df_rfm["Nhóm khách hàng"] = df_rfm["cluster"].map(label_map).fillna("Khác")

    st.subheader("Kết quả phân cụm RFM bằng K-Means (k = 4, Silhouette = 0.4555)")
    rfm_view = df_rfm[[
        "cluster", "Nhóm khách hàng", "num_users",
        "avg_recency_days", "avg_frequency", "avg_monetary_usd", "total_revenue_usd"
    ]].rename(columns={
        "cluster": "Cụm",
        "num_users": "Số khách hàng",
        "avg_recency_days": "Recency TB (ngày)",
        "avg_frequency": "Số phiên TB",
        "avg_monetary_usd": "Chi tiêu TB (USD)",
        "total_revenue_usd": "Tổng doanh thu (USD)",
    })
    st.dataframe(
        rfm_view,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Số khách hàng": st.column_config.NumberColumn(format="%d"),
            "Chi tiêu TB (USD)": st.column_config.NumberColumn(format="$%,.2f"),
            "Tổng doanh thu (USD)": st.column_config.NumberColumn(format="$%,.0f"),
        },
    )

    st.write("")
    st.subheader("Luật kết hợp mua kèm theo danh mục (FP-Growth)")
    min_lift = st.slider("Ngưỡng Lift tối thiểu", 1.0, 13.0, 2.0, 0.5)
    rules_view = df_rules[df_rules["lift"] >= min_lift].rename(columns={
        "antecedent": "Danh mục đã mua",
        "consequent": "Thường mua kèm",
        "confidence": "Confidence",
        "lift": "Lift",
        "support": "Support",
    })
    st.dataframe(
        rules_view,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Confidence": st.column_config.NumberColumn(format="%.4f"),
            "Lift": st.column_config.NumberColumn(format="%.2f"),
            "Support": st.column_config.NumberColumn(format="%.4f"),
        },
    )


def render_recsys():
    st.header("Hệ thống gợi ý sản phẩm")

    st.subheader("So sánh mô hình trên tập kiểm thử 7 ngày cuối (K = 10)")
    eval_view = load_csv("recsys_evaluation.csv").rename(columns={
        "model": "Mô hình",
        "precision_at_10": "Precision@10",
        "recall_at_10": "Recall@10",
        "hitrate_at_10": "HitRate@10",
        "ndcg_at_10": "NDCG@10",
        "coverage_pct": "Độ phủ danh mục (%)",
    })
    st.dataframe(eval_view, use_container_width=True, hide_index=True)

    st.write("")
    st.subheader("Tra cứu gợi ý theo mã khách hàng")
    c1, c2, c3 = st.columns(3)
    selected_sample = c1.selectbox("Chọn mã khách hàng mẫu", get_sample_users(50))
    custom_user = c2.text_input("Hoặc nhập mã khách hàng", placeholder="Vd: 999999999 để thử Cold-Start")
    fallback_cat = c3.selectbox("Danh mục dự phòng (Cold-Start)", get_categories())

    uid = int(custom_user.strip()) if custom_user.strip().isdigit() else int(selected_sample)
    con = get_db()

    rfm_info = con.execute(f"""
        SELECT recency, frequency, monetary
        FROM read_parquet('{GOLD_DIR}/user_rfm_parquet/*.parquet')
        WHERE user_id = {uid}
    """).df()

    recs = con.execute(f"""
        SELECT r.rank AS "Hạng", r.product_id AS "Mã SP", c.cat_l1 AS "Ngành hàng",
               c.cat_l2 AS "Danh mục con", c.brand AS "Thương hiệu",
               c.avg_price AS "Giá TB (USD)", r.hybrid_score AS "Điểm gợi ý"
        FROM read_parquet('{GOLD_DIR}/user_recommendations.parquet/*.parquet') r
        LEFT JOIN read_parquet('{GOLD_DIR}/product_catalog.parquet/*.parquet') c
            ON r.product_id = c.product_id
        WHERE r.user_id = {uid}
        ORDER BY r.rank ASC
    """).df()

    if len(recs) > 0:
        st.caption(f"Khách hàng #{uid} — Gợi ý cá nhân hóa (Hybrid: ALS + Ngành hàng ưa thích)")
        if len(rfm_info) > 0:
            row = rfm_info.iloc[0]
            m1, m2, m3 = st.columns(3)
            m1.metric("Lần mua gần nhất", f"{int(row['recency'])} ngày trước")
            m2.metric("Số phiên đã mua", f"{int(row['frequency'])}")
            m3.metric("Tổng chi tiêu", f"${row['monetary']:,.2f}")
        st.dataframe(
            recs,
            use_container_width=True,
            hide_index=True,
            column_config={"Giá TB (USD)": st.column_config.NumberColumn(format="$%,.2f")},
        )
    else:
        st.info(f"Mã #{uid} chưa có đủ lịch sử tương tác. Hệ thống chuyển sang danh sách bán chạy theo danh mục: {fallback_cat}.")
        where_sql = "" if fallback_cat == "Tất cả" else f"WHERE cat_l1 = '{fallback_cat}'"
        fb = con.execute(f"""
            SELECT ROW_NUMBER() OVER (ORDER BY total_purchases DESC, total_views DESC) AS "Hạng",
                   product_id AS "Mã SP", cat_l1 AS "Ngành hàng", cat_l2 AS "Danh mục con",
                   brand AS "Thương hiệu", avg_price AS "Giá TB (USD)", total_purchases AS "Lượt mua"
            FROM read_parquet('{GOLD_DIR}/product_catalog.parquet/*.parquet')
            {where_sql}
            ORDER BY total_purchases DESC, total_views DESC
            LIMIT 10
        """).df()
        st.dataframe(
            fb,
            use_container_width=True,
            hide_index=True,
            column_config={"Giá TB (USD)": st.column_config.NumberColumn(format="$%,.2f")},
        )


def main():
    with st.sidebar:
        st.subheader("Điều hướng")
        page = st.radio(
            "Chọn mục hiển thị",
            ["Tổng quan & Chuyển đổi", "Phân khúc RFM & Mua kèm", "Gợi ý sản phẩm"],
            label_visibility="collapsed",
        )
        st.caption("Dữ liệu: REES46 (10/2019)\n42,45 triệu sự kiện | 720 MB Parquet\nXử lý: PySpark 3.5 + DuckDB")

    if page == "Tổng quan & Chuyển đổi":
        render_overview()
    elif page == "Phân khúc RFM & Mua kèm":
        render_rfm_basket()
    else:
        render_recsys()


if __name__ == "__main__":
    main()
