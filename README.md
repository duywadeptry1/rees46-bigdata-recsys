# Xây dựng Hệ thống Phân tích Dữ liệu lớn Đa nguồn và Gợi ý Sản phẩm Thương mại Điện tử tối ưu Bộ nhớ bằng Apache Spark và DuckDB

Đồ án môn **Công nghệ Phân tích Dữ liệu lớn** — Khoa Công nghệ Thông tin, Trường Đại học Nguyễn Tất Thành (NTTU).

- **Sinh viên thực hiện:** Phạm Minh Duy (MSSV: `2400007689`, Lớp: `24DTH1A`, Khóa `2024 – 2028`)
- **Giảng viên hướng dẫn:** Nguyễn Xuân Cường
- **Demo trực tuyến (Render Free Tier 512 MB RAM):** https://rees46-bigdata-recsys.onrender.com

## 1. Tổng quan & Kết quả định lượng chính

| Hạng mục | Kết quả thực nghiệm |
| :--- | :--- |
| Dữ liệu lõi REES46 (10–11/2019) | `109,950,731` sự kiện · `5,316,649` khách hàng · `206,876` sản phẩm |
| Tổng doanh thu & Chuyển đổi | `$505,152,392.69` (`1,659,788` đơn mua) · Chuyển đổi `1.59%` (Purchase/View) |
| Tối ưu lưu trữ Parquet (Snappy) | Giảm **~86,7%** dung lượng (`14,68 GB` CSV → `1,92 GB` Parquet) |
| Phân khúc khách hàng RFM (k = 4) | `697,470` khách đã mua · `Silhouette = 0.4855` · VIP (`9,63%`) tạo `48,54%` DT |
| Luật kết hợp mua kèm (FP-Growth) | `bedroom -> living_room` (`12.11x`), `ironing_board -> iron` (`52.35%`, `11.17x`) |
| Hệ gợi ý (Time-Based Split, K = 10) | ALS/Hybrid đạt `HR@10 ~0.272` (+43,1%), `NDCG@10 ~0.141` (+65,3%), Hybrid tăng phủ `+17,5%` |
| Benchmark 109,95M dòng (16 GB RAM) | Spark: `3.11s` (Peak RAM `1.55 GB`) · DuckDB: `0.23s` (**nhanh hơn 13,5x**) |

## 2. Nguồn dữ liệu tích hợp (7 nguồn thực tế, > 113,88 triệu dòng)

1. **REES46 Multi-Category E-Commerce (10–11/2019):** `109,950,731` sự kiện clickstream.
2. **Olist Brazilian E-Commerce:** `110,197` dòng hàng đã giao (`<= 5 ngày: 4.36★` vs `> 25 ngày: 2.64★`).
3. **Retailrocket Recommender:** `2,756,101` sự kiện (chuyển đổi `0.843%` vs `1.59%`).
4. **UCI Online Retail II (UK):** `1,067,371` dòng bán lẻ xuyên biên giới (`43` quốc gia, `£20.97M`, hủy `1.83%`).
5. **ECB / Frankfurter FX API:** `61` ngày tỷ giá USD/EUR & USD/GBP thực tế.
6. **World Bank Open Data API (2022):** Hạ tầng Internet & GDP/người của 5 quốc gia (`USA`, `GBR`, `KAZ`, `BRA`, `VNM`).
7. **Shopping Calendar Events:** `8` mốc sự kiện lớn (`Pre-Black Friday 17/11`: `$57.77M` / `€52.36M`, gấp `7.94x`).
## 4. Hướng dẫn chạy cục bộ & Triển khai Render

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-deploy.txt
uvicorn app.server:app --reload --port 8000
```

Triển khai tự động trên Render Free Tier (512 MB RAM) qua render.yaml và requirements-deploy.txt (không cài PySpark trên server web, đọc trực tiếp data/gold/ < 15 MB).
