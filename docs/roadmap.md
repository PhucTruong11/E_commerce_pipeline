# Roadmap & Kế hoạch phần còn lại · E-Commerce Analytics

> Cập nhật **2026-12-07** sau mốc chất lượng **C2–C4** (14 dbt models `Bronze/Silver/Gold`, 136 dbt tests, lineage `raw → Gold`, independent DQ audit và 27 nhóm fixture đều PASS). File này đồng bộ với hai plan chuẩn trong [docs/plans/business-questions.md](plans/business-questions.md) và [docs/plans/raw-to-gold.md](plans/raw-to-gold.md).

---

## 1. Tổng quan tiến độ hiện tại

| Mốc | Phạm vi | Trạng thái | Bằng chứng chính |
| :--- | :--- | :--- | :--- |
| **C0** | Docker runtime, PG source (`ecom_source_dev`), bootstrap 100.889 dòng, extract `raw`, 4 Bronze views | ✅ Xong (24/10) | `extraction_id=28f756d06b334dfca12f078774f00db9`, 12 fixtures |
| **C1** | 35 raw/Bronze dbt tests, guarded `DbtBuild`/`DbtTest`, writer lock & receipt guards | ✅ Xong (06/12) | 20 nhóm fixture, `dbt_tasks.py` |
| **C2–C4** | 5 Silver views, 5 Gold tables (enforced contracts, 0 PII), 136 dbt tests, `lineage.json`, independent raw→Gold DQ audit | ✅ Xong (07/12) | `DbtBuild=bda9b73d…`, `DbtTest=cc5add84…`, 27 nhóm fixture |
| **C5** | Commercial SQL Analyses (B01–B04) & Báo cáo Insights có bằng chứng | ⬜ **Ưu tiên tiếp theo** | `dbt/analyses/`, `analysis/reports/` đang trống |
| **C6** | Atomic Gold-only Publish, `FullRefresh` entrypoint & Streamlit Dashboard | ⬜ Kế hoạch | `/state/releases/` chưa publish; chưa có UI |
| **C7A** | GitHub Actions CI, Shared Airflow DAG (`BudgetDockerOperator`), Standalone Compose & Retention | ⬜ Kế hoạch | `orchestration/dags/` trống; chưa có `.github/workflows/` |
| **C7B** | Order conflict policy → `fct_orders`, P2 Analytics (RFM/Market Basket), OLTP/CDC | ⬜ Tùy chọn sau P1 | 11 `order_id` (35 dòng) xung đột `customer_id` đang chặn order roll-up |

---

## 2. Kế hoạch chi tiết những việc còn lại

### Chặng 1 · C5 — Commercial Analytics & Báo cáo Evidence (P1: B01–B04)

**Mục tiêu:** Biến tầng Gold đã kiểm chứng thành **3–5 insight thương mại có bằng chứng, tái lập được** (đúng trọng tâm [business-questions.md](plans/business-questions.md)).

- [ ] **Chốt Open Contracts (trước khi diễn giải KPI):**
  - Ghi rõ phạm vi `provisional` cho những điểm nguồn chưa xác nhận: đơn vị tiền tệ (`currency`), ngữ nghĩa `sales` (trước/sau discount) và `profit` (chưa gọi là net profit), `product_code` vs SKU nghiệp vụ.
  - Ghi nhận kết quả profiling ngày 07/12: ngày `2020-01-01..2023-12-31`, `missing_sales/profit/discount = 0`, orphans `0/2/2` (union `3`, `unknown_sales_amount = 506.00`), order conflicts `11 order_id / 35 lines` (`customer_id`) và `26 order_id / 95 lines` (`region_code`) → **P1 phân tích ở grain dòng (`fct_order_lines`)**, không gọi `line_count` là số đơn hay dòng lỗ là đơn lỗ.
- [ ] **Bổ sung `dim_date` (nếu cần cho B04 YoY):**
  - Calendar spine theo tháng/ngày cho `2020-01-01..2023-12-31` để tính YoY đúng tháng năm trước (trả `NULL` nếu thiếu baseline, không dùng `LAG` trên chuỗi tháng khuyết).
- [ ] **Viết bộ SQL Analyses tái lập được trong `dbt/analyses/`:**
  - `b01_profitability_overview.sql` (Q1, Q2, Q6, Q10): phân bổ sales, profit, profit margin (`ratio of sums`) và dòng lỗ theo `market`, `segment`, `category`, kèm unknown coverage.
  - `b02_discount_margin_profile.sql` (Q5, phần cấp dòng của Q7): phân bố discount bucket (`0`, `(0, 0.2]`, `(0.2, 0.4]`, `>0.4`) đối chiếu profit/margin trong cùng `category × segment` (chỉ mô tả tương quan, không suy nhân quả).
  - `b03_product_mix_concentration.sql` (Q3, Q12): top/bottom đóng góp sales & profit theo `product_code`, mức tập trung danh mục (Pareto) và thay đổi mix theo năm (không gộp mã theo tên).
  - `b04_monthly_trend_yoy.sql` (Q11): diễn biến doanh thu/lợi nhuận theo tháng, đóng góp tăng trưởng theo `market`/`segment`, và YoY (sau date spine).
- [ ] **Cơ chế chạy `analyses/` có kiểm soát & xuất bằng chứng:**
  - Thêm action chạy SQL analyses read-only trên private build đã pass (hoặc Gold release sau C6), lưu `analysis_run_id`, `extraction_id`, `dbt_code_sha256` và kết quả tổng hợp (không PII) vào artifacts.
- [ ] **Viết báo cáo thương mại trong `analysis/reports/`:**
  - 3–5 phát hiện đủ mẫu chuẩn: `Business question (B-ID/Q-ID)` → `Observation` → `Evidence (SQL path, extraction_id, run_id)` → `Materiality` → `Interpretation` → `Action` → `Validation` → `Limitations`.

**Nghiệm thu C5:** Mọi con số trong báo cáo đều truy ngược được tới SQL trong `dbt/analyses/` và `gold.*` của cùng `extraction_id`; không có PII; không có kết luận vượt phạm vi dữ liệu.

---

### Chặng 2 · C6 — Atomic Gold-Only Publish, Full Refresh & Streamlit Dashboard

**Mục tiêu:** Đóng vòng phục vụ dữ liệu an toàn — tách hoàn toàn private build (chứa `raw`/PII) khỏi serving release, đổi phiên bản nguyên tử và dựng UI đọc trực tiếp Gold release.

- [ ] **Gold-only Release Publisher (`scripts/dbt_tasks.py` / `scripts/publish_gold.py`):**
  - Export **chỉ các bảng Gold đã duyệt** từ private build sang file DuckDB mới trong `/state/releases/<release_id>/ecom_gold.duckdb` (không copy `raw`, `bronze`, `silver`, không chứa bảng/cột PII; rà lại có cần loại `customer_id` khỏi public serving file hay tách internal vs public release).
  - Đóng writer → mở lại `read_only=True` → đối soát lại toàn bộ row counts/totals/schema/0-PII trên file release.
  - Cập nhật con trỏ active `/state/releases/current.json` bằng ghi file tạm + atomic `replace()`. Nếu fail ở bất kỳ bước nào trước swap → giữ nguyên release tốt trước đó.
- [ ] **Một entrypoint `Refresh` khép kín (CLI & Airflow dùng chung):**
  - Thêm `-Action PublishGold` và `-Action Refresh` vào [Invoke-Dev.ps1](file:///d:/Dev/Project/e_commerce/scripts/Invoke-Dev.ps1): giữ **1 `.writer.lock`** xuyên `Extract → close PG/DuckDB → DbtBuild (14 models + 136 tests + lineage + DQ) → PublishGold → read-only verify`.
  - Bổ sung negative fixture test cho **publish failure** (chứng minh release tốt cũ không bị hỏng hay đổi pointer).
- [ ] **Streamlit Dashboard (học pattern phòng thủ từ `laplaptech_pipeline`):**
  - Đọc immutable Gold release (`read_only=True`, `memory_limit=512MB`, `threads=1`), đóng connection sau khi query; cache DataFrame theo `release_id` (không cache writer connection).
  - Allowlist tên bảng Gold (`GOLD_NAMES`), tách sạch hàm tính toán ra khỏi UI để viết unit test.
  - 4–5 trang bám sát B01–B04 + 1 trang **Data Quality & Freshness** đọc trực tiếp từ `mart_data_quality` và `mart_pipeline_metadata` (hiển thị `source_snapshot_at`, `built_at`, `order_date` range, unknown/conflict coverage, nhãn cảnh báo metric `provisional`).
  - Khai báo `dbt/models/exposures.yml` nối lineage từ 5 bảng Gold tới Streamlit app.
  - Viết test UI bằng Streamlit `AppTest` chạy trên synthetic Gold release.
  - Đăng ký idle RAM/CPU trong `resources.json` trước khi bật container dashboard trên shared platform.

**Nghiệm thu C6:** Dashboard chỉ đọc file release Gold-only không có PII; publish lỗi không làm gián đoạn hoặc trộn phiên bản trên dashboard; `AppTest` pass trên fixture.

---

### Chặng 3 · C7A — CI Automation, Shared Airflow DAG & Portability

**Mục tiêu:** Tự động hóa kiểm thử trên mọi commit/PR, tích hợp điều phối vào `airflow-platform` đúng budget, và giúp người khác clone về chạy được độc lập.

- [ ] **GitHub Actions CI (`.github/workflows/ci.yml`):**
  - Chạy hoàn toàn trên **synthetic fixture** (không cần CSV thật, secrets hay shared warehouse):
    1. `python -m compileall` + kiểm tra không commit secrets/PII/DuckDB binary.
    2. Lint SQL (`sqlfluff` cho dialect `duckdb`) & format Python.
    3. Chạy `dbt parse` + full synthetic pipeline (`raw → Bronze → Silver → Gold` + 136 dbt tests + lineage + DQ audit + negative fixtures + `AppTest`).
    4. Upload `manifest.json`, `run_results.json`, `lineage.json`, `report.json` làm CI artifacts.
- [ ] **Shared Airflow DAG (`orchestration/dags/ecom_analytics_refresh.py`):**
  - Dùng `BudgetDockerOperator` với `resource_project='ecom'`, `resource_stage='refresh'` (`1024 MiB / 1 CPU`, 2 slots `platform_memory`, không override pool/limits).
  - Thiết kế **1 task runtime** (`max_active_runs=1`) giữ 1 writer lock xuyên suốt toàn refresh (không tách nhiều container ghi song song vào 1 file DuckDB), phát Airflow Assets (`RAW`, `GOLD`), ghi `report.json` + cgroup limits theo từng `run_id/attempt`.
  - Kiểm thực tế timeout, retry, lock contention khi platform đang chạy.
- [ ] **Retention & Cleanup có kiểm soát:**
  - Script dọn an toàn các candidate/artifact/release cũ (giữ active + previous release + audit receipts), kiểm không có `.writer.lock` trước khi xóa; không dùng `docker volume prune`.
- [ ] **Standalone Portability & README Quickstart:**
  - Thêm `compose.standalone.yaml` (PostgreSQL riêng + runtime) cho máy clone không có `airflow-platform` (không bật thêm service trên máy maintainer).
  - Cập nhật `README.md` ngắn gọn theo từng tác vụ + script `verify_local_stack.py` kiểu `laplaptech_pipeline`.

**Nghiệm thu C7A:** CI xanh trên GitHub với synthetic fixtures; DAG chạy ổn định trong trần `8192 MiB` của `airflow-platform`; người ngoài clone về chạy được quickstart.

---

### Chặng 4 · C7B (Tùy chọn sau P1) — Order Gate, P2 Analytics & OLTP/CDC

Chỉ triển khai khi các mốc C5–C7A đã ổn định và có nhu cầu rõ ràng:

- [ ] **Mở khóa Order Grain (`int_orders_aggregated` & `fct_orders`):**
  - Chốt chính sách xử lý cho 11 `order_id` (35 dòng) có >1 `customer_id` và 26 `order_id` (95 dòng) có >1 `region_code` (ví dụ: quarantine/exclude rõ ràng kèm bảng `mart_order_conflicts` + đối soát `eligible_lines + quarantined_lines = total_lines`).
  - Sau khi gate đạt mới mở khóa AOV, `loss_order_rate` và Q7 cấp đơn.
- [ ] **Mở rộng P2 Commercial Analytics (B05–B06):**
  - **B05 (RFM & Repeat — Q4, Q8, Q13, Q14):** `int_customer_order_history` → `mart_customer_rfm` với tham số `as_of_date` cố định (tuyệt đối không dùng `CURRENT_DATE`), cửa sổ quan sát rõ ràng, deterministic tie-break, ghi nhận right-censoring.
  - **B06 (Market Basket — Q9, Q15):** `int_order_products` (distinct product per order) → `int_order_product_pairs` (`a < b`) → `mart_market_basket` (`support`, `confidence` 2 chiều, `lift`, mẫu số `N` gồm cả đơn 1 sản phẩm, minimum support threshold).
- [ ] **OLTP Simulation & Log-based CDC:**
  - Theo đúng thiết kế và ranh giới platform trong [docs/cdc-plan.md](cdc-plan.md) (kiểm `wal_level`, replication role, LSN checkpoint, crash replay và ngân sách idle của connector trước khi bật).

---

## 3. Thứ tự làm đề xuất (ngắn nhất để hoàn thiện portfolio)

1. **Commit mốc C2–C4 hiện tại** trên nhánh `dev-raw-bronze-quality` (sau khi rà diff gọn sạch).
2. **Làm C5 (`dbt/analyses/` + `analysis/reports/`)** để có ngay giá trị kinh doanh thật từ 5 bảng Gold vừa build.
3. **Làm C6 (Atomic Gold-only Publish + Streamlit + `exposures.yml` + `AppTest`)** để đóng vòng E2E và có sản phẩm trực quan.
4. **Làm C7A (GitHub Actions CI + Airflow DAG + README)** để chốt độ chín kỹ thuật và khả năng tái lập.
5. **Cuối cùng mới xét C7B** (`fct_orders` có quarantine, RFM/Basket, CDC).
