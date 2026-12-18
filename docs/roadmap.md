# Kiểm toán vấn đề hiện tại & Kế hoạch triển khai chi tiết (C5 → C7)

> Cập nhật **2026-12-10** (đối chiếu code thực tế trên nhánh `dev-raw-bronze-quality` tại commit `718934c`).
> Tài liệu này giữ vai trò **kế hoạch tác vụ cụ thể cho phần còn lại**, đồng bộ với hai plan chuẩn trong [docs/plans/business-questions.md](plans/business-questions.md) và [docs/plans/raw-to-gold.md](plans/raw-to-gold.md) (không tạo thêm file plan trùng lặp trong `docs/plans/`).

---

> **Cập nhật sau kiểm toán.** Đã đồng bộ tài liệu và sơ đồ ở T01, chưa merge. Xem [kiểm chứng bản tối ưu](docker.md#offline-dbt). Bảng dưới giữ ghi nhận tại thời điểm kiểm toán.

## 1. Kiểm toán các vấn đề còn tồn tại (Audit 2026-12-10)

Pipeline đã hoàn thành và kiểm chứng sạch **C0–C4** (4 raw tables, 4 Bronze views, 5 Silver views, 5 Gold tables có enforced contracts, giữ customer_id nội bộ, 136 dbt tests, `lineage.json`, independent raw→Gold DQ audit và 27 nhóm synthetic fixture). Tuy nhiên, đối chiếu trực tiếp repo cho thấy vẫn còn **5 nhóm vấn đề (10 điểm cụ thể)**:

| ID | Mức độ | Nhóm | Vấn đề thực tế trong repo | Tác động |
| :--- | :---: | :--- | :--- | :--- |
| **P1** | 🔴 Cao | **Doc Drift & Git** | [README.md](../README.md), [architecture.md](architecture.md), [data-modeling.md](data-modeling.md), [docker.md](docker.md) vẫn ghi trạng thái cũ ngày 24/10 hoặc 06/12 (*"Silver disabled, Gold chưa có, 35 tests"*); toàn bộ C1–C4 đang ở nhánh `dev-raw-bronze-quality`, chưa merge về `develop`/`main`. | Người đọc/reviewer mở repo hiểu nhầm project chưa có Silver/Gold/tests. |
| **P2** | 🔴 Cao | **Business Value (C5)** | `dbt/analyses/` và `analysis/reports/` hoàn toàn trống; chưa có runner chạy analyses read-only để ghi `analysis_run_id` và kết quả tổng hợp không PII. | Có 14 models + 136 tests nhưng **chưa tạo ra insight kinh doanh nào** cho B01–B04. |
| **P3** | 🔴 Cao | **Serving & Privacy (C6)** | `/state/releases/` chưa từng publish; con trỏ last-good `/state/artifacts/dbt-build/<id>.json` trỏ vào **private build chứa cả `raw` và bảng `customer` có PII**. Chưa có atomic swap hay failure-path test. | Chưa có file Gold-only an toàn cho dashboard hoặc consumer đọc liên tục. |
| **P4** | 🟠 Trung bình | **Refresh Flow (C6)** | [Invoke-Dev.ps1](../scripts/Invoke-Dev.ps1) tách rời `Extract`, `DbtBuild`, `DbtTest`; chưa có entrypoint `Refresh` giữ **1 `.writer.lock`** xuyên `Extract → DbtBuild → PublishGold`. | Dễ lệch quy trình khi vận hành hoặc đưa lên Airflow DAG. |
| **P5** | 🟠 Trung bình | **Dashboard & Lineage UI (C6)** | Chưa có Streamlit app, chưa có `dbt/models/exposures.yml`, chưa có `AppTest`. | Chưa khép kín vòng E2E tới người dùng cuối. |
| **P6** | 🟠 Trung bình | **Order Grain & Date Spine** | Profiling 07/12 phát hiện **11 `order_id` (35 dòng) có >1 `customer_id`** và **26 `order_id` (95 dòng) có >1 `region_code`** → `int_orders_aggregated` / `fct_orders` bị chặn. Chưa có `dim_date` cho YoY B04. | Chưa tính được AOV, `loss_order_rate`, Q7 cấp đơn, YoY chuẩn, RFM và Basket. |
| **P7** | 🟠 Trung bình | **CI & Linting (C7A)** | Chưa có `.github/workflows/` CI; chưa có SQL linting (`sqlfluff`). Toàn bộ 27 fixture tests hiện chỉ chạy tay trên máy local. | Thay đổi sau này có nguy cơ regression mà không được chặn tự động trên PR. |
| **P8** | 🟡 Thấp–TB | **Disk Retention (C7A)** | Mỗi lần `Extract`/`DbtBuild`/`DbtTest` tạo bản copy `.duckdb` + artifacts mới trong volumes nhưng chưa có script retention/cleanup có lock. Bản `.local/datagrip/` vẫn là Bronze cũ 24/10. | Dung lượng Docker volumes tăng dần theo thời gian. |
| **P9** | 🟡 Thấp–TB | **Airflow & Portability (C7A)** | `orchestration/dags/` trống (chưa có DAG dùng `BudgetDockerOperator`); chưa có `compose.standalone.yaml` cho máy clone ngoài `airflow-platform`. | Chưa tự động hóa theo lịch và người ngoài khó tự dựng lại stack. |
| **P10** | 🟢 Backlog | **P2 Analytics & CDC (C7B)** | Chưa triển khai RFM (B05), Market Basket (B06), OLTP simulation và log-based CDC ([cdc-plan.md](cdc-plan.md)). | Mở rộng sau khi P1 (B01–B04) và serving đã ổn định. |

---

## 2. Kế hoạch triển khai chi tiết từng Task (`T01` → `T10`)

Mọi task phải tuân thủ ràng buộc trong [AGENTS.md](../AGENTS.md): giữ `DECIMAL` (không ép tiền sang `FLOAT/DOUBLE`), 0 PII trong Gold/reports/logs, không sửa `resources.json`/shared PostgreSQL trái phép, chạy thủ công với Airflow scheduler OFF và trong trần `1024 MiB / 1 CPU` (`ecom/refresh`).

---

### Sprint 1 · Đồng bộ tài liệu & Ra giá trị phân tích đầu tiên (P1, P2, một phần P6)

#### Task `T01` — Đồng bộ Docs & Chốt vệ sinh nhánh Git *(Giải quyết P1)*
- **Files cần sửa:**
  - [README.md](../README.md)
  - [docs/architecture.md](architecture.md)
  - [docs/data-modeling.md](data-modeling.md)
  - [docs/docker.md](docker.md)
  - [docs/docker-commands.txt](docker-commands.txt)
- **Công việc cụ thể:**
  1. Cập nhật bảng trạng thái, sơ đồ mô tả và đoạn tổng kết trên cả 5 file từ mốc 24/10–06/12 sang mốc **07/12/2026** (14 models `Bronze/Silver/Gold`, 136 dbt tests, `lineage.json`, DQ audit, 27 fixtures, 11 `order_id` conflicts).
  2. Ghi rõ lệnh chạy `DbtBuild`/`DbtTest` trong [docs/docker-commands.txt](docker-commands.txt) và ghi chú bản `.local/datagrip` là legacy inspection snapshot.
  3. Tạo PR / merge sạch `dev-raw-bronze-quality` → `develop` (và `main` khi chốt release C4).
- **Nghiệm thu:** Không còn file docs chính nào nói *"Silver disabled"* hoặc *"Gold chưa triển khai"*; link nội bộ không hỏng; `git status` sạch.

#### Task `T02` — Bổ sung `dim_date` (Calendar Spine) & Chốt Open Contracts P1 *(Giải quyết một phần P6, P2)*
- **Files cần tạo / sửa:**
  - `dbt/models/gold/dim_date.sql` (tạo mới: calendar spine liên tục từ `min(order_date)` → `max(order_date)` từ `fct_order_lines` theo tháng/ngày, có `date_day`, `month_start`, `year_num`, `month_num`, `prev_year_month_start`)
  - `dbt/models/gold/schema.yml` (thêm `enforced` contract + `unique`/`not_null` cho `dim_date`)
  - `scripts/dbt_tasks.py` + `tests/integration/test_ingestion.py` (cập nhật inventory thành 15 models nếu thêm `dim_date`, thêm fixture tháng bị khuyết chứng minh YoY trả `NULL` thay vì `LAG` sai kỳ)
  - [docs/plans/business-questions.md](plans/business-questions.md) (ghi rõ phần đã xác nhận từ profiling 07/12 vs phần giữ `provisional`: currency, sales trước/sau discount, cost scope của profit)
- **Nghiệm thu:** `DbtBuild` + `DbtTest` pass 100%, `lineage.json` verify `dim_date` hợp lệ trong tầng `gold`, negative fixture tháng khuyết trả YoY = `NULL`.

#### Task `T03` — SQL Analyses (B01–B04), Guarded Runner `Analyze` & Báo cáo Evidence *(Giải quyết P2)*
- **Files cần tạo / sửa:**
  - `dbt/analyses/b01_profitability_overview.sql` (Q1, Q2, Q6, Q10: sales, profit, `ratio-of-sums` margin, số dòng lỗ theo `market`, `segment`, `category` + unknown coverage)
  - `dbt/analyses/b02_discount_margin_profile.sql` (Q5 + phần cấp dòng Q7: phân bố discount buckets trong cùng `category × segment` và tương quan margin/dòng lỗ; không suy nhân quả)
  - `dbt/analyses/b03_product_mix_concentration.sql` (Q3, Q12: top/bottom `product_code`, Pareto concentration, thay đổi mix theo năm; không gộp mã theo tên)
  - `dbt/analyses/b04_monthly_trend_yoy.sql` (Q11: xu hướng tháng từ `mart_monthly_performance` + join `dim_date` tính YoY đúng tháng năm trước)
  - `scripts/dbt_tasks.py` & `scripts/environment.py` & `scripts/Invoke-Dev.ps1` (thêm action `Analyze`: compile `dbt/analyses/*.sql` bằng `dbt compile`, thực thi read-only trên private build đã pass trong `.writer.lock`, xuất bảng tổng hợp JSON/CSV **không PII** kèm `analysis_run_id`, `extraction_id`, `dbt_code_sha256` vào `/state/artifacts/analyses/<run_id>/`)
  - `analysis/reports/p1_commercial_insights.md` (3–5 phát hiện đủ mẫu chuẩn: `B-ID/Q-ID`, `Observation`, `Evidence`, `Materiality`, `Interpretation`, `Action`, `Validation`, `Limitations`)
- **Nghiệm thu:** Chạy `.\scripts\Invoke-Dev.ps1 -Action Analyze -ExtractionId 28f756d06b334dfca12f078774f00db9 -Role reader -PlatformDir D:/Dev/Project/airflow-platform` thành công; mọi số liệu trong `p1_commercial_insights.md` khớp 100% với artifact đầu ra và có thể chạy lại tái lập; 0 dòng PII.

---

### Sprint 2 · Atomic Gold-Only Publish, Full Refresh & Streamlit Dashboard (P3, P4, P5)

#### Task `T04` — Atomic Gold-Only Publisher & Unified `Refresh` Entrypoint *(Giải quyết P3, P4)*
- **Files cần tạo / sửa:**
  - `scripts/publish_gold.py` (tạo mới)
  - `scripts/dbt_tasks.py`, `scripts/environment.py`, `scripts/Invoke-Dev.ps1` (thêm `-Action PublishGold` và `-Action Refresh`)
  - `tests/integration/test_ingestion.py` (thêm fixture publish thành công + **publish failure** chứng minh giữ nguyên release cũ)
- **Thiết kế chi tiết:**
  1. **Allowlist Gold-only:** Chỉ xuất các bảng được duyệt sang `/state/releases/<release_id>/ecom_gold.duckdb` (schema `gold` duy nhất; loại hoàn toàn `raw`, `bronze`, `silver`, mọi bảng chứa PII).
  2. **Rà cột `customer_id`:** Mặc định **public serving release** chỉ xuất `mart_monthly_performance`, `mart_product_performance`, `mart_data_quality`, `mart_pipeline_metadata`, `dim_date` và bản `fct_order_lines_serving` (hoặc loại `customer_id` khỏi public release nếu dashboard không cần customer-level).
  3. **Giao thức nguyên tử:** Tạo file mới trong `/state/releases/<release_id>/` → đóng writer hoàn toàn → mở lại `read_only=True` → đối soát schema, row counts, totals và 0 PII → ghi `/state/releases/current.json.pending` rồi atomic `replace()` sang `/state/releases/current.json`.
  4. **Unified `Refresh`:** Giữ **1 `.writer.lock`** xuyên suốt `Extract → đóng PG/DuckDB → DbtBuild (build + 136+ tests + lineage + DQ) → PublishGold`. Lỗi ở bất kỳ bước nào dừng ngay và giữ nguyên `current.json` cũ.
- **Nghiệm thu:** File release chỉ có schema `gold`, mở read-only pass, negative test lỗi giữa bước publish không làm hỏng/đổi release hiện hành.

#### Task `T05` — Streamlit Dashboard, dbt `exposures.yml` & `AppTest` *(Giải quyết P5)*
- **Files cần tạo / sửa:**
  - `dbt/models/exposures.yml` (khai báo dashboard phụ thuộc các bảng Gold để hiện trên Lineage graph)
  - `dashboard/data.py` (allowlist tên bảng Gold, đọc `current.json` → mở DuckDB `read_only=True`, `memory_limit=512MB`, `threads=1`, đóng connection ngay sau query, `@st.cache_data` theo `release_id`, tách sạch helper tính toán ra khỏi UI)
  - `dashboard/app.py` (5 tab: `Overview (B01)`, `Discount & Margin (B02)`, `Product Mix (B03)`, `Monthly Trend (B04)`, `Data Quality & Freshness` đọc thẳng `mart_data_quality` + `mart_pipeline_metadata`, luôn hiển thị `source_snapshot_at`, `built_at`, orphan/conflict coverage và badge cảnh báo `provisional`)
  - `infra/docker/dashboard.Dockerfile` + cập nhật `compose.shared.yaml` (profile `dashboard`, chỉ mount `ecom-dev-releases` **read-only**, không mount build volume hay secrets PG; đăng ký budget trước khi bật trên shared platform)
  - `tests/unit/test_dashboard.py` (unit test helpers + Streamlit `AppTest` chạy trên synthetic Gold release)
- **Nghiệm thu:** `dbt parse` nhận `exposure`; `test_dashboard.py` pass 100% trên synthetic Gold release; dashboard mở trên local đọc đúng release mới nhất mà không khóa writer.

---

### Sprint 3 · CI Automation, Disk Retention, Airflow DAG & Portability (P7, P8, P9)

#### Task `T06` — GitHub Actions CI & SQL/Python Linting *(Giải quyết P7)*
- **Files cần tạo / sửa:**
  - `.github/workflows/ci.yml`
  - `.sqlfluff` (cấu hình dialect `duckdb` cho `dbt/models/`, `dbt/analyses/`, `dbt/tests/`)
- **Các bước trong CI (chạy hoàn toàn bằng synthetic fixtures, không cần CSV thật/secrets):**
  1. Quét bảo mật: chặn commit `.env`, `.local/secrets/`, `*.duckdb`, `data/bootstrap/*.csv`.
  2. `python -m compileall ingestion scripts tests dashboard` + `sqlfluff lint dbt/models dbt/tests`.
  3. Chạy `dbt parse` với parse-only profile.
  4. Chạy full synthetic pipeline (`raw → Bronze → Silver → Gold` + 136+ dbt tests + lineage + DQ + publish + negative fixtures + `test_dashboard.py`).
  5. Upload `manifest.json`, `run_results.json`, `lineage.json`, `receipt.json` làm CI artifacts.
- **Nghiệm thu:** PR trên GitHub Actions xanh 100% không cần credentials ngoài.

#### Task `T07` — Script Retention / Cleanup an toàn & Làm mới Inspection Copy *(Giải quyết P8)*
- **Files cần tạo / sửa:**
  - `scripts/cleanup_artifacts.py` + action `-Action Cleanup` trong [Invoke-Dev.ps1](../scripts/Invoke-Dev.ps1)
- **Công việc cụ thể:**
  1. Giữ lại: `active` + `previous` Gold release (trong `/state/releases/`), `last-good` extract & build candidate (theo `current.json` và pointer), cùng `N` run gần nhất (mặc định `N=3`) để audit.
  2. Chỉ xóa khi lấy được `.writer.lock` (đảm bảo không có writer nào đang chạy), hỗ trợ `--dry-run`, không bao giờ chạm `.local/secrets/` hay `docker volume prune`.
  3. Thêm helper tùy chọn xuất bản inspection copy mới nhất (read-only verified) nếu người dùng muốn mở bằng DataGrip.
- **Nghiệm thu:** Fixture test xác nhận `--dry-run` và cleanup thật giữ nguyên active/previous release và không xóa file khi lock đang bị giữ.

#### Task `T08` — Shared Airflow DAG & Standalone Compose *(Giải quyết P9)*
- **Files cần tạo / sửa:**
  - `orchestration/dags/ecom_analytics_refresh.py` (dùng `BudgetDockerOperator`, `resource_project='ecom'`, `resource_stage='refresh'`, `1024 MiB / 1 CPU`, 2 slots `platform_memory`, `max_active_runs=1`, **1 task chạy `Refresh`** giữ 1 writer lock xuyên suốt, phát Airflow Asset `ecom_validated_gold`, timeout + retry + ghi `cgroup` limits vào artifact)
  - `compose.standalone.yaml` + hướng dẫn trong [docs/docker.md](docker.md) (cho máy clone chưa có `airflow-platform`; không bật thêm service trên máy maintainer)
  - `scripts/verify_local_stack.py` (kiểm sức khỏe stack/volumes/releases/latest receipt 1 lệnh)
- **Nghiệm thu:** DAG parse sạch trên shared Airflow (sau khi drain và kiểm live budget); chạy thử 1 lượt manual trigger thành công; `compose.standalone.yaml config --quiet` hợp lệ.

---

### Sprint 4 · Tùy chọn sau P1 — Order Policy, P2 Analytics & OLTP/CDC (P6, P10)

Chỉ thực hiện khi Sprint 1–3 đã ổn định:

#### Task `T09` — Chính sách Order Header Conflict → Mở khóa `fct_orders` & P2 (B05 RFM, B06 Basket) *(Giải quyết P6, P10)*
- **Files dự kiến:**
  - `dbt/models/silver/int_order_conflicts.sql` (quarantine rõ 11 `order_id` / 35 dòng xung đột `customer_id` với lý do cụ thể)
  - `dbt/models/silver/int_orders_aggregated.sql` + `dbt/models/gold/fct_orders.sql` (chỉ tổng hợp trên tập `eligible_orders`, kèm singular test đối soát `eligible_lines + quarantined_lines = total_sales_lines`, mở khóa AOV & `loss_order_rate`)
  - `dbt/models/silver/int_customer_order_history.sql` + `dbt/models/gold/mart_customer_rfm.sql` (B05: bắt buộc truyền `as_of_date`, không dùng `CURRENT_DATE`, deterministic tie-break, không future leakage)
  - `dbt/models/silver/int_order_products.sql` + `dbt/models/gold/mart_market_basket.sql` (B06: distinct product per order, `a < b`, mẫu số `N` gồm đơn 1 sản phẩm, minimum support threshold)
- **Nghiệm thu:** Tất cả models mới có enforced contract, negative fixtures (header conflict, future leakage sau `as_of_date`, product lặp trong 1 đơn) và cập nhật `lineage.json` + DQ audit.

#### Task `T10` — OLTP Simulation & Log-based CDC PoC *(Giải quyết P10)*
- Thực hiện theo đúng ranh giới và điều kiện nghiệm thu trong [docs/cdc-plan.md](cdc-plan.md): script mô phỏng `INSERT/UPDATE/DELETE` trên `ecom_source_dev` (tách dữ liệu test khỏi baseline báo cáo) → review `wal_level`/slot/idle RAM trên shared PostgreSQL → PoC WAL logical decoding + change journal + idempotent replay.

---

## 3. Tóm tắt thứ tự ưu tiên thực thi

```text
Sprint 1 (Ngay lập tức):  T01 (Doc Sync + Merge) → T02 (dim_date + Contracts) → T03 (C5 Analyses + Insights B01–B04)
Sprint 2 (Đóng vòng E2E): T04 (Atomic Gold-only Publish + Refresh) → T05 (Streamlit + exposures + AppTest)
Sprint 3 (Chuẩn hóa Ops): T06 (GitHub Actions CI) → T07 (Disk Retention) → T08 (Airflow DAG + Standalone)
Sprint 4 (Mở rộng P2):    T09 (Order Quarantine + fct_orders + RFM/Basket) → T10 (OLTP/CDC PoC)
```

---

## 4. Case Studies End-to-End · Từ Ingestion → Raw → dbt → Streamlit

Phần này cụ thể hóa **7 case study xuyên suốt toàn bộ chuỗi dữ liệu** (4 case kỹ thuật/Data Quality + 3 case phân tích thương mại) để vừa làm **đề bài triển khai/kiểm thử cho `T02`–`T09`**, vừa làm **câu chuyện trình bày portfolio/phỏng vấn** có bằng chứng từ nguồn tới màn hình Streamlit.

### Bảng tổng hợp 7 Case Studies

| Mã | Loại | Tên Case Study | Bài toán cốt lõi xuyên chuỗi | Task liên quan |
| :--- | :--- | :--- | :--- | :--- |
| **CS01** | Engineering / DQ | Orphan Dimensions & Overlap-Safe Exposure | Giữ đủ doanh thu khi thiếu khóa dimension (`product=2`, `region=2`, union=`3`, `506.00`), không đếm trùng tập giao | Đã xong C2–C4; UI ở `T05` |
| **CS02** | Engineering / Grain | Order Header Conflict Gate (`11 order_id / 35 lines`) | Ngăn chặn sai lệch AOV/Loss-order khi 1 `order_id` gắn >1 `customer_id`; lộ trình từ Block (P1) → Quarantine (`T09`) | C3–C4 (block), `T05` (banner), `T09` (quarantine) |
| **CS03** | Engineering / Finance | Exact `DECIMAL`, `NULL ≠ 0` & Zero-Denominator Guard | Bảo toàn độ chính xác tài chính và chặn chia 0 / `AVG` margin sai | Đã xong C2–C4; UI ở `T05` |
| **CS04** | Engineering / Ops & Privacy | Zero-PII Gold-Only Publish & Atomic Failure Recovery | Không rò rỉ PII khách hàng sang Streamlit; publish lỗi vẫn giữ nguyên dashboard cũ | `T04`, `T05`, `T06` |
| **CS05** | Commercial (B01–B02) | High-Sales / Low-Margin & Discount vs. Loss Lines | Xác định nhóm cần điều tra lợi nhuận và tương quan discount theo nhóm tương đương | `T03`, `T05` |
| **CS06** | Commercial (B03) | Product Concentration (Pareto) & Mix Shift | Tìm mã sản phẩm kéo lãi/kéo lỗ mà không gộp nhầm SKU theo tên | `T03`, `T05` |
| **CS07** | Commercial (B04) | Monthly Trend & YoY chống bẫy tháng khuyết | Phân rã tăng trưởng theo thời gian bằng `dim_date` spine, không `LAG` sai kỳ | `T02`, `T03`, `T05` |

---

### CS01 · Orphan Dimensions & Overlap-Safe Exposure (`0 / 2 / 2`, union `3`)

- **Tình huống thực tế:** Trong 51.290 dòng `ecom_sales.csv`, có 2 dòng không khớp `product_code` và 2 dòng không khớp `region_code` — trong đó **1 dòng đồng thời thiếu cả 2**, nên tổng số dòng bị ảnh hưởng là **3** (doanh thu `506.00`), không phải `2 + 2 = 4`.
- **Luồng xử lý xuyên tầng:**
  1. **Ingestion (`load_csv.py` → PG `ecom_source_dev`):** Nạp toàn bộ 4 bảng, **không đặt strict FK** để không drop dòng bán hàng; ghi nhận `orphan_counts` trong kiểm tra đầu vào.
  2. **Raw (`postgres_to_duckdb.py` → DuckDB `raw.*`):** Đọc 1 `REPEATABLE READ` snapshot, lưu `orphan_counts: {customer: 0, product: 2, region: 2}` vào `receipt.json` và đối soát business hash.
  3. **dbt Bronze (`bronze_*`):** Pass-through view 1:1; `same_rows_as` đảm bảo không rơi dòng nào.
  4. **dbt Silver (`int_order_lines_enriched`):** `LEFT JOIN` cả 3 dimension sau khi đã test `unique` PK; tạo 3 cờ `is_unknown_customer`, `is_unknown_product`, `is_unknown_region` dựa trên **lookup key** (phân biệt rõ orphan với nhãn bị `NULL`).
  5. **dbt Gold (`fct_order_lines`, `mart_monthly_performance`, `mart_product_performance`, `mart_data_quality`):** Giữ nguyên doanh thu orphan vào tổng (bucket `market IS NULL` / `product_name IS NULL`); `mart_data_quality` tính động `any_unknown_dimension_line_count` (exact union = `3`) và `unknown_sales_amount = 506.00`; `gold_quality_reconciliation.sql` đối soát với `raw` mà không hardcode số `2`.
  6. **Streamlit (`T05`):** Tab **Data Quality & Freshness** hiển thị KPI `Unknown Product / Region / Union Lines` và `% Unknown Sales`; các biểu đồ theo Market/Category hiển thị rõ nhãn `Unknown` thay vì tự động lọc bỏ `NULL`.
- **Fixture chứng minh:** Synthetic fixture bơm 1 dòng trùng cả `unknown_product` & `unknown_region` → kiểm chứng `any_unknown_dimension_line_count < unknown_product + unknown_region` và tổng sales ở Gold vẫn khớp 100% `raw`.

---

### CS02 · Order Header Conflict Gate (`11 order_id / 35 lines`)

- **Tình huống thực tế:** Profiling ngày 07/12 phát hiện trên dữ liệu gốc có **11 `order_id` (35 dòng) có >1 `customer_id`** và **26 `order_id` (95 dòng) có >1 `region_code`**. Nếu tùy tiện `GROUP BY order_id` với `MIN(customer_id)` hoặc dùng `COUNT(*)` làm số đơn sẽ làm sai lệch AOV, tỷ lệ đơn lỗ và RFM.
- **Luồng xử lý xuyên tầng:**
  1. **Ingestion & Raw:** Khóa chính của `ecom_sales` là `row_id` (unique + not_null), giữ nguyên `order_id` không tự ý ghép chuỗi `order_id + customer_id`.
  2. **dbt Bronze & Silver (P1 hiện tại):** Giữ grain `row_id` tại `silver_ecom_sales` và `int_order_lines_enriched`; **chủ động dừng/hoãn** `int_orders_aggregated` thay vì che conflict.
  3. **dbt Gold (`mart_data_quality`):** Công bố động `order_header_conflict_order_count = 11`, `order_header_conflict_line_count = 35`, `order_region_conflict_order_count = 26`, `order_region_conflict_line_count = 95`.
  4. **dbt Silver/Gold (Sprint 4 · `T09`):** Khi chốt chính sách quarantine, tách `int_order_conflicts` (11 đơn bị loại có lý do) và `int_orders_aggregated` → `fct_orders` (chỉ trên tập `eligible_orders`), kèm test bắt buộc `eligible_lines + quarantined_lines = total_sales_lines`.
  5. **Streamlit (`T05` → `T09`):** Ở P1 hiển thị rõ nhãn `Line-level Metrics (51,290 lines)` và một banner giải thích trên tab **Data Quality** vì sao AOV / Loss-Order Rate tạm khóa do 11 `order_id` xung đột; sau `T09` mở khóa tab Order KPIs kèm hiển thị % dòng bị quarantine.
- **Fixture chứng minh:** 2 synthetic snapshots — 1 snapshot sạch (0 conflict → counter = `0`) và 1 snapshot cố tình tạo 2 `customer_id` chung 1 `order_id` → counter tăng đúng và test đối soát pass.

---

### CS03 · Exact `DECIMAL`, Missing Money (`NULL ≠ 0`) & Zero-Denominator Guard

- **Tình huống thực tế:** Dữ liệu tài chính có thể xuất hiện dòng thiếu `sales`/`profit` (`NULL`) hoặc nhóm có tổng `sales = 0`. Nếu ép sang `FLOAT`, điền `COALESCE(sales, 0)` hoặc tính `AVG(profit / sales)` sẽ gây sai số làm tròn, bóp méo margin hoặc sinh `Infinity`/`0%` giả.
- **Luồng xử lý xuyên tầng:**
  1. **Ingestion (`csv_contracts.py`, `table_contracts.py`):** Parse bằng `Decimal` chuẩn xác; PG tạo cột `NUMERIC(20,2)` (`sales`, `profit`, `annual_income`), `NUMERIC(9,6)` (`discount`), `NUMERIC(12,6)` (tọa độ); reject nếu vượt precision.
  2. **Raw & Bronze:** DuckDB giữ nguyên `DECIMAL(...)`; `same_column_types_as` chặn mọi thay đổi `DECIMAL → DOUBLE`.
  3. **dbt Silver (`silver_ecom_sales`, `int_order_lines_enriched`):** Không cast lại tiền; gắn cờ tường minh `is_missing_sales`, `is_missing_profit`.
  4. **dbt Gold (`mart_monthly_performance`, `mart_product_performance`):** Enforced contract khóa `DECIMAL(38,2)` cho `sales`/`profit`; đếm riêng `missing_sales_lines`, `missing_profit_lines`; chỉ tính `profit_margin = {{ safe_ratio('sum(profit)', 'sum(sales)') }}` khi `missing_sales_lines = 0 AND missing_profit_lines = 0`, ngược lại trả `NULL`.
  5. **Streamlit (`T05`):** Helper định dạng hiển thị `N/A` khi `profit_margin IS NULL` (không hiện `0.0%`), và bật cảnh báo coverage nếu `missing_sales_line_count > 0` hoặc `missing_profit_line_count > 0`.
- **Fixture chứng minh:** Synthetic fixture bơm 1 dòng `sales = NULL`, 1 dòng `profit = NULL`, và 1 bucket có tổng `sales = 0` → chứng minh `missing_*_lines` đếm đúng, `profit_margin` trả `NULL` và `silver_gold_control_totals` dùng `IS DISTINCT FROM` khớp từng xu.

---

### CS04 · Zero-PII Gold-Only Publish & Atomic Failure Recovery

- **Tình huống thực tế:** Nguồn `customer` chứa PII (`first_name`, `last_name`, `email_address`, `annual_income`, `birth_date`). Ngoài ra, nếu pipeline đang rebuild mà bị lỗi giữa chừng, người dùng trên Streamlit không được thấy dữ liệu hỏng hoặc nửa cũ nửa mới.
- **Luồng xử lý xuyên tầng:**
  1. **Ingestion & Raw:** Secrets nằm ở `.local/secrets/` (ngoài Git, không bake vào image); chạy bằng non-superuser `ecom_owner`/`ecom_reader`; private build lưu trong volume `ecom-dev-build`.
  2. **dbt Bronze → Silver → Gold:** `+store_failures: false` (không lưu dòng customer lỗi vào DB); `same_projection_as` chỉ trả `(direction, mismatched_rows)`; `int_order_lines_enriched` và toàn bộ 5 bảng Gold loại hoàn toàn 5 cột PII; `check_data_quality()` trong `dbt_tasks.py` kiểm `information_schema.columns` khẳng định `gold_pii_columns_detected = 0`.
  3. **Atomic Gold-Only Publish (`T04`):** Trong cùng `.writer.lock`, `publish_gold.py` xuất **chỉ allowlist bảng Gold** sang `/state/releases/<release_id>/ecom_gold.duckdb` → đóng writer → mở lại `read_only=True` kiểm schema/totals/0-PII → ghi `current.json.pending` rồi atomic `replace()` sang `current.json`.
  4. **Failure Path:** Nếu dbt test fail, lineage fail, DQ audit fail hoặc publish fail → không đổi `current.json`, lưu failed receipt riêng để điều tra, dashboard vẫn đọc release tốt trước đó.
  5. **Streamlit (`T05`):** Container dashboard **chỉ mount volume `ecom-dev-releases` ở chế độ `:ro`**, mở DuckDB `read_only=True`, cache DataFrame theo `release_id`, hiển thị `release_id`, `source_snapshot_at` (24/10) tách biệt với `built_at` (thời điểm build).
- **Fixture chứng minh:** Negative fixture (1) cố tình thêm cột `email_address` vào Gold → `check_data_quality()` chặn ngay; (2) giả lập lỗi khi đang publish release `R2` → `current.json` vẫn trỏ `R1` nguyên vẹn và `AppTest` vẫn render sạch.

---

### CS05 · Commercial Case Study B01–B02: Nhóm Sales lớn / Margin thấp & Tương quan Discount – Dòng lỗ

- **Câu hỏi kinh doanh:** Thị trường, phân khúc và danh mục nào có quy mô doanh thu lớn nhưng biên lợi nhuận thấp hoặc tập trung nhiều dòng lỗ? Trong cùng `category × segment`, mức discount cao đi kèm margin và tỷ lệ dòng lỗ như thế nào?
- **Luồng xuyên tầng:**
  1. **Raw → Silver:** Giữ đủ 51.290 dòng (`profit` âm không bị lọc: baseline có 11.041 dòng `profit < 0`, `discount` từ `0.00` đến `0.85`); chuẩn hóa nhãn `segment`, `category`, `market`.
  2. **Gold:** `fct_order_lines` (`row_id` grain) + `mart_monthly_performance` (`month × market × segment`).
  3. **dbt Analyses (`T03`):**
     - `b01_profitability_overview.sql`: tính `sales`, `profit`, `profit_margin = SUM(profit)/NULLIF(SUM(sales),0)`, `loss_line_count`, `loss_line_share`, `loss_amount` theo `market`, `segment`, `category` (giữ nhóm `Unknown`).
     - `b02_discount_margin_profile.sql`: chia `discount` theo bucket (`0%`, `(0%, 20%]`, `(20%, 40%]`, `>40%`) **trong từng cặp `category × segment`** để tránh Simpson's paradox khi so sánh chéo danh mục khác nhau.
  4. **Báo cáo & Streamlit (`T03`, `T05`):**
     - Tab **Overview (B01):** 4 KPI cards (`Observed Sales`, `Observed Profit`, `Profit Margin`, `Loss Line Rate`), biểu đồ **Scatter / Bar `Sales vs Profit Margin`** theo Market & Category, bảng xếp hạng nhóm sales cao nhưng margin thấp.
     - Tab **Discount & Margin (B02):** Heatmap / Grouped bar `Discount Bucket × Category` đối chiếu `Profit Margin` và `Loss Line %`, kèm ghi chú bắt buộc: *"Quan sát tương quan — chưa chứng minh quan hệ nhân quả; currency & cost scope ở trạng thái provisional"*.
- **Hành động & Cách kiểm chứng:** Đề xuất Commercial/Finance rà soát ngưỡng chiết khấu ở các ô `category × market` có `discount > 40%` và margin âm sâu; kiểm chứng bằng dữ liệu chi phí thực tế (COGS/shipping) hoặc thử nghiệm A/B giới hạn discount.

---

### CS06 · Commercial Case Study B03: Tập trung danh mục (Pareto) & Dịch chuyển Product Mix

- **Câu hỏi kinh doanh:** Bao nhiêu % `product_code` tạo ra 80% doanh thu/lợi nhuận? Những mã nào kéo lỗ nhiều nhất và cơ cấu danh mục thay đổi thế nào qua các năm 2020–2023?
- **Luồng xuyên tầng:**
  1. **Raw → Silver:** `silver_products` giữ nguyên `product_code` (28.356 mã, không gộp mã trùng tên), chuẩn hóa `product_name`, `category`, `subcategory`.
  2. **Gold:** `mart_product_performance` (`month × product_code`, 39.652 dòng trên snapshot thật), bảo toàn cả mã `product_code` orphan (`product_name IS NULL`).
  3. **dbt Analyses (`T03`):** `b03_product_mix_concentration.sql` tính cumulative share (Pareto 80/20) theo `sales` và `profit`, top 10 mã tạo lãi / top 10 mã gây lỗ theo từng `category`, và tỷ trọng `category` theo năm (không cộng `order_count` xuyên nhiều sản phẩm).
  4. **Báo cáo & Streamlit (`T03`, `T05`):**
     - Tab **Product Mix (B03):** Biểu đồ Pareto mức tập trung danh mục, bộ lọc `Year / Category / Subcategory`, bảng **Top Profit Drivers** vs **Top Loss Makers** hiển thị cả `product_code` lẫn `product_name`, kèm caveat: *"Xếp hạng theo source `product_code`; chưa có dữ liệu tồn kho nên không tự kết luận tăng/giảm nhập hàng"*.

---

### CS07 · Commercial Case Study B04: Xu hướng tháng & Tăng trưởng YoY chống bẫy tháng khuyết

- **Câu hỏi kinh doanh:** Doanh thu và lợi nhuận biến động theo mùa vụ/tháng ra sao trong giai đoạn `2020-01-01..2023-12-31`, và nhóm `market`/`segment` nào đóng góp chính vào phần tăng trưởng (hoặc sụt giảm) YoY?
- **Luồng xuyên tầng:**
  1. **Raw → Silver → Gold:** `mart_monthly_performance` (`month × market × segment`, 721 dòng) kết hợp `gold.dim_date` (`T02`, calendar spine liên tục từ tháng đầu đến tháng cuối của snapshot).
  2. **dbt Analyses (`T03`):** `b04_monthly_trend_yoy.sql` `LEFT JOIN` `mart_monthly_performance` vào `dim_date` theo đúng `prev_year_month_start` (đúng tháng năm trước):
     - Tháng không có baseline năm trước (năm 2020 hoặc nhánh mới xuất hiện) → `yoy_sales_growth = NULL` (không dùng `LAG(sales, 12)` gây lệch kỳ khi thiếu tháng, không tự fill `0` cho tháng thiếu dữ liệu).
     - Tính đóng góp thay đổi (`delta_sales`, `delta_profit`) theo từng `market` và `segment` sao cho tổng phần đóng góp khớp 100% tổng biến động toàn sàn.
  3. **Báo cáo & Streamlit (`T03`, `T05`):**
     - Tab **Monthly Trend (B04):** Biểu đồ chuỗi thời gian `Sales / Profit` theo tháng + đường `YoY %` (hiển thị rõ khoảng trống `NULL` năm 2020), biểu đồ waterfall/stacked bar đóng góp tăng trưởng theo `Market` và `Segment`, kèm badge phạm vi ngày `min_order_date .. max_order_date` lấy từ `mart_pipeline_metadata`.
- **Fixture chứng minh:** Synthetic fixture cố tình xóa toàn bộ giao dịch của 1 tháng bất kỳ (ví dụ `2022-05`) → kiểm chứng `b04_monthly_trend_yoy.sql` trả `yoy_sales_growth = NULL` cho `2023-05` thay vì lấy nhầm `2022-04` làm baseline.

