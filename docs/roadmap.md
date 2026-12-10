# Kiểm toán vấn đề hiện tại & Kế hoạch triển khai chi tiết (C5 → C7)

> Cập nhật **2026-12-10** (đối chiếu code thực tế trên nhánh `dev-raw-bronze-quality` tại commit `718934c`).
> Tài liệu này giữ vai trò **kế hoạch tác vụ cụ thể cho phần còn lại**, đồng bộ với hai plan chuẩn trong [docs/plans/business-questions.md](plans/business-questions.md) và [docs/plans/raw-to-gold.md](plans/raw-to-gold.md) (không tạo thêm file plan trùng lặp trong `docs/plans/`).

---

## 1. Kiểm toán các vấn đề còn tồn tại (Audit 2026-12-10)

Pipeline đã hoàn thành và kiểm chứng sạch **C0–C4** (4 raw tables, 4 Bronze views, 5 Silver views, 5 Gold tables có enforced contracts & 0 PII, 136 dbt tests, `lineage.json`, independent raw→Gold DQ audit và 27 nhóm synthetic fixture). Tuy nhiên, đối chiếu trực tiếp repo cho thấy vẫn còn **5 nhóm vấn đề (10 điểm cụ thể)**:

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
