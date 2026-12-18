# Plan raw → Gold · contracts, clean, macros và tests

> Cập nhật 07/12/2026: đã triển khai và kiểm chứng đầy đủ raw → Bronze → Silver → Gold (14 models, 136 dbt tests, lineage verification, independent raw→Gold DQ audit và 27 nhóm fixture). `int_orders_aggregated`/`fct_orders` tạm hoãn theo order gate do phát hiện 11 `order_id` (35 dòng) có >1 `customer_id` trên snapshot thật (được công bố động trong `gold.mart_data_quality`). Đây là plan kỹ thuật duy nhất, đi cùng [business-questions.md](business-questions.md); evidence 24/10, 06/12 và 07/12 được giữ riêng ở mục 10.

Đọc thêm [đối chiếu VN_commerce và quyết định tối ưu](#comparison). Đọc theo thứ tự: [trạng thái](#status) → [yêu cầu](#requirements) → [raw](#raw) → [Bronze](#bronze) → [macros](#macros) → [Silver](#silver) → [Gold](#gold) → [test matrix](#tests) → [cách chạy/checkpoint](#run). [Evidence](#evidence) giữ các kết quả ngày 24/10/2026.

<a id="learning-path"></a>
## Lộ trình học ELT trong 8 buổi

**Đích cuối** là tự làm lại một pipeline nhỏ từ dữ liệu giả lập, chứng minh số liệu đúng khi chạy lại hoặc gặp lỗi, rồi dùng cùng cách kiểm tra để trả lời B01 trên Gold. Bạn cần giải thích được một dòng bán hàng đi qua những đâu và điều gì có thể khiến đề xuất kinh doanh thay đổi.

Mỗi buổi dự kiến 60–90 phút. Dành 10 phút dự đoán kết quả, 40–60 phút tự làm và phần còn lại kiểm tra, ghi lại lỗi. Các ô dưới đây theo dõi **kỹ năng tự thực hiện**. [Nghiệm thu hiện có](#foundation-acceptance) chỉ mô tả phiên bản đã chạy đến Gold. Phân tích C5, phát hành Gold và DAG Airflow vẫn là việc phía trước.

### Buổi 1–2 · Từ quyết định đến dữ liệu nguồn

- [ ] **1. Viết câu hỏi trước khi viết SQL.** Làm [bài B01 với 3 dòng giả lập](business-questions.md#insight-lab). Vẽ đường đi của `row_id` từ CSV tới báo cáo. Ghi khóa và ý nghĩa một dòng của `customer`, `product`, `region`, `ecom_sales`. Đạt khi giải thích được vì sao một đơn có thể có nhiều dòng và vì sao không được lấy trung bình margin từng dòng.
- [ ] **2. Dựng nguồn bằng Docker và PostgreSQL.** Đọc [runbook](../docker.md), [khai báo kiểu](../../ingestion/sources/table_contracts.py) và [bootstrap](../../scripts/bootstrap/load_csv.py). Trên môi trường thử riêng, tạo 4 CSV nhỏ theo contract, nạp trong một transaction rồi thử lại cùng đầu vào. Đạt khi lần hai không nhân bản dữ liệu, một batch lỗi được rollback và bạn chỉ ra được đâu là image, container, volume, quyền bootstrap và quyền đọc.

### Buổi 3–4 · Tự viết phần Python Extract và Load

- [ ] **3. Extract từ PostgreSQL.** Viết vòng lặp đọc theo lô bằng Python với cursor giả trước, sau đó thay bằng reader của DB thử. Với 5 dòng và kích thước lô 2, hãy dự đoán số lần ghi, kích thước từng lô và kết quả khi nguồn rỗng. Đối chiếu với `extract_tables` trong [loader](../../ingestion/loaders/postgres_to_duckdb.py). Đạt khi ghi đúng 3 lô 2–2–1, không ghi lô rỗng và giải thích được vì sao 4 bảng thật dùng chung một transaction chỉ đọc `REPEATABLE READ`.
- [ ] **4. Load vào DuckDB raw.** Viết hàm nhận một lô, kiểm tra số cột, giữ đúng cặp khóa–giá trị, kiểu tiền, null và thêm thông tin lần trích xuất. So với `write_batch`. Thử một lô sai số cột và một lô có cả cột toàn null. Đạt khi dữ liệu hợp lệ mở lại được ở chế độ chỉ đọc, khóa, số dòng, null và tổng tiền khớp nguồn, còn lần lỗi không thay bản tốt trước đó.

**Điểm cần tự giải thích** · Chia lô giúp giới hạn bộ nhớ. Pipeline vẫn đọc toàn bộ snapshot, chưa cần watermark hoặc lookback. `order_date` là ngày kinh doanh kiểu DATE, dùng để nhóm tháng. `_extracted_at` là thời điểm trích xuất theo UTC. Cùng đầu vào có thể sinh `_extraction_id` mới mà số liệu nghiệp vụ vẫn giống nhau.

### Buổi 5–6 · Dùng dbt để biến đổi và kiểm chứng

- [ ] **5. Viết lại đường đi của sales.** Trong bản thực hành biệt lập, dùng `source()` cho raw và `ref()` giữa các model. Tạo [Bronze](#bronze) giữ nguyên dòng, [Silver](#silver) chuẩn hóa nhãn và nối dimension, rồi [Gold](#gold) gồm fact theo `row_id` và mart theo tháng × market × segment. Đạt khi tự viết được một macro chia an toàn, giữ được dòng thiếu product và phát hiện được trường hợp join làm nhân đôi sales.
- [ ] **6. Chứng minh pipeline đúng.** Dự đoán kết quả trước khi chạy [fixture offline](../docker.md#offline-dbt). Thử trùng khóa, thiếu dimension và chuyển profit giữa hai nhóm mà tổng toàn bảng giữ nguyên. Đạt khi lần lượt chặn trùng khóa, giữ dòng kèm cờ unknown và bắt sai lệch theo nhóm. Đọc [runner](../../scripts/dbt_tasks.py) để chỉ ra test nào chạy, lúc nào đổi con trỏ build, và vì sao build lỗi không được thay bản trước.

### Buổi 7–8 · Đưa kết quả tới người dùng và học điều phối

- [ ] **7. Trả lời B01.** Viết SQL trên một bản Gold được phép đọc, ghi snapshot, phạm vi, kết quả đối soát và bản đề xuất một trang theo [bài thực hành insight](business-questions.md#insight-lab). Đạt khi người khác chạy lại ra cùng số và hiểu nên kiểm tra nhóm nào trước, hoặc vì sao chưa đủ bằng chứng để chọn. Sau B01, luyện lần lượt B02–B04.
- [ ] **8. Thiết kế và kiểm thử DAG Airflow.** Dựa vào [hợp đồng Airflow](../airflow-docker.md), phác thảo DAG chạy thủ công với một task `refresh` dùng `BudgetDockerOperator` trên platform chung. Mô phỏng task bằng dữ liệu giả, từ extract → đóng kết nối DuckDB → dbt → đối soát → phát hành Gold. Giữ một writer xuyên suốt, bootstrap nằm ngoài DAG. Đạt phần thiết kế khi giải thích được retry sau lỗi giữa chừng và chứng minh bản đọc cũ vẫn dùng được trong mô phỏng. Chỉ đánh dấu đã vận hành khi có lệnh refresh, cơ chế phát hành, DAG thật và bằng chứng chạy lại trong cửa sổ được phép.

### Bài cuối khóa · Tự làm lại mà không nhìn lời giải

1. Tạo bộ dữ liệu thử 4 bảng, gồm nhiều dòng chung đơn, một khóa sản phẩm không khớp và một dòng lỗ. Ghi trước kết quả mong đợi. Giữ bài thử tách khỏi DB và volume dùng chung.
2. Tự viết lại đoạn Python đọc và nạp theo lô, một nhánh dbt từ raw tới mart và ít nhất một test phát hiện sai số theo nhóm. Chỉ sau lần thử đầu mới đối chiếu code repo hoặc nhờ AI review. Giải thích được đầu vào, đầu ra và đường xử lý lỗi của từng hàm.
3. Demo ba lần chạy gồm lần đầu, chạy lại cùng dữ liệu, và lần cố ý gây lỗi trước khi cập nhật bản đọc. Nộp sơ đồ, code, bảng đối soát, thiết kế DAG và bản phân tích B01. Ghi riêng phần đã chạy thật, mô phỏng và chưa chạy.

<a id="status"></a>
## 1. Hiện trạng và flow

```text
4 CSV → Python bootstrap một lần → PostgreSQL e_commerce.*
                                      ↓ Python full consistent snapshot
                                DuckDB raw.*
                                      ↓ source('raw', ...)
                                bronze.bronze_*       [4 views đã kiểm]
                                      ↓ ref('bronze_*')
                                silver.silver_*/int_* [5 views đã kiểm; order roll-up hoãn do order gate]
                                      ↓ ref(...)
                                gold.fct_*/mart_*     [5 tables có enforced contracts đã kiểm]
                                      ↓ 136 tests + lineage + DQ audit
                                Gold release → SQL / Streamlit [chưa triển khai]
```

| Đầu ra | Trạng thái kiểm chứng |
| --- | --- |
| Bootstrap CSV → PostgreSQL + ledger; retry | Đã chạy, tổng 100.889 dòng; retry skipped, không reset nguồn |
| PostgreSQL → DuckDB raw | Đã chạy full snapshot; hash/count/null/totals/lineage và read-only reopen đạt |
| 4 Bronze views + extraction_lineage macro | Đã build và đối soát raw ↔ Bronze; không mất/thừa/thay dữ liệu |
| normalize_label / safe_ratio | Đã sửa tên file `normalize_label.sql`; đã kiểm behavioral fixtures |
| 5 Silver views + `silver/schema.yml` | **Đã build và kiểm chứng 07/12** (`silver_customer`, `silver_products`, `silver_region`, `silver_ecom_sales`, `int_order_lines_enriched`); `int_orders_aggregated` hoãn do order gate |
| 5 Gold tables + enforced contracts + `gold/schema.yml` | **Đã build và kiểm chứng 07/12** (`fct_order_lines`, `mart_monthly_performance`, `mart_product_performance`, `mart_data_quality`, `mart_pipeline_metadata`, không có 5 cột nhạy cảm bị chặn, vẫn giữ customer_id); `fct_orders` hoãn do order gate |
| dbt source/model/DQ tests + lineage | **136 tests đạt trên snapshot thật 07/12; lineage `raw → bronze → silver → gold` verified; 27 nhóm fixture đạt** |
| Guarded raw → Gold build/test | Đã có `DbtBuild`/`DbtTest` full-DAG + `lineage.json` + independent DQ audit; chưa có combined extract-to-publish hoặc Gold serving release |
| SQL analyses, Streamlit, DAG Airflow, CDC | Chưa triển khai; là các mốc C5–C7 tiếp theo |

Trong toàn plan dùng đúng tên models thực **bronze_customer, bronze_product, bronze_region, bronze_ecom_sales**. Không còn dùng tên ví dụ brz_* hoặc brronze_ecom_sales. Các đoạn ghi “mẫu” cần bạn tạo và kiểm chứng, không phải file đã tồn tại.

<a id="requirements"></a>
## 2. Các yêu cầu chủ đạo

1. **Business dẫn đường:** gắn model/analysis với B01–B06; chốt grain, unit/currency, sales/profit semantics, order scope và null policy trước metric liên quan. Không suy net profit/gross sales hoặc causal discount từ tên cột.
2. **Ownership:** Python chỉ ghi raw; dbt đọc source raw và tạo Bronze/Silver/Gold. Bronze là explicit pass-through views; Silver clean/joins; Gold facts/marts có grain rõ.
3. **Không làm mất dữ liệu âm thầm:** không DISTINCT/dedup tùy ý, inner join drop orphan, trim/lower mã định danh một phía hoặc thay null tiền bằng 0. Conflict cần fail/quarantine có audit.
4. **Giữ kiểu và lineage:** tiền DECIMAL, không FLOAT; giữ _extraction_id/_extracted_at/_source_table. Không thay timestamp extraction bằng current_timestamp lúc dbt build.
5. **Tests có ý nghĩa:** unique + not_null trên đúng key; null/range/accepted_values theo contract, đối soát keys/nulls/totals trước/sau join và roll-up. Không test mọi cột not_null hoặc profit >= 0.
6. **Fail/warn rõ ràng:** sai PK/schema/precision, fan-out hoặc lệch totals block bước tiếp theo. Orphan đã biết giữ/report; warning/threshold chỉ khi có policy được review. Chưa chốt semantics thì block metric bị ảnh hưởng hoặc ghi provisional và scope rõ.
7. **Runtime đúng platform:** reuse services và ecom/refresh; manual scheduler OFF, kiểm live budget; một writer lock xuyên extract → dbt → reconcile → publish; đóng loader connection trước dbt. Không sửa registry/service/WSL để né limit.
8. **Serving an toàn:** Streamlit chỉ đọc immutable Gold release đã kiểm, không mở build candidate. Gold-only chưa tự bảo đảm privacy: review columns/grain; không đưa email/tên/customer rows private vào public report.
9. **Full snapshot trước:** mỗi extract tạo candidate mới, Gold ban đầu rebuild từ toàn snapshot. Chưa cần watermark/lookback/incremental. Airflow chạy theo lịch vẫn có thể là full snapshot batch.

### Tree triển khai

```text
ingestion/loaders/postgres_to_duckdb.py     # ĐÃ CÓ: raw loader
scripts/Invoke-Dev.ps1 + environment.py     # ĐÃ CÓ: environment/bootstrap/extract/DbtBuild/DbtTest
scripts/dbt_tasks.py                       # ĐÃ CÓ: guarded raw→Gold runner + lineage + DQ audit
dbt/
├── models/
│   ├── raw/sources.yml                    # ĐÃ CÓ: keys/required fields/snapshot tests
│   ├── bronze/bronze_{customer,product,region,ecom_sales}.sql  # ĐÃ CÓ
│   ├── bronze/schema.yml                  # ĐÃ CÓ: keys/exact rows/column types
│   ├── silver/silver_{customer,products,region,ecom_sales}.sql # ĐÃ CÓ (đã kiểm 07/12)
│   ├── silver/int_order_lines_enriched.sql # ĐÃ CÓ (đã kiểm 07/12)
│   ├── silver/int_orders_aggregated.sql    # HOÃN (order header conflict trên snapshot thật)
│   ├── silver/schema.yml                  # ĐÃ CÓ (đã kiểm 07/12)
│   ├── gold/fct_order_lines.sql           # ĐÃ CÓ (enforced contract, customer_id nội bộ)
│   ├── gold/fct_orders.sql                # HOÃN (chờ xử lý order header conflict)
│   ├── gold/mart_product_performance.sql, mart_monthly_performance.sql # ĐÃ CÓ
│   ├── gold/mart_data_quality.sql, mart_pipeline_metadata.sql          # ĐÃ CÓ
│   └── gold/schema.yml                    # ĐÃ CÓ: enforced contracts + data tests
├── macros/generate_schema_name.sql        # ĐÃ CÓ; model schemas bronze/silver/gold
├── macros/extraction_lineage.sql          # ĐÃ CÓ
├── macros/normalize_label.sql, safe_ratio.sql # ĐÃ CÓ (đã kiểm fixtures)
├── tests/generic/{same_rows_as,same_projection_as,same_column_types_as,snapshot_matches_receipt,unique_combination}.sql # ĐÃ CÓ
├── tests/{bronze_control_totals,silver_gold_control_totals,gold_quality_reconciliation}.sql # ĐÃ CÓ
└── analyses/                              # B01–B06/Q01–Q15 (C5, chưa triển khai)
analysis/reports/                          # Evidence và insight đã rà PII
```

Không cần tạo tất cả files/marts cùng lúc. Source DDL được sinh từ typed contract, không duy trì DDL song song. Xem [Docker runbook](../docker.md) cho operations; [architecture](../architecture.md) cho topology.

<a id="raw"></a>
## 3. Raw · bootstrap và snapshot contract

| Nguồn | Raw / Bronze tương ứng | Key | Baseline rows |
| --- | --- | --- | ---: |
| customer.csv | raw.customer / bronze.bronze_customer | customer_id | 17.415 |
| product.csv | raw.product / bronze.bronze_product | product_code | 28.356 |
| region.csv | raw.region / bronze.bronze_region | region_code | 3.828 |
| ecom_sales.csv | raw.ecom_sales / bronze.bronze_ecom_sales | row_id | 51.290 |

100.889 dòng (~8,76 MiB CSV) là baseline đã kiểm, **không hardcode làm row-count target cho mọi snapshot**. Sales line không phải order. Baseline có 124 customer.gender null, sales orphan customer=0/product=2/region=2; các tập orphan có thể chồng nhau.

- CSV headers/keys được kiểm trong [csv_contracts.py](../../ingestion/sources/csv_contracts.py); types, required fields, schema signature và stats trong [table_contracts.py](../../ingestion/sources/table_contracts.py).
- Dates ISO YYYY-MM-DD; quantity BIGINT; income/sales/profit NUMERIC(20,2), discount NUMERIC(9,6), tọa độ NUMERIC(12,6). DuckDB giữ DECIMAL tương ứng. Khóa text giữ nguyên; chuỗi rỗng/NULL chỉ thành null khi contract cho phép.
- [Bootstrap](../../scripts/bootstrap/load_csv.py): owner non-admin, validate payload/hash/Decimal/date, PG transaction + advisory lock bao quanh tạo bốn bảng/COPY/reconcile/ledger. Lỗi rollback cả bốn; cùng baseline skip, input/schema khác fail; không DROP/TRUNCATE hoặc reset OLTP changes.
- [Extractor](../../ingestion/loaders/postgres_to_duckdb.py): reader non-admin, một REPEATABLE READ READ ONLY transaction cho bốn bảng, named cursors fetchmany(1000). Giữ Decimal/date, đối chiếu toàn business-value hash theo PK, rows/nulls/totals và lineage; commit/đóng writer rồi mở read-only. Lỗi chỉ cleanup candidate của lần thử và ghi failed receipt.

```python
# Trích ý chính ingestion/loaders/postgres_to_duckdb.py; đã có implementation.
with pg.transaction():
    pg.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
    guard_pg_identity(pg, 'ecom_reader')
    # Bốn bảng + thống kê trong cùng transaction; fetchmany(1000) -> raw writer.
```

fetchmany(1000) là chunk đọc, không phải watermark. Raw là typed source snapshot, không phải bản byte-for-byte của CSV. Receipt `validated_raw` / `storage_schema: raw` mới dùng được với raw source YAML. Candidate `validated_bronze` cũ và DataGrip inspection copy không tự migrate.

### Full snapshot, batch và incremental

Luồng hiện tại là **batch full snapshot**, dù chạy manual hay Airflow. Mỗi lần đọc đủ PostgreSQL hiện tại vào file mới; Bronze/Silver views đọc file đó, Gold rebuild. Vì không chỉ chọn phần thay đổi nên chưa cần watermark/lookback. Full extraction lần sau phản ánh source updates/deletes hiện tại; không tự tạo lịch sử thay đổi/SCD.

Chỉ thiết kế incremental khi có nhu cầu và nguồn change tracking đáng tin: updated_at/tie-breaker hoặc CDC offset, delete handling, overlap/dedup, transactional checkpoint và replay. Lookback có giới hạn, không bắt được mọi update quá cũ. order_date và extraction_id không phải cursor đáng tin để bắt sửa đơn cũ. PG snapshot token phục vụ audit, không phải backup mở lại sau transaction; CSV chỉ tái lập baseline, lịch sử sau OLTP changes cần PG backup/change journal.

<a id="bronze"></a>
## 4. Bronze · phần đã viết và việc cần hoàn thiện

`dbt_project.yml` đang đặt folder bronze: schema bronze, materialized view; silver view; gold table. `generate_schema_name` giữ ba tên đó, cho phép dbt_test__audit chỉ với test nodes, chặn model ghi raw. Không đặt unique_key config thay cho unique test.

**Tham chiếu file đã có:** `dbt/models/bronze/bronze_ecom_sales.sql`:

```sql
-- Một row_id, giữ nguyên values và extraction lineage.
select
    row_id, order_id, order_date, customer_id, segment, region_code,
    product_code, quantity, sales, discount, profit,
    {{ extraction_lineage() }}
from {{ source('raw', 'ecom_sales') }}
```

Ba models còn lại giữ explicit source columns và lineage, cùng grain/key ở mục 3. Không JOIN/WHERE/DISTINCT trong pass-through Bronze. Product đã giữ product/category/subcategory gốc; chuẩn hóa nhãn làm tại Silver.

**Đã hoàn thiện ngày 06/12:** raw sources.yml, bronze/schema.yml, ba generic tests và bronze_control_totals.sql. Có 35 dbt tests kiểm keys/required fields, snapshot lineage, exact rows, column types/precision và control totals; đã chạy đạt trên bản sao snapshot thật. Orphans được giữ nguyên, không thêm strict relationships test làm fail baseline hợp lệ.

<a id="macros"></a>
## 5. Clean, chuẩn hóa và macros

### Quy tắc dữ liệu theo nhóm cột

| Nhóm | Xử lý dự kiến | Cách kiểm và giới hạn |
| --- | --- | --- |
| IDs | Giữ source text; map chỉ khi có policy áp dụng cả hai phía FK | Key sets/uniqueness; không lower/trim/dedup tự ý |
| Product/category/segment/geography labels | Trim; blank → null; đổi tên cột có docs | Test normalized value, null coverage; không gộp mã chỉ vì nhãn giống nhau |
| Enums như gender/marital_status | Profile rồi dùng mapping reference được duyệt; giữ unmapped flag | accepted_values chỉ sau chốt domain; không tự đoán enum/điền giới tính thiếu |
| Date/numeric | Raw đã typed; cast thêm chỉ có lý do; không mất precision | Invalid/overflow phải fail hoặc flag/quarantine theo criticality; date/birth/order rules cần contract |
| Missing money / ratios | Giữ null khác zero; sum/ratio trên population đã định nghĩa | Missing-money count; denominator zero trả null; không lấy AVG margin làm tổng margin |
| Duplicate keys | Fail hoặc quarantine có audit, giữ conflicting evidence | Không lấy ROW_NUMBER tùy ý; raw PK không thay downstream tests |
| Orphans | LEFT JOIN + 3 unknown flags, giữ source key và sales | Count/value coverage theo receipt/extraction; không strict FK rồi drop dữ liệu |
| PII | Private build, reports/serving chỉ fields cần thiết | Không log rows/email/tên; Gold phải rà privacy trước publication |

**Macro đã có — `dbt/macros/extraction_lineage.sql`:**

```sql
{% macro extraction_lineage() -%}
    _extraction_id,
    _extracted_at,
    _source_table
{%- endmacro %}
```

**Chuẩn hóa nhãn bằng `dbt/macros/normalize_label.sql`**

```sql
{% macro normalize_label(expression) -%}
    nullif(trim({{ expression }}), '')
{%- endmacro %}
```

Dùng cho nhãn với SQL expression do developer viết, ví dụ 'product'; không nhận SQL từ user/API và không dùng mặc định cho IDs. LOWER/UPPER, regex collapse spaces hay mapping country/category chỉ thêm sau profiling vì có thể đổi ý nghĩa.

**Chia an toàn bằng `dbt/macros/safe_ratio.sql`**

```sql
{% macro safe_ratio(numerator, denominator) -%}
    ({{ numerator }}) / nullif(({{ denominator }}), 0)
{%- endmacro %}
```

Ví dụ `{{ safe_ratio('sum(profit)', 'sum(sales)') }}`; denominator zero/null cho metric null, không tự 0%. Chỉ gọi profit margin sau khi chốt units và missing-money scope. Macro giảm lặp SQL, không thay việc xác nhận metric.

### Safe cast/date khi thực sự có input text mới

**Mẫu fragment cho Silver sau này**, không áp lại hàng loạt lên raw hiện đã typed:

```sql
-- Ví dụ cột raw_date_text mới trong tương lai; hiện không tồn tại trong 4 nguồn.
select
    raw_date_text,
    try_cast(raw_date_text as date) as parsed_date,
    raw_date_text is not null
        and try_cast(raw_date_text as date) is null as is_invalid_date
from future_text_input
```

TRY_CAST trả null khi không cast được; phải đếm/flag lỗi và test. Nếu critical field không được phép sai, fail gate thay vì âm thầm nuốt null. Không coi cast thành công là đủ: numeric casts vẫn có thể làm tròn; loader hiện reject input vượt precision thay vì làm tròn tiền. Không tạo macro safe_cast chung chỉ để che contract violations.

<a id="silver"></a>
## 6. Silver · staging và enrichment

### Plan thực hành Silver sau checkpoint raw/Bronze

| Thứ tự | Files / công việc | Nghiệm thu |
| --- | --- | --- |
| S1 | silver_products.sql, silver_ecom_sales.sql; sửa catgory → category; fixture normalize_label/safe_ratio | Trim/blank → NULL đúng rule; không đổi IDs, date, tiền, precision, lineage hoặc số dòng |
| S2 | silver_customer.sql, silver_region.sql; descriptions/tests trong silver/schema.yml | Đủ bốn staging models; giữ null, coordinates và PII private; không tự đoán enums hoặc trim keys |
| S3 | int_order_lines_enriched.sql; unique dimension tests trước LEFT JOIN | Một row_id; không mất/nhân sales; keys/finance/lineage khớp staging; ba unknown flags dựa trên lookup keys, đối soát với cùng raw snapshot |
| S4 | Profiling SQL và ghi contract trong business-questions.md | Date coverage, discount/quantity domain, sales/profit/currency, product identity và order scope được xác minh hoặc ghi rõ open/provisional |
| S5 | order_header_consistency test rồi int_orders_aggregated.sql, chỉ khi order gate đạt | Mỗi order key có headers nhất quán; missing-money eligibility rõ; roll-up đối soát line facts; không dùng MIN/MAX để che conflict |

S1–S4 đã triển khai. Các model và test cùng chạy trong bản sao DuckDB riêng. S5 chờ quyết định xử lý xung đột header.

### Bốn staging models

Bốn staging view giữ tiền và mã nguồn nguyên bản. `int_order_lines_enriched` ghép ba chiều theo khóa và báo các dòng không khớp. Silver và Gold đã bật trong dbt_project.yml.

| File cần viết | Grain | Nội dung |
| --- | --- | --- |
| dbt/models/silver/silver_ecom_sales.sql | row_id | Giữ keys/date/finance/lineage; chuẩn hóa segment label theo policy |
| dbt/models/silver/silver_products.sql | product_code | product → product_name; normalize labels; giữ product_code |
| dbt/models/silver/silver_customer.sql | customer_id | Chuẩn hóa thuộc tính được duyệt, giữ null và unmapped flags; PII private |
| dbt/models/silver/silver_region.sql | region_code | Chuẩn hóa city/state/country/region/market labels; giữ coordinates/keys |

**Mẫu — `dbt/models/silver/silver_products.sql`:**

```sql
select
    product_code,
    {{ normalize_label('product') }} as product_name,
    {{ normalize_label('category') }} as category,
    {{ normalize_label('subcategory') }} as subcategory,
    {{ extraction_lineage() }}
from {{ ref('bronze_product') }}
```

**Mẫu — `dbt/models/silver/silver_ecom_sales.sql`:**

```sql
select
    row_id, order_id, order_date, customer_id,
    {{ normalize_label('segment') }} as segment,
    region_code, product_code, quantity, sales, discount, profit,
    {{ extraction_lineage() }}
from {{ ref('bronze_ecom_sales') }}
```

Customer/region làm tương tự, explicit columns; không cast lại tiền/date khi type đã đúng. Viết descriptions và column-level tests ở `dbt/models/silver/schema.yml`. Các nhãn thay đổi đúng rule nên **không** dùng exact-value test toàn cột giữa raw và Silver; dùng kiểm projection giữ nguyên cho keys/finance/lineage và test riêng giá trị normalized.

### Join bảo toàn sales

**Mẫu — `dbt/models/silver/int_order_lines_enriched.sql`**, sau khi đủ bốn stg và dimension keys unique:

```sql
select
    s.*,
    p.product_name, p.category, p.subcategory,
    r.country, r.market,
    c.customer_id is null as is_unknown_customer,
    p.product_code is null as is_unknown_product,
    r.region_code is null as is_unknown_region
from {{ ref('silver_ecom_sales') }} s
left join {{ ref('silver_products') }} p on s.product_code = p.product_code
left join {{ ref('silver_region') }} r on s.region_code = r.region_code
left join {{ ref('silver_customer') }} c on s.customer_id = c.customer_id
```

Flag dựa trên lookup key, không phải nhãn: product_name null của product hợp lệ khác product_code không match. Giữ source product/region/customer codes kể cả khi orphan; unknown flag phải khớp receipt của snapshot, không hardcode 2. Không lấy tên/email customer vào enrichment nếu câu hỏi chưa cần.

### Order grain trước roll-up

`dbt/models/silver/int_orders_aggregated.sql` chỉ viết sau xác nhận scope order_id. Nếu global order_id được xác nhận thì order_key có thể chính là order_id; nếu không, dùng bộ business fields đã xác minh và kiểm không collision. Không tự ghép order_id+customer_id để che header conflict.

Trước roll-up kiểm mỗi order key có một customer/date/segment theo contract. Region chỉ ép single-value nếu được chọn làm thuộc tính cấp đơn; không suy từ grain dòng. Nếu conflict, fail hoặc quarantine với excluded coverage, không MIN/MAX chọn đại header.

Output dự kiến: order_key, validated headers, line_count, quantity, sales_total, profit_total, missing-money counts, is_financial_complete và extraction_id. Missing money phải được gắn cờ; không tính loss-order rate/AOV trên đơn chưa đủ điều kiện mà không công bố eligibility.

<a id="gold"></a>
## 7. Gold · facts/marts gắn business questions

### Plan Gold và phân tích theo từng đầu ra

| Thứ tự | Files dự kiến | Grain / điều kiện nghiệm thu |
| --- | --- | --- |
| G1 | gold/fct_order_lines.sql + gold/schema.yml | Một row_id; giữ measures và unknown/missing flags; unique/not_null, types, lineage, row/value/totals reconciliation với enrichment; không đưa customer PII không cần thiết |
| G2 | mart_monthly_performance.sql, mart_product_performance.sql | Tháng và tháng × product_code; chỉ cộng trong unit/currency/scope hợp lệ; grain/composite tests, missing-money coverage, ratio-of-sums, đối soát facts; thiếu kỳ không tự thành zero |
| G3 | mart_data_quality.sql, mart_pipeline_metadata.sql | Một extraction_id; counts/unknowns/missing tiền khớp facts/raw receipt, min/max order_date, source snapshot và build time; không gọi metadata là business insight |
| G4 | fct_orders.sql, sau đó customer/RFM/basket nếu đủ điều kiện | Order scope/header, observation window và product identity phải đạt; chưa đạt thì giữ P2, không chế khóa hoặc ngưỡng để có kết quả |
| G5 | dbt/analyses/ cho B01–B04, analysis/reports/ | Query facts/marts; ghi metric/grain/đơn vị/kỳ/population, extraction/code/run evidence, findings và hành động có thể kiểm chứng; dbt build không tự chạy analyses |

Mỗi Gold table có enforced column contract sau khi schema ổn định, kèm semantic tests riêng; fixtures gồm null tiền, denominator zero, duplicate dimension, orphan, partial month và order header conflict. Runner đã kiểm tra cả năm bảng Gold. Chỉ sau Gold/insight P1 mới triển khai Gold-only publish và Streamlit: allowlist models/columns, privacy review, read-only reopen, atomic activation; lỗi giữ release tốt cũ. Con trỏ build riêng hiện tại không phải Gold serving release.

Gold materialized table ban đầu rebuild toàn bộ trong private candidate; không incremental/merge theo timestamp trong MVP. Dimensions chỉ tạo khi cần dùng lại, không copy mọi cột PII từ Bronze.

| Model dự kiến | Grain / câu hỏi | Contract chính |
| --- | --- | --- |
| fct_order_lines | row_id; B01–B04 | Giữ đủ sales lines, keys/finance/unknowns; đối soát Silver |
| fct_orders | order_key; B01/B02/B04/B05 | Header và order scope đã qua gate; totals/eligible order count khớp line roll-up |
| dim_products, dim_regions, dim_customers, dim_date | Một dimension key/date khi cần | Keys unique, lookup policy, current-state semantics, PII review |
| mart_product_performance | month × product_code cho mẫu MVP; B03 | Contribution/totals; product identity; không gộp mã theo tên |
| mart_monthly_performance | month × market × segment; B04 | Calendar/period coverage, ratio of sums; unknown market/segment được giữ |
| mart_customer_rfm, order-history models | customer × as_of_date; B05/P2 | Fixed window/as-of, scoring/ties, không future leakage |
| order-product bridge, mart_market_basket | order × product; rồi ordered product pair × window; B06/P2 | Distinct products/order, không self-pair; đủ support và đúng denominator |

**Mẫu — `dbt/models/gold/fct_order_lines.sql`:**

```sql
select
    row_id, order_id, order_date,
    customer_id, product_code, region_code,
    segment, country, market, product_name, category, subcategory,
    quantity, sales, discount, profit,
    is_unknown_customer, is_unknown_product, is_unknown_region,
    {{ extraction_lineage() }}
from {{ ref('int_order_lines_enriched') }}
```

customer_id là identifier cần bảo vệ; fact này ở private build/internal analysis. Publication chỉ chọn models/columns đã review; dashboard public mặc định dùng aggregates, không phát tán raw/customer-level file.

**Mẫu — `dbt/models/gold/mart_monthly_performance.sql`:**

```sql
-- Grain month x market x segment. Hiện chỉ có line_count, không gọi là orders.
select
    date_trunc('month', order_date)::date as month,
    market, segment,
    count(*) as line_count,
    sum(quantity) as quantity,
    sum(sales) as sales,
    sum(profit) as profit,
    count(*) - count(sales) as missing_sales_lines,
    count(*) - count(profit) as missing_profit_lines,
    case when count(sales) = count(*) and count(profit) = count(*)
         then {{ safe_ratio('sum(profit)', 'sum(sales)') }}
    end as profit_margin
from {{ ref('fct_order_lines') }}
group by 1, 2, 3
```

SUM(sales/profit) vẫn là tổng giá trị đã quan sát; nếu missing-money counts > 0 thì không trình bày là tổng đầy đủ. Dashboard/analysis phải công bố coverage hoặc block KPI theo contract. Currency chưa rõ thì chưa so tài chính xuyên scope không tương thích.

Product mart tương tự nhưng group theo `month, product_code`, giữ counts/quantity/sales/profit và coverage. Không cộng order_count ở nhiều sản phẩm như tổng distinct orders toàn sàn. AOV/order loss làm từ fct_orders sau order gate, không lấy số sales lines làm số đơn.

Monthly YoY cần date spine và join đúng tháng năm trước; thiếu baseline trả null/flag, tránh LAG trên tập tháng khuyết. Dữ liệu thiếu tháng khác sales thực sự bằng 0, chưa tự COALESCE. RFM/basket chỉ mở rộng khi điều kiện B05/B06 trong [business plan](business-questions.md) đạt.

<a id="tests"></a>
## 8. Test matrix và mẫu triển khai

### Matrix tối thiểu cho từng model

| Nguồn/model | Key / unique grain | Tests riêng và đối soát cần có |
| --- | --- | --- |
| raw.customer / bronze_customer | customer_id unique + not_null | Toàn business values + 3 lineage columns raw ↔ Bronze exact; gender nullable; income precision |
| raw.product / bronze_product | product_code unique + not_null | Exact raw ↔ Bronze; nhãn được null theo contract, không unique product name |
| raw.region / bronze_region | region_code unique + not_null | Exact raw ↔ Bronze; types tọa độ; range chỉ sau rule hợp lệ được duyệt |
| raw.ecom_sales / bronze_ecom_sales | row_id unique + not_null | Required source columns, lineage, exact rows/nulls/quantity/sales/profit; không unique order_id, không profit>=0 |
| silver_customer | customer_id unique + not_null | Key set/count/lineage và values giữ nguyên ngoài fields clean; enum/unmapped/null coverage |
| silver_products | product_code unique + not_null | Key set/count giữ nguyên; product_name/category/subcategory đúng normalize_label; blank/null fixture |
| silver_region | region_code unique + not_null | Key set/count, coordinates/lineage giữ nguyên; mapping geography có audit |
| silver_ecom_sales | row_id unique + not_null | Key/date/finance/lineage projection khớp Bronze; segment clean đúng rule; missing-money/discount profiling |
| int_order_lines_enriched | row_id unique + not_null | Sales projection khớp stg; no fan-out/missing rows; unknown flags khớp actual lookup và receipt |
| int_orders_aggregated | order_key unique + not_null | Header consistency, eligible/excluded populations; line→order count/totals/missing-money coverage |
| fct_order_lines | row_id unique + not_null | Khớp Silver projection; lookup-or-unknown-flag, financial completeness; không strict FK cho orphan hợp lệ |
| fct_orders | order_key unique + not_null | Khớp int_orders_aggregated; totals/order counts/eligibility; loss flag chỉ khi profit đủ dữ liệu |
| dim_products/regions/customers/date nếu tạo | dimension key/date unique + not_null | Business mapping/PII/date coverage; current-state không giả làm SCD lịch sử |
| mart_product_performance | month × product_code unique; month/code required | Qty/sales/profit và counts khớp facts cùng scope; rank/ties/share rules |
| mart_monthly_performance | month × market × segment unique; month required | Ratio of sums, null/unknown buckets; sums/counted lines khớp facts; full/partial period và YoY baseline |
| mart_data_quality (đề xuất) | extraction_id unique + not_null | Counters trong [0, sales_line_count]; reconcile unknown/missing với raw receipt và enrichment; không cộng orphan sets chồng nhau |
| mart_pipeline_metadata (đề xuất) | extraction_id unique + not_null | Source snapshot instant đúng receipt; date min/max và count khớp facts; build time tách event/export time |
| mart_customer_rfm (P2) | customer_id × as_of_date unique + required | Window/as-of, no future rows, scoring/ties; reconcile distinct orders/sales |
| order-product bridge / mart_market_basket (P2) | order×product / ordered pair×window unique | Distinct presence, no self-pair, support/confidence in [0,1], correct N and sample thresholds |

Shared tests: _extraction_id/_extracted_at/_source_table not_null và đúng receipt của candidate; keys không đổi ngoài mapping reviewed. Unknown dimension buckets được phép null ở nhãn/market theo policy và vẫn thuộc totals. accepted_values/ranges chỉ sau profiling/contract; không copy enum từ vài sample. Test severity default error cho integrity gates; warning không phải cách bỏ qua vấn đề chưa có policy.

### Raw/Bronze tests đã triển khai, không cần chép mẫu lại

| File | Kiểm gì? |
| --- | --- |
| dbt/models/raw/sources.yml | 18 tests: unique/not_null bốn source keys, required sales fields theo typed contract, snapshot_matches_receipt cho bốn bảng |
| dbt/models/bronze/schema.yml | 16 tests: unique/not_null bốn model keys; same_rows_as và same_column_types_as cho mọi Bronze view |
| dbt/tests/bronze_control_totals.sql | 1 singular test: annual_income, quantity, sales, profit sums và null counts; IS DISTINCT FROM giữ NULL khác zero |
| dbt/tests/generic/snapshot_matches_receipt.sql | Snapshot không rỗng; extraction_id/extracted_at/source_table phải đúng receipt, không chỉ not_null |
| dbt/tests/generic/same_rows_as.sql | EXCEPT ALL hai chiều trên toàn cột, kể cả lineage; bắt mất/trùng/đổi dòng dù tổng tiền vẫn đúng; chỉ trả counts/direction |
| dbt/tests/generic/same_column_types_as.sql | Column order/name/type, numeric precision/scale và datetime precision khớp raw; không ép nullability của view giống table |

Riêng raw/Bronze có 35 tests. arguments: được khai báo trong YAML theo dbt Core đang ghim; source/ref được dbt render thành relation. store_failures=false: không lưu các dòng customer private thành bảng lỗi. Không áp strict FK/accepted_values/range chưa có business contract; baseline orphan 0/2/2 được giữ và báo theo receipt, không hardcode cho snapshot sau.

same_rows_as hiện so sánh toàn bộ cột và không có tham số column_names. Với Silver đã đổi tên/chuẩn hóa nhãn, viết tests projection và normalized-value riêng, không dùng equality toàn bảng hoặc copy lại mẫu chữ ký macro cũ. Xem code trong dbt/tests để biết các test đang chạy. Kiểm tra cấp đơn vẫn chờ quy tắc nghiệp vụ.

### Unique cho composite grain

**Mẫu — `dbt/tests/generic/unique_combination.sql`:**

```sql
{% test unique_combination(model, column_names) %}
    {% set fields = [] %}
    {% for name in column_names %}
        {% do fields.append(adapter.quote(name)) %}
    {% endfor %}
    select {{ fields | join(', ') }}, count(*) as records_n
    from {{ model }}
    group by {{ fields | join(', ') }}
    having count(*) > 1
{% endtest %}
```

**Mẫu — `dbt/models/gold/schema.yml`:**

```yaml
version: 2
models:
  - name: mart_monthly_performance
    description: One month x market x segment, including unknown buckets.
    columns:
      - name: month
        data_tests: [not_null]
    data_tests:
      - unique_combination:
          arguments:
            column_names: [month, market, segment]
```

Composite uniqueness không thay not_null: bổ sung required components theo grain contract; market/segment unknown được giữ theo policy ở mẫu này. Không hash/concat thiếu delimiter để làm fake unique key.

### Order header gate trước fct_orders

**Mẫu — `dbt/tests/order_header_consistency.sql`**, chỉ sau khi order_id được xác nhận global order key và customer/date/segment được chọn làm required order headers. Nếu scope khác, đổi GROUP BY theo order_key đã được review:

```sql
select order_id
from {{ ref('int_order_lines_enriched') }}
group by order_id
having count(distinct customer_id) <> 1
    or count(distinct order_date) <> 1
    or count(distinct segment) <> 1
    or count(customer_id) <> count(*)
    or count(order_date) <> count(*)
    or count(segment) <> count(*)
```

Không tự áp giả định một segment/đơn khi business chưa chốt; nếu null segment được phép phải có unknown-header policy và test phù hợp. Gate sai thì không roll-up rồi trình bày order metrics như đúng.

### Fixtures kiểm thử logic, không chỉ test pass trên baseline sạch

| Ca tự sinh | Kỳ vọng |
| --- | --- |
| Mất/trùng một source row; đổi profit bù giữa hai dòng; null → zero; sai lineage | same_rows_as fail; không để totals-only che lỗi |
| Blank/space/null label, label có accent; identifier có space/case khác | Normalize theo rule nhãn; IDs không bị tự sửa |
| Date sai, numeric overflow/rounding, denominator 0 | Fail/flag đúng criticality; không nuốt lỗi hoặc tạo infinity/0% giả |
| Duplicate dimension key, missing product/region | Duplicate fail; missing lookup giữ sales và đúng unknown flag |
| Order nhiều dòng cùng sản phẩm, header conflict | Không nhầm lines thành orders; conflict bị chặn trước roll-up |
| Thiếu tháng baseline/partial month | YoY null/coverage flag; không LAG sai kỳ hoặc tự fill 0 |
| RFM giao dịch sau as-of; basket product lặp/single-product order | Không future leakage; presence distinct; denominator đúng |

Unit tests dbt cho logic model hoặc fixture integration riêng được thêm khi model tương ứng triển khai. Không chỉnh raw thật để tạo ca lỗi. Mẫu mới trong plan chưa được chạy như test suite production.

<a id="run"></a>
## 9. Cách chạy, runtime và checkpoint

### Những lệnh đã có

Theo [Docker runbook](../docker.md), dùng đúng secrets/DB/roles đã provision; không tạo lại môi trường để refresh. Đọc platform AGENTS/ARCHITECTURE/ONBOARDING/resources.json trước Docker/PG/policy changes, không in platform .env. Các đường dẫn sau là máy maintainer, máy clone tự cấu hình:

```powershell
Set-Location 'D:/Dev/Project/e_commerce'
$ecomPlatformDir = 'D:/Dev/Project/airflow-platform'
.\scripts\Invoke-Dev.ps1 -Action Build -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action Check -Role reader -PlatformDir $ecomPlatformDir
# Chỉ khi khởi tạo nguồn lần đầu hoặc kiểm identical retry; không reset nguồn:
.\scripts\Invoke-Dev.ps1 -Action Bootstrap -Role owner -PlatformDir $ecomPlatformDir
# Tạo raw candidate mới mỗi lần; không tự chạy dbt tiếp:
.\scripts\Invoke-Dev.ps1 -Action Extract -Role reader -PlatformDir $ecomPlatformDir
```

Owner `ecom_owner`, reader `ecom_reader`, DB `ecom_source_dev`; container DNS warehouse-laplaptech:5432 trên laplaptech-lab; host port đọc cấu hình platform. Không dùng admin LapLapTech hoặc Airflow metadata DB. Secrets `.local/secrets/owner.password`, `reader.password` là file đang dùng; không tự regenerate/reset nếu DB đã tồn tại.

Môi trường thêm **0 persistent services**. Runtime ecom/refresh 1024 MiB/1 CPU, dbt_threads=1, hai platform_memory slots; DuckDB 512 MB/1 thread, spill max 1 GB. Manual CLI không được Airflow pool admission; scheduler OFF và live budget phải đạt. Không tắt project khác/đổi resource policy/WSL âm thầm. Khi có DAG dùng BudgetDockerOperator; không override pool/pool_slots/mem_limit/cpus hoặc dựng pool riêng.

Fixture ingestion đã có, không sửa nguồn thật:

```powershell
python .\tests\integration\test_ingestion.py --platform-dir $ecomPlatformDir
```

Host Python chỉ dùng stdlib để tạo PostgreSQL fixture/network riêng + runtime, synthetic data; không mount CSV/secrets/volumes thật. Cần scheduler OFF và budget fixture PG 384 MiB + runtime 1024 MiB, cleanup scope fixture. Không cần cài DuckDB/psycopg trên host để dùng lệnh này.

### Build và test từ raw đến Gold

```powershell
# Build là Docker image; DbtBuild là models + tests trên private copy.
$extractionId = '28f756d06b334dfca12f078774f00db9' # Hoặc ID validated_raw của lần Extract bạn chọn
.\scripts\Invoke-Dev.ps1 -Action DbtBuild -ExtractionId $extractionId -Role reader -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action DbtTest -ExtractionId $extractionId -Role reader -PlatformDir $ecomPlatformDir
```

1. Wrapper giữ manual scheduler-OFF/live-budget policy hiện có; không tăng limits hoặc đổi project khác. Runtime dùng ecom/refresh 1024 MiB/1 CPU; DuckDB 512 MB/1 thread.
2. scripts/dbt_tasks.py giữ .writer.lock suốt validation/copy/dbt/reconciliation/ghi kết quả. Chỉ nhận build/test + explicit extraction_id 32 hex; không nhận SQL, path hoặc arbitrary selection từ CLI.
3. Đọc extract receipt validated_raw/storage_schema raw, đúng contract/id/path; đối soát bốn raw tables/types/business hash/count/null/totals/lineage. File phải tồn tại và không còn WAL. Không cần PostgreSQL đang phục vụ query để build DuckDB đã extract.
4. DbtBuild sao chép raw vào `/state/build/dbt/<run_id>/ecom_analytics.duckdb` rồi chọn source raw và cả ba thư mục model. Artifact nằm tại `/state/artifacts/dbt-build/<run_id>/`.
5. Runner kiểm đúng invocation, phiên bản, command, tập node và trạng thái model/test. Kiểm cạnh lineage cả hai chiều. Sau khi mở read-only, so từng dòng raw đã ghép chiều với fact và so cả hai mart theo grain. Chỉ thay con trỏ nội bộ khi mọi kiểm tra đạt. [Fixture và cách đo](../docker.md#offline-dbt).
6. DbtTest đọc pointer của đúng extraction_id, yêu cầu cùng dbt code hash, copy build tốt sang run mới rồi test/reconcile; không sửa build tốt hoặc pointer. Code dbt thay đổi phải rebuild image rồi DbtBuild trước DbtTest. Timeout dbt 300 giây, artifact riêng theo run; không log credentials hoặc dataset rows.

Lệnh này không nối extract → Silver → Gold → publish thành một refresh. Khi mở rộng, giữ một writer lock xuyên toàn refresh và bổ sung tests/fixtures theo stage; không gọi dbt trực tiếp để bypass runner. Candidates/artifacts thành công và thất bại chưa có retention tự động, cần dọn đúng scope khi không có writer. .local/datagrip vẫn là inspection copy cũ, không tự cập nhật.

### Checkpoint triển khai

| Mốc | Bài thực hành / đầu ra | Điều kiện đi tiếp |
| --- | --- | --- |
| C0 · Đã có | Source/raw + 4 Bronze views | Evidence mục 10; giữ đúng names/snapshot, không ghi đè lịch sử |
| C1 · Đã đạt 06/12 | 35 raw/Bronze dbt tests, guarded DbtBuild/DbtTest, 20 nhóm fixture; CI còn backlog | Snapshot thật 100.889 dòng đạt; raw và last-good build được bảo toàn; artifacts theo mục 10 |
| C2 · Đã đạt 07/12 | `normalize_label.sql` + 4 Silver staging views + `silver/schema.yml` | Keys/types/DECIMAL/lineage giữ nguyên; clean labels đúng rule; 0 mất/thừa dòng |
| C3 · Đã đạt 07/12 | `int_order_lines_enriched` + profiling order scope | No fan-out/drop; orphans preserved (0/2/2, union=3); phát hiện 11 `order_id` (35 dòng) xung đột `customer_id` → hoãn order roll-up theo gate |
| C4 · Đã đạt 07/12 | 5 Gold tables (`fct_order_lines`, `mart_monthly_performance`, `mart_product_performance`, `mart_data_quality`, `mart_pipeline_metadata`), 136 tests, lineage & DQ audit, 27 fixtures | Enforced contracts, Gold nội bộ giữ customer_id, lineage `raw→bronze→silver→gold` verified, totals/orphans/conflicts đối soát đạt; `fct_orders` hoãn chờ chính sách order conflict |
| C5 · Kế hoạch | SQL analyses và báo cáo evidence | Metric definitions + units/window/population; 3–5 findings nếu đủ evidence, actions/caveats/validation |
| C6 · Kế hoạch | Gold-only publish → Streamlit | Chỉ chọn approved Gold models/columns, PII review, immutable release/read-only reopen, atomically switch active pointer; publish failure giữ release tốt cũ |
| C7 · Sau P1 | `fct_orders` (sau order policy), RFM/basket, Airflow DAG, CI, CDC hoặc standalone portability | Review nhu cầu, contracts và resources riêng; không dựng thêm infra chỉ để tăng số tools |

Gold serving chạy tách writer; request dùng một immutable release. Bản inspection DataGrip không phải serving release và không tự refresh sau build. Chưa có retention tự động: logs/candidates/artifacts/releases vẫn tăng; chỉ cleanup đúng scope khi không có writer, không prune --volumes. Standalone Compose cho người chưa có shared platform chưa triển khai.

<a id="evidence"></a>
## 10. Evidence đã có · giữ từ 4 plan cũ

<a id="foundation-acceptance"></a>
### Nghiệm thu Docker sau tối ưu DE Foundation

**PASS trên hai snapshot thật** của `ecom_source_dev`, cùng phạm vi `order_date` từ 01/01/2020 đến hết 31/12/2023. Các mốc UTC dưới đây lấy từ receipt của runtime. Snapshot 24/10 dùng để kiểm tra lại mô hình, snapshot trích mới kiểm tra thêm đường ghi batch. Không chạy lại bootstrap trên nguồn thật.

| Bản dữ liệu | extraction_id | DbtBuild | DbtTest |
| --- | --- | --- | --- |
| Gốc · 2026-10-24 12:10 UTC | `28f756d06b334dfca12f078774f00db9` | `962731ffc24d4aa1bcf311536cd77ced` | `98a7cf012eb94a2eb227bb1d5180b410` |
| Trích lại · 2026-12-18 03:56 UTC | `cf0d6f20bfa24421a7764f9a49ce0a67` | `d1a58a8331a34863b21a7948abc1ecae` | `05752a6b87ec45d8bc6fa952453a7cf1` |

- **Môi trường** dùng image `ecom-runtime:local-v1` (ID `sha256:8f3dcfe704491886abd7826f04cd51ee9a527a56ac1c35b53cc13452648901bc`), Python 3.13.17, dbt Core 1.12.6, dbt-duckdb 1.11.0, DuckDB 2.0.0 và psycopg 3.3.6. Hash mã dbt `ccc5153d877f3f756fb4b60c9c5e9def133a361693aedb39646052fa2528b786`. Scheduler tắt, wrapper báo 3.328/8.192 MiB gồm dự phòng khi warehouse chạy.
- **Tích hợp** đạt 27/27 nhóm fixture Docker. Bộ offline trong cùng image đạt cả build, test, kiểm lỗi artifact, đổi nhãn thị trường, chênh một xu, mất nhóm NULL và sai margin. Kiểm quyền cả reader lẫn owner đạt. Chỉ reader đọc dữ liệu cho Extract.
- **Raw** khớp SHA-256 theo khóa, số dòng, số NULL và các tổng kiểm soát giữa hai snapshot. Tổng 100.889 dòng, gồm 51.290 dòng bán hàng. Kiểm lại file gốc qua mount chỉ đọc sau khi chạy.
- **dbt** mỗi build đạt 14/14 model và 136/136 test. Mỗi DbtTest độc lập đạt 136/136. DE Foundation `dbt_evidence.py` đối chiếu hai build theo invocation trong receipt, không thiếu, trùng, sai trạng thái hay thừa node. Đã kiểm lại cả bốn lineage và hai con trỏ build.
- **Gold** khớp hash theo khóa trên cả ba bản gồm build trước tối ưu `bda9b73de1ed4315be2804d4e0960b77` và hai build trong bảng. So tên cột, kiểu và giá trị nghiệp vụ, loại các trường tùy lần chạy `extraction_id`, `_extraction_id`, `_extracted_at`, `source_snapshot_at`, `built_at`. Có 51.290 dòng fact, 721 nhóm tháng × thị trường × phân khúc, 39.652 nhóm tháng × mã sản phẩm và một dòng cho mỗi mart chất lượng, metadata.
- **Giới hạn** còn 3 dòng thiếu ít nhất một chiều, 11 mã đơn xung đột header và 26 mã đơn có nhiều vùng. Chưa suy ra chỉ số cấp đơn. Con trỏ riêng cho mỗi extraction trỏ tới DbtBuild trong bảng. Chưa xuất bản Gold hay bật DAG.

[Hướng dẫn chạy lại](../docker.md#dbt-checks) · [Sơ đồ công nghệ](../diagrams/tech-stack-flow.svg)

### Silver/Gold quality, lineage và DQ checkpoint · 07/12/2026

- Rebuild `ecom-runtime:local-v1` (Airflow scheduler OFF, manual budget `2304/8192 MiB`); không thay PostgreSQL data/roles, secrets, shared services hay candidate `raw` gốc.
- Target vẫn là **snapshot 28f756d06b334dfca12f078774f00db9 ngày 24/10** (`2026-10-24T12:10:41.882644+00:00`, 100.889 dòng).
- `DbtBuild` run `bda9b73de1ed4315be2804d4e0960b77`: **14/14 models success** (`bronze`: 4 views, `silver`: 5 views, `gold`: 5 tables có `contract: enforced: true`) + **136/136 dbt tests pass**; `dbt_code_sha256`: `a19f16d1e400cd89106c7db95578e73c199171da415be7375e50d7cf24092b23`. Private last-good pointer `/state/artifacts/dbt-build/28f756d06b334dfca12f078774f00db9.json` tại mốc này trỏ tới `bda9b73de1ed4315be2804d4e0960b77` (chưa phải Gold serving release).
- `DbtTest` run `cc5add84dc134fe286da776e2796b516`: **136/136 dbt tests pass** trên bản sao private mới với `dbt_code_sha256` khớp tuyệt đối.
- Lineage (`lineage.json` giống nhau ở cả Build và Test): `status: verified`, `layer_counts: {raw: 4, bronze: 4, silver: 5, gold: 5}`, đúng hướng `raw → bronze → silver → gold` (0 skip, 0 cycle, 0 unreferenced model).
- Independent read-only DQ audit `raw → Gold`:
  - Dimensions khớp 100%: `customer=17.415`, `product=28.356`, `region=3.828`.
  - Sales khớp xuyên `raw → bronze → silver → int_order_lines_enriched → fct_order_lines → marts`: `51.290` lines, `25.728` distinct `order_id`, ngày `2020-01-01..2023-12-31`, `quantity=277.778`, `sales=6.517.674,00`, `profit=1.065.413,58`, missing `sales/profit/discount = 0/0/0`; `mart_monthly_performance=721` dòng, `mart_product_performance=39.652` dòng.
  - `gold.mart_data_quality` (1 dòng): orphans `customer=0 / product=2 / region=2`, exact union `any_unknown_dimension_line_count=3`, `unknown_sales_amount=506,00`; order conflicts: `header=11 orders / 35 lines`, `region=26 orders / 95 lines` (do đó `int_orders_aggregated`/`fct_orders` tạm hoãn theo order gate).
  - `gold.mart_pipeline_metadata` (1 dòng): `source_snapshot_at=2026-10-24T12:10:41.882644+00:00` tách biệt với `built_at=2026-12-07T08:08:57.213984+00:00`.
  - Privacy & precision: `gold_pii_columns_detected=0` trong `int_order_lines_enriched` và toàn bộ 5 bảng `gold.*`; mọi cột tiền/discount/tọa độ giữ nguyên `DECIMAL`.
- `tests/integration/test_ingestion.py`: **27/27 nhóm synthetic fixture pass** (20 nhóm cũ + 7 nhóm mới kiểm Silver/Gold/Lineage/DQ/PII và các ca âm tính).

### Raw/Bronze quality checkpoint · 06/12/2026

- Rebuild runtime từ lock hiện có; chỉ warehouse đã chạy sẵn, scheduler OFF. Manual budget 3328/8192 MiB; không thay shared service, registry, PostgreSQL data/roles hoặc secrets.
- Target là **toàn bộ snapshot 28f756d06b334dfca12f078774f00db9 ngày 24/10**, 100.889 dòng; không gọi bootstrap/extract hoặc tuyên bố source mới hơn.
- DbtBuild: **4 models success + 35 tests pass**; run_id `97d8532a8cd242798618ecada04fbf59`. Candidate riêng `/state/build/dbt/97d8532a8cd242798618ecada04fbf59/ecom_analytics.duckdb`; receipt/logs/manifest/run_results ở `/state/artifacts/dbt-build/97d8532a8cd242798618ecada04fbf59/`.
- DbtTest: **35 tests pass**, run_id `33ffb06f20344cd09f9c6d0b22251f14`; private copy `/state/build/dbt/33ffb06f20344cd09f9c6d0b22251f14/ecom_analytics.duckdb`; artifacts `/state/artifacts/dbt-test/33ffb06f20344cd09f9c6d0b22251f14/`.
- Read-only checks trước/sau xác nhận raw schema/hash/count/null/totals/lineage đúng extract receipt; orphans vẫn customer=0/product=2/region=2. Không đổi candidate gốc hoặc bản DataGrip.
- 20 nhóm fixture ingestion/dbt đạt; thêm receipt/path/command/lock guards, thiếu build/code mismatch, không có test execution, build/test/retry, giữ orphan, value changes bù tổng, lineage sai, DECIMAL→DOUBLE, raw bị sửa và failed build giữ last-good pointer. Fixtures chỉ dùng dữ liệu giả lập, PostgreSQL/network/tmpfs riêng và cleanup sau test.
- Silver/Gold disabled, chưa triển khai; safe_ratio/normalize_label chưa có behavioral fixture riêng. Chưa chạy CI trên GitHub, chưa có Gold publication hoặc business findings.


### Bootstrap và raw extraction · 24/10/2026

- Bootstrap nạp 100.889 dòng vào bốn source tables và baseline ledger; identical retry trả skipped, không reset nguồn hoặc OLTP changes.
- Source contract version `ecom-source-v1`; source schema/CSV contract không đổi khi đổi output Bronze cũ sang raw.
- Raw extraction_id: **28f756d06b334dfca12f078774f00db9**; status `validated_raw`, storage_schema `raw`.
- Snapshot timestamp: `2026-10-24T12:10:41.882644+00:00`.
- Counts customer/product/region/sales: **17.415 / 28.356 / 3.828 / 51.290**. Hash toàn business values, rows/nulls/totals, lineage và read-only reopen đạt.
- Orphans customer=0/product=2/region=2; preserve_and_report, không strict FK làm drop rows; có thể chồng nhau.

### Bronze review · 24/10/2026

- Sửa customer sai macro `extraction_leneage`/thiếu (), region `sourec()`, sales `segement`; file brronze_ecom_sales.sql đổi thành bronze_ecom_sales.sql. Product và extraction_lineage đúng.
- Candidate trước review chưa có Bronze; sau sửa/build có đúng **4 VIEW** ở schema bronze, tên/models/counts/key như mục 3. Không tạo thêm full physical copy.
- Source dependencies, column names/types/DECIMAL, key uniqueness/not-null đạt. EXCEPT ALL hai chiều toàn cột business + lineage = 0; business hash/counts/nulls/totals khớp raw/receipt. Raw trước/sau dbt không đổi; orphans vẫn 0/2/2.
- Run: **bronze-review-4b33cfd463b7410b898f0aead34d370b**, hoàn tất `2026-10-24T12:49:29.805491+00:00`.
- dbt Core 1.12.6 / dbt-duckdb 1.11.0 / DuckDB 2.0.0; model results = 4 success; **dbt data tests executed = 0**. Independent reconciliation sau build đạt, không gọi đó là test suite dbt đã triển khai.
- Code hash tại lần build: `676be2b36412ac02ec7104f709a09701ff273da589caa1fe8464d5b29cdf9e2f`.
- Cgroup: memory.max=1073741824, cpu.max=100000/100000, pids.max=256; budget/manual window và writer lock qua validate/dbt/reconciliation đạt. Không sửa PostgreSQL hoặc Gold serving releases.

### Fixtures và mẫu học đã kiểm

12 synthetic integration checks đạt ngày 24/10: schema guard/internal test audit; writer lock/release; COPY atomic rollback; bootstrap/retry; changed input giữ nguồn; Decimal precision; reader permissions; partial candidate cleanup; consistent snapshot/new candidate; raw đủ 4 bảng và không tạo dbt layers; retry giữ OLTP changes; database/role guards.

Các mẫu plan cũ được tách vào **project tạm/synthetic data**: lineage + normalize_label macros, Bronze product/sales, Silver products, YAML, same_rows_as và singular totals; có 15 model/test results success/pass. same_rows_as bắt 5 ca: mất dòng, duplicate, changed values bù tổng, null→zero, đổi lineage. Đây không phải tests trên candidate thật hoặc bảo đảm mọi mẫu mới bên trên đã chạy. Composite test, safe_ratio, Gold/order examples và matrix mới vẫn cần implement/test tương ứng.

### Paths để trace evidence

| Artifact | Path / volume |
| --- | --- |
| Candidate raw + Bronze đã review | `/state/build/candidates/28f756d06b334dfca12f078774f00db9/ecom_analytics.duckdb` · ecom-dev-build |
| Raw receipt | `/state/artifacts/extract/28f756d06b334dfca12f078774f00db9/receipt.json` · ecom-dev-artifacts |
| Bronze review receipt/logs/target | `/state/artifacts/bronze-review/bronze-review-4b33cfd463b7410b898f0aead34d370b/` · ecom-dev-artifacts |
| Bootstrap receipts | `/state/artifacts/bootstrap/<run_id>/receipt.json` · ecom-dev-artifacts |
| Future Gold releases | `/state/releases/` · ecom-dev-releases; chưa publish |
| Private legacy inspection | `.local/datagrip/ecom_analytics.duckdb` + receipt; layout Bronze cũ, chưa có 4 views mới, không tự refresh |

Đường dẫn /state là Linux trong Docker volumes, không phải file ổ D:. Secrets `.local/secrets` giữ nguyên; không xóa như cache. Candidates/inspection chứa dữ liệu khách hàng, không commit, bake image hoặc share nguyên file. DB/roles/registry trên máy này đã provision; máy khác tự onboard theo platform của họ, không tự rename/migrate database cũ.

## 11. Nguồn và phạm vi cập nhật

[Business questions](business-questions.md) giữ metric/decision contracts; [data modeling](../data-modeling.md) là reference grain; [Docker](../docker.md) là runbook, [architecture](../architecture.md) là topology; [CDC](../cdc-plan.md) là chặng tùy chọn. Hai file trong docs/plans là đầu mối plan, không giữ bản plan rời theo ngày.

Tham khảo chính thức: [dbt sources](https://docs.getdbt.com/docs/build/sources), [data tests](https://docs.getdbt.com/docs/build/data-tests), [custom generic tests](https://docs.getdbt.com/best-practices/writing-custom-generic-tests), [incremental models](https://docs.getdbt.com/docs/build/incremental-models), [DuckDB casting](https://duckdb.org/docs/current/sql/expressions/cast), [model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts), [materializations](https://docs.getdbt.com/docs/build/materializations).

Ngày 25/10 chỉ hợp nhất và làm rõ tài liệu từ code/records đã có; không đọc lại warehouse để tuyên bố freshness, không chạy thêm models/tests, không deploy Docker/DAG/Gold hoặc sinh business insights trong lần cập nhật này.


<a id="comparison"></a>
## 12. Đối chiếu VN_commerce và quyết định tối ưu · 29/10/2026

### Phạm vi đọc và mức độ tin cậy

Bảng so sánh dưới đây giữ hiện trạng của đợt 29/10; phần tests/runner đã tiến thêm ngày 06/12 theo mục evidence phía trên.

Đã đọc code/docs public VN_commerce tại **main / 00f8193644657d3b1a9043f5dff8f6afcdf1e489**, đối chiếu code working tree e_commerce trên HEAD **9ad87083e13399728735ea67dbff90d6d495cf11** cùng các file chưa commit. Không clone/chạy pipeline VN, không đọc raw CSV riêng tư, không chạy Docker/dbt hoặc đo benchmark ở đợt này. CI của commit VN trên đã completed/success: [run 39229927417](https://github.com/PhucTruong11/VN_commerce_pipeline/actions/runs/39229927417), cập nhật 19/10/2026; đó là bằng chứng fixture CI của VN, không phải audit dữ liệu thật ngày 29/10.

| Khía cạnh | VN_commerce theo code đã đọc | Project e_commerce hiện tại | Quyết định |
| --- | --- | --- | --- |
| Nguồn | 2 snapshots TikTok/Shopee khác schema; ID bị mask, grain business chưa đủ tin cậy | 1 bảng sales + 3 dimensions; source row_id và dimension PK đã kiểm kỹ thuật; order/SKU semantics còn mở | Thiết kế theo source contract, không theo nhãn “ecommerce” |
| Identity | observation_id = hash(channel + file hash + record ordinal), không là business key | Giữ row_id; extraction_id nhận diện snapshot, không thay row_id | Không copy synthetic observation_id hoặc dedup theo masked ID vào dataset này |
| Bronze | dbt đọc CSV external, materialize toàn source columns VARCHAR + metadata | Python nạp typed raw từ consistent PG snapshot; dbt Bronze pass-through views | Giữ raw typed và Bronze views cho mục tiêu học hiện tại; không cast tiền về string rồi cast lại |
| Silver | Cast/source mapping native, normalize status, UNION ALL compatible observations | Staging 4 entities rồi LEFT JOIN dimensions và kiểm order grain; đã có 5 view | JOIN khác UNION: ba dimension không phải ba channel/order streams |
| Gold | Daily observations/status/quality/metadata; không gọi observed value là revenue theo đơn | Profit/discount/product/monthly từ facts; order metrics chỉ sau order gate | Học quality/metadata marts; không nhập status/SLA/fees không có nguồn |
| Materialization | Bronze/Silver/Gold table; Silver buộc mọi cast thực thi | Raw table, Bronze/Silver view, Gold table theo config | Giữ views nhẹ; tests phải chủ động đọc toàn cột cần kiểm, không suy create view thành công là đã clean hết |
| Quality | Source/model YAML tests, preservation/reconciliation SQL, enforced Gold column contracts, negative fixtures | 14 model, 136 test, đối soát theo khóa và theo nhóm | Ưu tiên hiện thực dbt tests/regression thay vì thêm layer/services |
| Build/publish | CLI và Dagster dùng writer lock, candidate, validate, atomic replace, backup, reopen; dashboard cache dataframes | Bootstrap, extract và dbt dùng lock từng bước. Chưa có refresh và publish | Dùng lại pattern, triển khai trong runtime/budget ecom thay vì copy wrapper host/Dagster |
| Serving/privacy | App query Gold nhưng publisher thay nguyên database chứa cả Bronze/Silver/Gold | Có PII customer thật trong private build; design Gold-only releases | Giữ private candidate riêng và publish file chỉ chứa approved Gold; không copy nguyên candidate sang serving |
| Reproducibility | Local venv + requirements lower bounds; tree không có dependency lockfile | Docker base digest + requirements.lock.txt pins + project volumes/resource policy | Giữ ưu điểm hiện tại; pin không tự chứng minh an toàn/đúng semantics |

### Điểm mạnh và trade-offs cần hiểu

VN có end-to-end code hoàn thiện hơn ở dbt/serving; source-native Silver giữ khác biệt fees/escrow/timestamps, shared union chỉ chứa cột tương thích và currency không bị gộp. Masked ID không thể được “sửa” bằng hashing/dedup; observation marts là scope có thể bảo vệ bằng evidence. Nhược điểm: không trả được AOV, số đơn thật, RFM hoặc matched-SKU chỉ từ technical observation identity; file đổi làm thay identity cả snapshot của source đó. Table hóa mọi tầng tốn thêm storage/rebuild, lower-bound deps có thể drift, schedule trên file không đổi chỉ rebuild. Build/candidate/backup artifacts của VN không thấy retention tự động trong runner; cần quản lý dung lượng riêng.

Ecom có grain sales line/lookup keys đã được kiểm và các trường sales/profit/discount để đặt bài toán thương mại sâu hơn; source transaction/Decimal/hash/reader isolation đã có. Nhược điểm: thêm PG→DuckDB là thêm bản sao/engine/ops cho dataset nhỏ; raw→Bronze views hiện lặp nhiều về giá trị; plan/ingestion tests đang đi trước actual dbt quality gates và serving. Row_id unique không chứng minh order_id global hoặc product_code là SKU nghiệp vụ; chưa chốt currency thì chưa được kết luận tài chính xuyên market.

PG không bắt buộc cho 4 CSV tĩnh: nếu chỉ muốn dashboard đơn giản, CSV→DuckDB→dbt ít vận hành hơn. Hiện **giữ PG** vì đã có shared service, mục tiêu học source/extraction và khả năng OLTP/CDC về sau. Không thêm PostgreSQL service, migration/drop schema hoặc đổi adapter trong đợt so sánh. Bronze pass-through giữ làm lớp contract/lineage để bạn thực hành; nếu sau này không còn giá trị riêng thì review gộp Bronze/staging, không tự xóa layer đang học.

### Phần nên áp dụng, theo thứ tự

1. **Hoàn thiện một lát cắt có tests:** raw/Bronze tests → staging sales/product → enrichment → fct_order_lines → product/monthly analyses. Customer/region hoàn thiện trước enrichment đủ 3 lookup flags. Giữ các tên silver_* hiện có, không thêm stg_* copies. Mốc 07/12 đã hoàn tất đến Gold.
2. **Khóa contracts trước KPI:** source/line grain, null/precision, dimension uniqueness/no-fan-out; sau đó order scope/header, product identity, currency và semantics. Không nhân sales với quantity hoặc 1-discount khi chưa biết sales là line value hay unit/gross/net. Loss-line count khác loss-order count.
3. **Thêm quality và metadata thành đầu ra chính thức:** cùng snapshot và filters với facts/analyses; không để quality chỉ nằm trong console/loader receipt. Cần biết phần sales không có product/region, money completeness, period coverage, snapshot/build instants.
4. **Gold contracts + tests + regression CI:** enforced column names/types cho Gold table sau khi schema ổn định; unique/composite/semantic/reconciliation tests vẫn độc lập. Fixtures gồm orphan, duplicate dimension fan-out, blank label, null tiền, denominator zero, đổi values bù tổng, order header conflict và failed publish. CI dùng raw synthetic DuckDB/PG fixture cô lập, không credentials hoặc warehouse shared thật; reuse logic runner thay vì chỉ py_compile.
5. **Một refresh entrypoint:** resolve validated snapshot, lock xuyên các stage, close loader→dbt, build/tests/reconcile, export approved Gold, read-only reopen và activate release; CLI/Airflow gọi cùng logic. Full snapshot/full rebuild trước, không watermark/lookback hoặc CDC chỉ để giống project khác.
6. **Streamlit sau evidence P1:** dataframes cache theo release_id/signature, connection đóng sau query, không cache writer/build connection; hiển thị snapshot coverage/build time, filters và cảnh báo metric provisional. Chỉ refresh UI không tạo source freshness.

Ưu tiên **một đường chạy hoàn chỉnh có bằng chứng** trước số lượng models. Giữ role `staging`/`intermediate` để giải thích trách nhiệm; Medallion là mức độ xử lý, dimensional modeling là grain/facts/dimensions. Hai cách tổ chức này có thể cùng tồn tại, không phải hai framework loại trừ nhau.

### Mẫu quality mart để triển khai sau

**Mẫu mới, chưa tạo/chạy — `dbt/models/gold/mart_data_quality.sql`:** grain một extraction_id, dùng enrichment đã qua tests giữ đủ dòng. Không có source_channel/currency giả khi nguồn không cung cấp.

```sql
select
    _extraction_id as extraction_id,
    count(*) as sales_line_count,
    count(*) filter (where is_unknown_customer) as unknown_customer_line_count,
    count(*) filter (where is_unknown_product) as unknown_product_line_count,
    count(*) filter (where is_unknown_region) as unknown_region_line_count,
    count(*) filter (where sales is null) as missing_sales_line_count,
    count(*) filter (where profit is null) as missing_profit_line_count
from {{ ref('int_order_lines_enriched') }}
group by 1
```

Tests mới cần thêm: extraction_id unique/not_null; mỗi counter trong [0, sales_line_count]; unknown flags/counts reconcile với lookup và raw receipt cùng snapshot; missing-money counts khớp facts; không cộng ba unknown counts để suy số dòng bị ảnh hưởng vì chúng có thể chồng nhau. Chưa hardcode baseline 0/2/2 cho tương lai. Rate phải tính từ tổng numerator/denominator theo cùng scope, không AVG daily rates.

**Mẫu contract — fragment cho `dbt/models/gold/schema.yml`:**

```yaml
- name: mart_data_quality
  config:
    contract:
      enforced: true
  columns:
    - name: extraction_id
      data_type: varchar
      data_tests: [unique, not_null]
    - name: sales_line_count
      data_type: bigint
    - name: unknown_customer_line_count
      data_type: bigint
    - name: unknown_product_line_count
      data_type: bigint
    - name: unknown_region_line_count
      data_type: bigint
    - name: missing_sales_line_count
      data_type: bigint
    - name: missing_profit_line_count
      data_type: bigint
```

Contract kiểm output shape/types, không tự kiểm đúng grain, đủ dữ liệu hoặc đúng business semantics. Cần test SQL phía trên; đối chiếu types của adapter hiện tại trước enforce trên models khác (SUM có thể widening sang DECIMAL(38,2)/HUGEINT, không đoán tất cả aggregate là BIGINT).

`mart_pipeline_metadata` có một dòng mỗi extraction_id với source_snapshot_at, min/max order_date, sales_line_count và built_at. Metadata một snapshot không chứng minh order_date range là full period hoặc nguồn complete. Gold-only release cần cả hai marts kỹ thuật này nhưng chỉ business fields/models đã review, không raw/Bronze hoặc customer PII.

### Những thứ không copy và điều kiện để đổi quyết định

- Không đổi sales line thành observation-only chỉ vì VN chọn vậy; chỉ làm khi profiling chứng minh keys/grain hiện không đáng tin.
- Không tự tạo channel/status mapping, SLA, return, payout hoặc currency từ country: dataset này không có các field/nguồn tương ứng. Có enum mapping thực tế thì mới thêm reference seed + uniqueness/no-unmapped tests.
- Không dùng hash(file,row) thay business key, hash không khôi phục danh tính đã mask; không dedup/source collapse để làm unique pass.
- Không mặc định table hóa mọi Silver hoặc thêm incremental: đổi khi heavy joins/casts reused nhiều, profiling/query plan và benchmark trong cap cho thấy lợi ích; dùng full-column validation nếu giữ views.
- Không copy publish nguyên file database nhiều tầng. Chỉ build/release trong đúng ecom volumes và resource budget; CDC/shared config changes vẫn cần review riêng.

### Nguồn code đã đối chiếu (pin commit)

- [Source contracts](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/docs/upgrade/SOURCE_CONTRACTS.md), [model/metric contracts](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/models/README.md).
- [Bronze TikTok](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/models/bronze/bronze_tiktok_orders.sql), [Silver Shopee](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/models/silver/silver_shopee_observations.sql), [Silver union](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/models/silver/silver_ecommerce_observations.sql).
- [Gold daily](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/models/gold/gold_channel_daily.sql), [Gold quality](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/models/gold/gold_observation_quality.sql), [Gold schema contracts](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/models/gold/_gold.yml).
- [Build/publish runner](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/pipeline_orchestration/warehouse.py), [regression validator](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/scripts/validate_ecommerce_dbt.py), [CI](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/.github/workflows/ci_pipeline.yml).
- [Streamlit](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dashboards/streamlit_app/app.py), [dependency bounds](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/requirements.txt), [dbt materialization config](https://github.com/PhucTruong11/VN_commerce_pipeline/blob/00f8193644657d3b1a9043f5dff8f6afcdf1e489/dbt_transforms/dbt_project.yml).

Mục 12 ghi đề xuất tại thời điểm so sánh. Xem mục 10 để biết kết quả mới hơn. Kết quả validation trên raw thật vẫn theo mục evidence ngày 24/10, môi trường Docker theo runbook ngày 26/10; không có benchmark hoặc business findings mới.
