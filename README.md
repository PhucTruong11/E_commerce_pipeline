# Xóm E-Com · Commercial Analytics with dbt

Dự án có hai mục tiêu học tập. **Tự xây một pipeline ELT** với Python, PostgreSQL, DuckDB, dbt và Docker, sau đó học điều phối bằng Airflow. **Dùng dữ liệu để hỗ trợ quyết định kinh doanh**, bắt đầu với câu hỏi nhóm nào có sales lớn nhưng biên lợi nhuận thấp và cần được xem xét trước.

**Bắt đầu học** · [Lộ trình ELT 8 buổi và bài tự kiểm tra](docs/plans/raw-to-gold.md#learning-path) → [Thực hành B01 và ba câu hỏi mở rộng](docs/plans/business-questions.md#insight-lab). Trong buổi đầu, bạn có thể tính tay một ví dụ 3 dòng và đối chiếu với SQL mà chưa cần bật Docker.

Mỗi đầu ra đi theo một chuỗi có thể kiểm chứng: **câu hỏi business → định nghĩa metric và grain → dbt models/tests → SQL và bằng chứng → insight, hành động đề xuất và cách kiểm chứng**.

**Đã nghiệm thu đến Gold trên Docker.** Cả snapshot 24/10 và bản trích lại từ PostgreSQL đều đạt 14 model, 136 test và đối soát nội dung nghiệp vụ của 5 bảng Gold. [Xem bằng chứng nghiệm thu](docs/plans/raw-to-gold.md#foundation-acceptance). Bước tiếp theo là B01–B04. Chưa phát hành dữ liệu cho Streamlit.

[![Tổng quan từ bốn bảng nguồn đến quyết định kinh doanh](docs/diagrams/overview.png)](docs/diagrams/overview.svg)

[Phóng to overview](docs/diagrams/overview.svg) · [Luồng công nghệ](docs/diagrams/tech-stack-flow.svg) · [Mô hình dữ liệu](docs/data-modeling.md)

## Những vấn đề kinh doanh cần làm rõ

| Ưu tiên | Câu hỏi | Quyết định được hỗ trợ |
| --- | --- | --- |
| B01 · Hiệu quả/lỗ | Sales và profit nằm ở đâu? Nhóm nào sales lớn nhưng margin thấp; đơn lỗ tập trung ở đâu? | Chọn market/segment/category cần điều tra trước |
| B02 · Discount | Trong các nhóm tương đương, discount cao đi cùng margin/loss-order rate như thế nào? | Rà pricing/promotion và chọn giả thuyết cần kiểm chứng |
| B03 · Product mix | Sản phẩm nào đóng góp quantity, sales và profit; mức tập trung và mix thay đổi ra sao? | Rà danh mục và nhóm ưu tiên phân tích |
| B04 · Xu hướng | Sales/profit thay đổi theo kỳ thế nào; nhóm nào đóng góp phần thay đổi? | Chọn nhánh drill-down, tránh nhìn tổng mà bỏ qua mix |
| B05 · Khách hàng, sau P1 | Khách giá trị cao nhưng lâu chưa quay lại là ai, theo rule/cửa sổ nào? | Xây nhóm CRM ưu tiên đánh giá |
| B06 · Basket, sau P1 | Có cặp sản phẩm mua cùng đủ support để đề xuất thử bundle không? | Đặt giả thuyết cross-sell, chưa khẳng định bundle hiệu quả |

Business roles trong plan là giả định học tập. Chưa có nghiên cứu xác nhận discount gây lỗ, churn thực tế hoặc tác động của một hành động kinh doanh. Xem [business questions và metric framework](docs/plans/business-questions.md), [15 query hỗ trợ](docs/context.md).

## Từ dữ liệu tới bằng chứng

[Sơ đồ câu hỏi kinh doanh](docs/diagrams/data-flow.svg) · [Sơ đồ grain và model](docs/diagrams/model-flow.svg)

**4 CSV → PostgreSQL → DuckDB raw → Bronze → Silver → Gold.** Python đọc bốn bảng trong cùng một snapshot. dbt tạo các view và bảng trong DuckDB. Mỗi lần build dùng một bản sao riêng.

Tests bảo vệ kết luận: đúng grain, không mất hoặc nhân dòng khi join, totals khớp xuyên lớp, unknown/null coverage được công bố. Một lần dbt debug thành công chưa chứng minh metric hoặc insight đúng.

## dbt phục vụ từng đầu ra thế nào?

| Lớp / đường dẫn | Vai trò | Trạng thái |
| --- | --- | --- |
| `dbt/models/raw/` | Khai báo 4 bảng Python đã nạp; source docs/tests và lineage | Có source declarations + keys/required fields/snapshot tests |
| `dbt/models/bronze/` | Explicit source projections, giữ grain/values/lineage bằng dbt views | 4 views + lineage; keys/exact rows/types/control totals tests đã đạt |
| `dbt/models/silver/` | Chuẩn hóa nhãn, giữ khóa và cờ thiếu dữ liệu khi LEFT JOIN | 4 staging view + 1 view ở cấp dòng bán hàng |
| `dbt/models/gold/` | Fact và các bảng tổng hợp có hợp đồng schema | 1 fact cấp dòng + 4 mart về tháng, sản phẩm, chất lượng và metadata |
| `dbt/analyses/` | SQL trả lời business questions và drill-down | Chưa có analyses; dbt build không tự thực thi chúng |
| `analysis/reports/` | Phát hiện, evidence, tác động/quy mô, hành động đề xuất và giới hạn | Chưa có báo cáo |

**Giới hạn khi đọc số liệu.** Trong snapshot gốc có 11 mã đơn gắn với nhiều khách hàng và 26 mã đơn gắn với nhiều vùng. Phân tích lỗ theo `row_id` trước. Chờ [quy tắc xác định đơn hàng](docs/plans/raw-to-gold.md#silver) để tính AOV và tỷ lệ đơn lỗ. Bản build nội bộ vẫn có `customer_id`.

![Grain và models dự kiến gắn với từng nhóm câu hỏi business](docs/diagrams/model-flow.svg)

Đầu ra phân tích hướng tới 3–5 phát hiện có bằng chứng, hoặc ít hơn nếu dữ liệu chưa đủ. Mỗi phát hiện ghi metric/đơn vị/kỳ/population, model/SQL, extraction/code/run metadata, quy mô ảnh hưởng và cách kiểm chứng giả thuyết.

## Dataset và điều kiện diễn giải

Nguồn: [Xóm E-Com](https://dataset.xomdata.com/datasets/schema/e_commerce). Baseline local đã kiểm:

| Nguồn | Dòng | Grain |
| --- | ---: | --- |
| customer | 17.415 | Một customer_id |
| product | 28.356 | Một product_code; chưa mặc định là SKU nghiệp vụ |
| region | 3.828 | Một region_code |
| ecom_sales | 51.290 | Một row_id, không phải một order |

Tổng 100.889 dòng, khoảng 8,76 MiB. Có 2 dòng bán hàng không khớp sản phẩm và 2 dòng không khớp vùng. Một dòng thuộc cả hai nhóm. Silver giữ cả 3 dòng qua LEFT JOIN và Gold báo riêng số dòng không khớp.

Trước khi diễn giải tài chính phải chốt **sales trước/sau discount, cost scope của profit và currency**. Trước AOV/đơn lỗ/RFM/basket phải xác nhận order key và product identity. Không suy ra CAC/ROAS, conversion funnel, returns, stock-out hoặc nguyên nhân churn từ bốn bảng hiện có.

Quy tắc metric/grain chi tiết nằm trong [data modeling](docs/data-modeling.md). Discount impact ở đây là phân tích quan sát; RFM risk là cờ theo rule.

## Nền kỹ thuật đã có

[![Luồng Docker, PostgreSQL, Python, DuckDB, dbt và cách kiểm tra trước khi đổi bản build](docs/diagrams/tech-stack-flow.png)](docs/diagrams/tech-stack-flow.svg)

[Phóng to sơ đồ công nghệ](docs/diagrams/tech-stack-flow.svg) · [Kiến trúc chi tiết](docs/architecture.md) · [Nguồn logo](docs/diagrams/tech-logos.json). Airflow và PostgreSQL dùng chung platform. DAG của dự án, bản phát hành Gold và Streamlit nằm trong [roadmap](docs/roadmap.md).

- **PostgreSQL + Python:** bootstrap 4 CSV và ledger trong transaction; retry baseline trả skipped; extractor đọc một snapshot nhất quán qua reader riêng.
- **DuckDB + Docker** ghi tối đa 1.000 dòng mỗi lô, kiểm SHA-256 theo khóa và mở lại file ở chế độ chỉ đọc. 27 nhóm test tích hợp đạt trên PostgreSQL tạm.
- **Build và test** dùng `extraction_id` cụ thể. Runner kiểm tra hash của raw, lần chạy dbt, lineage, từng dòng fact và từng nhóm tháng, thị trường, phân khúc hoặc sản phẩm. Chỉ `DbtBuild` thành công mới đổi con trỏ đến bản build nội bộ.

[Benchmark trong Docker](docs/docker.md#offline-dbt) đo riêng bước ghi DuckDB. Các kiểm tra kỹ thuật xác nhận dữ liệu phục vụ phân tích, chưa chứng minh giả thuyết kinh doanh.

## Bắt đầu và tài liệu

Hai plan chính: **business questions** để chọn trọng tâm, **raw → Gold** để thực hành theo contracts và tests. Records bootstrap/extract/Bronze review đã được gộp trong plan kỹ thuật.

Repo dùng DE Foundation ở chế độ `link` cho Codex và Gemini. Nếu dùng những hướng dẫn này, đặt checkout `DE_Foundation` cạnh repo. Docker và dbt chạy độc lập với toolkit. Xem [kiểm thử cô lập](docs/docker.md#offline-dbt) và [đối chiếu với VN_commerce](docs/plans/raw-to-gold.md#comparison).

| Mục tiêu | Đọc |
| --- | --- |
| Định hướng business → metrics → dbt → insight | [Business questions và metric contracts](docs/plans/business-questions.md) |
| Thứ tự triển khai, clean, macros/tests và checkpoint | [Plan raw → Gold](docs/plans/raw-to-gold.md) |
| Câu hỏi, định nghĩa và điều kiện kết luận | [Business context](docs/context.md), [data modeling](docs/data-modeling.md) |
| Tiến độ và checkpoint | [Roadmap](docs/roadmap.md) |
| Setup/check runtime, PostgreSQL/DataGrip | [Docker runbook](docs/docker.md), [sổ lệnh Notepad](docs/docker-commands.txt) |
| Thành phần, flow, writer và recovery | [Architecture](docs/architecture.md) |
| Mở rộng sau các mốc phân tích | [Airflow](docs/airflow-docker.md), [CDC](docs/cdc-plan.md) |

Máy maintainer dùng shared platform theo [AGENTS.md](AGENTS.md); người clone cần platform/credentials và CSV của riêng mình theo runbook. Chưa có Compose standalone hoặc quickstart end-to-end cho người chưa có platform.

CSV, secrets, DuckDB files và runtime artifacts không commit/bake vào image. `.local/secrets/` chứa mật khẩu đang dùng; bản `.local/datagrip/` là inspection snapshot private, không tự cập nhật hoặc thay cho Gold serving release.
