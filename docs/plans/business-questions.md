# Business questions · trọng tâm commercial analytics

> Cập nhật 07/12/2026 sau checkpoint Silver/Gold (C2–C4). Đây là một trong **hai plan chính thức**: file này trả lời “phân tích để hỗ trợ quyết định gì?”, [raw-to-gold.md](raw-to-gold.md) trả lời “xây, clean và kiểm chứng dữ liệu thế nào?”. Tests kỹ thuật không thay cho insight kinh doanh.

**Hiện trạng:** 4 CSV đã bootstrap vào PostgreSQL, extract vào DuckDB raw (`28f756d06b334dfca12f078774f00db9`, snapshot 24/10) và đã build/kiểm chứng đầy đủ **14 dbt models** (4 Bronze views, 5 Silver views, 5 Gold tables có enforced contracts, giữ customer_id nội bộ) cùng **136 dbt tests**, lineage `raw → Gold`, independent DQ audit và 27 nhóm fixture. Profiling xác nhận **11 `order_id` (35 dòng) có >1 `customer_id`** và **26 `order_id` (95 dòng) có >1 `region_code`**, nên `fct_orders` tạm hoãn theo order gate và các bộ đếm xung đột được công bố trong `gold.mart_data_quality`. SQL analyses (C5), báo cáo insight, Gold-only publication và Streamlit (C6) là các mốc tiếp theo. Không lấy row counts/loader receipts làm phát hiện thương mại.

**Cách dùng khi làm:** chọn một B-ID → ghi metric/grain/population/kỳ và điều kiện còn mở → chọn model/tests cần thiết trong raw-to-gold → viết SQL → review evidence và kết luận. P1 làm B01–B04; P2 B05–B06 sau khi đủ điều kiện.

<a id="insight-lab"></a>
## Bài thực hành · Từ ba dòng bán hàng đến một đề xuất kinh doanh

Đây là bài xuyên suốt [lộ trình học ELT](raw-to-gold.md#learning-path). Buổi 1 dùng số giả lập để kiểm công thức. Buổi 7 thay bằng dữ liệu Gold đã kiểm chứng. **B01 cần giúp người phụ trách kinh doanh chọn một phân khúc để rà soát biên lợi nhuận trước kỳ lập kế hoạch tiếp theo.**

### Buổi 1 · Tự tính trước khi xem đáp án

Giả sử ba dòng dưới đây cùng tháng, cùng thị trường, cùng đơn vị tiền và đã đủ thông tin. Thử đếm dòng, đếm mã đơn, tính tổng sales, profit và margin từng phân khúc. Nếu chỉ nhìn sales thì nhóm nào có vẻ tốt hơn? Nếu xét cả margin thì bạn muốn điều tra điều gì?

| row_id | order_id | segment | sales | profit |
| --- | --- | --- | ---: | ---: |
| 1 | A | Retail | 900 | 90 |
| 2 | A | Retail | 100 | -50 |
| 3 | B | Business | 500 | 75 |

<details>
<summary>Đáp án và cách phát hiện hai lỗi thường gặp</summary>

Retail có 2 dòng thuộc cùng mã A, sales 1.000, profit 40 và margin 4%. Lấy trung bình hai tỷ lệ 10% và −50% sẽ ra −20%, làm đảo dấu kết quả. Dòng thứ hai lỗ nhưng tổng profit của A vẫn dương. Business có 1 dòng, sales 500, profit 75 và margin 15%.

Retail có sales gấp đôi Business nhưng margin thấp hơn 11 điểm phần trăm. Với mẫu này nên kiểm tra dòng lỗ và cơ cấu sản phẩm của Retail. Ba dòng chưa đủ để đề xuất giảm chiết khấu. Các con số trên chỉ là đáp án bài tập.

</details>

### Buổi 7 · Kiểm chứng B01 trên Gold

1. **Chốt phạm vi trước khi xếp hạng.** Chọn một thị trường, kỳ đủ dữ liệu và đơn vị tiền có thể so sánh. Ghi `_extraction_id`, kỳ theo `order_date`, ý nghĩa sales/profit, ngưỡng số dòng tối thiểu và cách xử lý nhóm chưa xác định. Nếu chưa xác nhận được đơn vị, chỉ báo giá trị theo nguồn và nêu rõ giới hạn so sánh.
2. **Đặt tiêu chí điều tra.** Ví dụ thực hành với ít nhất hai phân khúc đủ điều kiện, chọn nhóm có sales lớn nhất trong các nhóm có margin dưới margin chung cùng phạm vi. Ghi tiêu chí trước khi xem kết quả. Báo đồng hạng hoặc không có ứng viên nếu cần. Đây là quy tắc ưu tiên cho bài học, chưa phải mục tiêu kinh doanh.
3. **Tự viết hai truy vấn độc lập.** Từ [fact dòng bán](../../dbt/models/gold/fct_order_lines.sql), tính số dòng, sales, profit và margin theo phân khúc. Từ [mart tháng](../../dbt/models/gold/mart_monthly_performance.sql), cộng lại `line_count`, sales, profit và tính lại margin cho cùng phạm vi. Dùng `SUM(profit) / NULLIF(SUM(sales), 0)` khi tiền đầy đủ. Ghi số dòng thiếu tiền, giữ nhóm unknown trong đối soát và dừng xếp hạng nếu thiếu dữ liệu làm sai so sánh.
4. **Tìm điều có thể đảo kết luận.** Đối soát từng nhóm và tổng, rồi tách theo category hoặc tháng. Chênh lệch margin còn tồn tại giữa các nhóm có cơ cấu sản phẩm tương tự không? Nếu thay kỳ hoặc loại một sản phẩm lớn làm đảo thứ hạng, báo rõ độ nhạy đó.
5. **Viết một trang cho người ra quyết định.** Nêu kết quả có số liệu và mốc so sánh, quy mô phần dữ liệu bị thiếu, một cách giải thích khác, hành động kiểm tra tiếp và chỉ số theo dõi. Đính kèm SQL, mã snapshot/build và bảng đối soát tổng hợp. Tránh đưa thông tin định danh khách hàng vào báo cáo.

**Mẫu tự điền** · Trong [kỳ, thị trường], [phân khúc] chiếm [x%] sales và có margin [y%], thấp hơn [z điểm phần trăm] so với [mốc]. Khi tách theo [nhóm sản phẩm], [kết quả]. Đề nghị [người phụ trách] kiểm tra [giả thuyết] bằng [hành động] và theo dõi [KPI] trong [kỳ]. Kết luận có thể thay đổi nếu [giới hạn].

### Mở rộng sau B01

| Bài | Quyết định cần hỗ trợ | Sản phẩm tự làm và điều kiện đạt |
| --- | --- | --- |
| B02 · Discount | Nhóm chiết khấu nào cần rà soát? | Bảng theo mức discount trong cùng category, segment và kỳ, kèm cỡ mẫu, margin và tỷ lệ **dòng** lỗ. Xác nhận thang đo trước khi chia nhóm. Chỉ kết luận về mối liên hệ. |
| B03 · Product mix | Kết quả phụ thuộc vào sản phẩm nào? | Xếp hạng theo `product_code`, tính tỷ trọng sales tích lũy và đóng góp profit. Đối soát phần còn lại và unknown. Không gộp mã chỉ vì trùng tên. |
| B04 · Xu hướng | Tháng nào cần điều tra và nhóm nào đóng góp nhiều nhất vào biến động? | Lập lịch tháng đầy đủ, so đúng tháng cùng kỳ. Thử bỏ một tháng trên dữ liệu giả. YoY phải để trống khi thiếu kỳ gốc hoặc mẫu số bằng 0. |

**Tự nghiệm thu** khi người khác có thể chạy lại SQL, giải thích đơn vị phân tích, kiểm tra chênh lệch và biết dữ liệu nào còn thiếu để ra quyết định. AOV, tỷ lệ đơn lỗ, RFM và giỏ hàng chờ xử lý xung đột `order_id`. Một kết luận có căn cứ về giới hạn dữ liệu cũng là đầu ra hợp lệ.

## 1. Mục tiêu

Tạo một luồng phân tích có thể giải thích và chạy lại:

```text
Vấn đề / quyết định kinh doanh
    → câu hỏi phân tích
    → metric contract và grain
    → raw / Bronze contract → dbt Silver / Gold + tests
    → SQL và bằng chứng
    → insight, hành động đề xuất, cách kiểm chứng
```

Mỗi model phải phục vụ câu hỏi hoặc kiểm soát chất lượng cụ thể. Không cần một mart cho mỗi câu hỏi. Giữ kiến trúc Docker hiện tại trong chặng này; Airflow/CDC/dashboard là backlog sau các kết quả phân tích đầu tiên, trừ việc kỹ thuật cần thiết để chạy dbt đúng candidate/resource/lock.

Vai trò Commercial/Finance/CRM dưới đây là **stakeholders giả định của bài tập**, chưa phải người đã được phỏng vấn hoặc yêu cầu doanh nghiệp đã xác nhận.

## 2. Những câu hỏi business cần làm rõ trước

| Câu hỏi cần chốt | Tại sao ảnh hưởng kết luận? | Nơi xác minh |
| --- | --- | --- |
| Ưu tiên tăng sales, tăng profit hay giảm đơn lỗ? | Quyết định cách xếp hạng và trade-off | Người dùng/giả định bài tập; đề xuất ưu tiên profit cùng sales/margin |
| sales trước hay sau discount; profit đã trừ những chi phí nào? | Tránh trừ discount hai lần hoặc gọi profit là net profit | Tài liệu nguồn/source owner; không thể suy ra chắc chắn chỉ từ số |
| Đơn vị tiền tệ là gì, đã chuẩn hóa giữa thị trường chưa? | Chưa rõ thì tổng tiền/ranking xuyên thị trường chưa đủ ý nghĩa tài chính | Metadata nguồn, không suy diễn currency từ country |
| Một order_id nhận diện đơn trong scope nào? | AOV, đơn lỗ, RFM và basket đều phụ thuộc order grain | Profiling và business definition; kiểm customer/date/segment/header |
| product_code có phải SKU nghiệp vụ không? | Ranking và basket theo mã có thể khác ranking theo sản phẩm thật | Profiling code/name/category và xác nhận nguồn |
| Kỳ dữ liệu có đủ/tháng nào còn dở, comparison period là gì? | Tránh so tháng chưa đủ với tháng đủ hoặc YoY thiếu baseline | Date coverage và snapshot metadata |
| Orphan/null xử lý và công bố thế nào? | Không bỏ doanh thu hoặc che nhóm chưa phân loại | Policy preserve_and_report; LEFT JOIN, unknown flags và coverage |
| VIP, inactivity và minimum basket support chọn theo căn cứ nào? | Không biến ngưỡng tùy ý thành kết luận churn/cross-sell | Distribution/cadence mua và giả định được ghi rõ |

Chưa có câu trả lời thì ghi open/provisional và phạm vi kết luận bị hạn chế. Không điền currency, churn window, support threshold hoặc KPI target giả cho đủ tài liệu.

## 3. Backlog câu hỏi theo quyết định

Các B-ID tổ chức bài toán; Q01–Q15 trong context là bộ query hỗ trợ, không phải 15 insight đã có.

| Ưu tiên | Vấn đề / câu hỏi | Quyết định được hỗ trợ | Metrics / cuts | dbt đầu ra dự kiến | Query liên quan |
| --- | --- | --- | --- | --- | --- |
| P1 · B01 | Sales và profit phân bổ ra sao? Nhóm nào sales lớn nhưng margin thấp, phần lỗ tập trung ở đâu? | Commercial/Finance chọn nhóm cần điều tra trước | Sales, profit, margin, loss-order rate; market/segment/category | fct_order_lines, fct_orders; analyses trên facts | Q1, Q2, Q6, Q7, Q10 |
| P1 · B02 | Discount cao có đi cùng margin thấp/đơn lỗ cao không, trong các nhóm sản phẩm và kỳ tương đương? | Rà pricing/promotion, chọn giả thuyết cần thử | AVG discount theo dòng, phân bố discount, profit/margin, loss rate; category/segment/time | Facts + analysis discount; chỉ tạo mart nếu cần dùng lại | Q5, Q7 |
| P1 · B03 | Sản phẩm nào đóng góp sales/profit; tập trung vào một số mã và thay đổi mix có đáng chú ý không? | Rà danh mục và nhóm ưu tiên; không tự kết luận đặt thêm tồn kho | Quantity, sales/profit share, margin; product/category/time | mart_product_performance | Q3, Q12 |
| P1 · B04 | Sales/profit thay đổi theo thời gian thế nào, nhóm nào đóng góp phần thay đổi? | Chọn market/segment/category cần drill-down | Monthly sales/profit, order count, AOV; YoY khi đủ kỳ | mart_monthly_performance | Q11 + facts |
| P2 · B05 | Giá trị mua tập trung ở khách nào; nhóm mua nhiều nhưng lâu chưa quay lại là ai? | CRM xây danh sách ưu tiên đánh giá theo rule | RFM, observed repeat purchase, cohort/window đủ quan sát | mart_customer_rfm; customer history | Q4, Q8, Q13, Q14 |
| P2 · B06 | Có tập sản phẩm mua cùng đủ dữ liệu và đáng thử bundle không? | Đề xuất bundle hypothesis để kiểm chứng | Multi-product orders, pair count/support/confidence/lift | Order-products bridge, mart_market_basket khi đủ điều kiện | Q9, Q15 |

Các câu hỏi trên là hướng kiểm tra, chưa khẳng định có nhóm margin thấp, có discount gây lỗ hoặc có combo hiệu quả. Những yếu tố như tồn kho, CAC, logistics, giá đối thủ chưa có nên không kết luận ROI hoặc tối ưu danh mục toàn diện.

## 4. Metric framework tối thiểu

Ba KPI đầu ra đề xuất, chỉ dùng trong phạm vi có đơn vị/semantic tương thích:

| KPI | Định nghĩa dự kiến | Giá trị và giới hạn |
| --- | --- | --- |
| Source-reported profit | SUM(profit) ở grain sales line | Đo đóng góp tuyệt đối; chưa gọi net profit khi chưa rõ chi phí |
| Profit margin | SUM(profit) / NULLIF(SUM(sales), 0) | Kiểm chất lượng sales; không AVG margin theo dòng hoặc theo nhóm |
| Source-reported sales | SUM(sales) ở grain sales line | Đo quy mô; không tối ưu một mình khi profit/margin xấu đi |

Driver dùng khi drill-down: số order keys hợp lệ và AOV = sales/order count; quantity/product mix; discount theo dòng hoặc bucket đã chốt. Không suy ra gross sales, cost, incremental sales do promotion hoặc LTV dự báo từ các trường hiện có.

Guardrails: loss-order rate = số đơn có tổng profit < 0 / số đơn hợp lệ; coverage của dimension lookup/null và phần sales/profit chưa phân loại. Loss-order rate phải tính sau order roll-up, không lấy số dòng profit âm làm số đơn lỗ. Unknown product/region vẫn thuộc tổng và được công bố riêng.

Chưa đặt targets kinh doanh: cần baseline, kỳ so sánh và người quyết định trước. Đây là metric design, không phải kết quả KPI hoặc lời khuyên đầu tư thực tế.

## 5. Metric contract trước mỗi câu trả lời

Mỗi metric/analysis cần ghi đủ bảng dưới; chưa có thông tin thì đánh dấu **open/provisional**, không tự điền giả định vào model như sự thật:

| Trường | Phải làm rõ |
| --- | --- |
| Question / decision | B-ID, Q-ID nếu có; ai giả định sẽ xem xét quyết định gì |
| Definition | Công thức, numerator/denominator; ratio of sums hay average; sales/profit semantics |
| Population / grain | Lines, orders, customers hay pairs; eligibility và exclusions có audit |
| Units / dimensions | Currency, discount scale; market/segment/category có mapping nào |
| Time | Window, full/partial periods, comparison, as_of_date; chưa tự dùng ngày hôm nay cho dataset lịch sử |
| Null / unknown | Cột nào required, cột nào được null; phần chưa match dimension/missing money đóng góp bao nhiêu |
| Evidence / ownership | Source/model/SQL, extraction_id, analysis_run_id, code hash/revision; rule được ai/giả định nào chốt |
| Decision limits | Điều gì có thể kết luận, điều gì chỉ là giả thuyết; cách kiểm chứng tác động |

Không gọi tổng tài chính của đơn có thiếu giá trị tiền là hoàn chỉnh chỉ vì SUM bỏ qua null. Nếu chưa chốt missing-money policy thì block metric liên quan hoặc công bố rõ population hợp lệ và phần không đánh giá được. Customer count toàn bộ dimension khác buyer count; revenue của buyer khác tất cả đăng ký trong customer.

## 6. Điều kiện nghiệm thu theo câu hỏi

| Nhóm | Phân tích tối thiểu | Điều kiện đủ để trình bày | Bước xử lý khi thiếu điều kiện |
| --- | --- | --- | --- |
| B01 | Totals → market/segment/category; sales cùng profit/margin; đơn lỗ sau roll-up | Money semantics/currency scope; line/order grain; unknown coverage và totals khớp | Chỉ báo source-reported values trong scope xác định; giữ order metrics provisional |
| B02 | Discount distribution/buckets trong cùng category/segment/kỳ; margin/loss rate | Discount scale và null policy; nhóm so sánh cùng scope; đủ sample | Profiling trước; không tự nhân sales với 1-discount hoặc tuyên bố causal uplift |
| B03 | Product/category contribution, concentration và thay đổi mix | Product identity, distinct keys, quantity/sales/profit share đối soát được | Báo theo source product_code với caveat; không gộp mã chỉ vì trùng tên |
| B04 | Monthly change, contribution của từng nhóm; YoY khi đủ baseline | Calendar spine, full/partial period flags, đúng tháng năm trước và currency scope | Trả YoY null nếu thiếu baseline hoặc denominator không hợp lệ; không coi thiếu dữ liệu là 0 |
| B05 | Observed repeat và RFM tại một as-of/window cố định | Order scope, thời gian quan sát, eligibility, ties/scoring và inactivity rule | Ghi rule-based risk; không gọi là churn thật hoặc predicted LTV |
| B06 | Multi-product orders, pair count/support/confidence/lift | Distinct product/order, population gồm đơn một sản phẩm hợp lệ; minimum count/support đã chốt | Giữ ở hypothesis; không suy lift > 1 thành hiệu quả bundle đã chứng minh |

Các kiểm tra business này được cụ thể hóa thành test matrix trong [plan raw → Gold](raw-to-gold.md#tests). Không ép tạo mart riêng cho từng query. Dashboard chỉ là kênh trình bày các metric đã có contract và evidence.

## 7. Quy tắc giữ chất lượng kết luận

- Unique/not-null tại đúng grain; không ép order_id unique ở sales line hoặc gộp product theo tên.
- Giữ toàn bộ sales orphan, LEFT JOIN và công bố unknown/null coverage; baseline product=2/region=2 là số dòng kỹ thuật, không phải ngưỡng cố định cho mọi snapshot.
- Sau joins và roll-up phải đối soát keys/counts/totals. Không MIN/MAX một header xung đột để che lỗi order grain.
- Monthly dùng cùng kỳ/đơn vị; RFM dùng fixed as-of/window, nêu right-censoring khi so cohorts; basket không self-pair và không nhân count theo quantity.
- PII không xuất nguyên rows/email/tên vào reports public hoặc dashboard chỉ cần aggregates.
- Không chọn target KPI, churn window, discount threshold hoặc basket support tùy ý rồi coi là chuẩn business. Ghi căn cứ và sensitivity nếu dùng rule học tập.

## 8. Mẫu insight và evidence

```text
Business question: B-ID / Q-ID và quyết định cần hỗ trợ
Observation: metric + đơn vị + kỳ + population + comparison
Evidence: model/grain, SQL path, extraction_id, code/run metadata
Materiality: quy mô tuyệt đối, tỷ trọng, độ phủ/đủ mẫu
Interpretation: giải thích có thể, alternative explanations
Action: đề xuất ai xem xét việc gì; chưa gọi là tác động đã chứng minh
Validation: thêm dữ liệu hoặc thử nghiệm nào để xác nhận giả thuyết
Limitations: currency, cost scope, missing keys, thời gian quan sát
```

Ví dụ **câu hỏi**, không phải kết quả: “Trong cùng category/segment/kỳ, nhóm discount cao có margin và loss-order rate khác nhóm còn lại như thế nào?”. Nếu khác, kiểm product mix/selection effects trước khi đề xuất thử thay đổi discount. Quan sát chưa chứng minh quan hệ nhân quả.

Đầu ra hướng tới 3–5 phát hiện có bằng chứng; ít hơn nếu chưa đủ dữ liệu. Mỗi phát hiện có SQL có thể chạy lại, scale/coverage, caveat, hành động đề xuất và cách kiểm chứng. Không ép đủ số lượng insight.

## 9. Phạm vi và thứ tự ưu tiên

1. Đối chiếu các định nghĩa còn mở ở mục 2 với dữ liệu đã kiểm đến Gold. Chỉ tạm hoãn chỉ số phụ thuộc định nghĩa chưa chốt.
2. Dùng `fct_order_lines` và các mart đã có cho B01–B04. Phân tích dòng lỗ và discount theo dòng trước. AOV và tỷ lệ đơn lỗ chờ quy tắc xác định khóa đơn.
3. Viết báo cáo evidence; sau đó Streamlit đọc Gold release đã kiểm. Airflow/CDC mở rộng theo nhu cầu học sau P1.
4. B05/B06 khi đủ observation window, product/order identity, scoring và support rules.

Dataset hiện không có ad spend, clickstream/funnel, inventory, returns hoặc cost breakdown đầy đủ. Không suy CAC/ROAS, conversion, stock-out, return rate, nguyên nhân churn hoặc ROI toàn diện từ bốn bảng này.

## 10. Nguồn, bằng chứng và điểm còn mở

- Nguồn bài tập: [Xóm E-Com](https://dataset.xomdata.com/datasets/schema/e_commerce); [Q01–Q15](../context.md) là query backlog chi tiết.
- [Data modeling](../data-modeling.md) ghi grain/metrics; [architecture](../architecture.md) mô tả thành phần. [Plan raw → Gold](raw-to-gold.md) là đầu mối implementation, test matrix và records kiểm chứng.
- Source types/keys ở [table_contracts.py](../../ingestion/sources/table_contracts.py), Bronze SQL ở dbt/models/bronze. Trạng thái được đối chiếu với code/records local, không phải đọc lại warehouse hay chạy phân tích kinh doanh ngày 25/10.
- Stakeholders, operating cadence và mục tiêu kinh doanh là giả định học tập; chưa phỏng vấn stakeholder, chưa xác nhận currency/sales/profit semantics ngoài nguồn, chưa đặt targets hoặc chứng minh tác động.

Hai plan này thay thế các plan rời theo ngày; evidence kỹ thuật cũ đã gộp vào raw-to-gold để không mất dấu các lần chạy.


## 11. Điều chỉnh sau đối chiếu VN_commerce · 29/10/2026

**Quyết định:** học độ chặt của source/metric contracts, quality marts, tests/fixtures và luồng publish của VN; giữ hướng commercial analytics trên sales-line/dimensions của project này. So sánh theo [code review và nguồn commit cụ thể](raw-to-gold.md#comparison), không chỉ README hoặc cùng nhãn ecommerce.

| Câu hỏi | VN_commerce có thể bảo vệ từ nguồn hiện tại | Ecom nên làm |
| --- | --- | --- |
| “Có bao nhiêu đơn?” | Masked order IDs chưa đủ; dùng observation_count, không COUNT DISTINCT mask để suy số đơn | Báo sales_line_count trước; order_count/AOV chỉ sau xác minh order scope/header |
| “Bao nhiêu doanh thu/lợi nhuận?” | Observed item price × quantity theo currency; header amounts/fees không được cộng như line values; chưa gọi verified GMV/profit | Dùng sales/profit nguồn trong unit/scope đã xác định; không sales×quantity hoặc trừ discount thêm khi chưa xác nhận semantics |
| “Kênh/trạng thái/vận hành?” | Có source channels, status mapping và một phần delivery timestamps; phải tách return request/returned và SLA coverage | Không import KPI status/SLA/returns vào B01–B06 vì 4 nguồn không có các trường tương ứng |
| “Khách hàng/sản phẩm mua lại?” | Observation ID dựa trên file không phục hồi business identity đã mask hoặc matched SKU | Customer/product dimensions mở cơ hội B03/B05/B06, nhưng product_code là SKU và order/customer continuity vẫn cần chứng minh |

### Ưu tiên phân tích sau điều chỉnh

1. **B01/B02 bắt đầu tại grain line:** profit/sales/margin và discount distribution theo các nhóm có semantic tương thích, kèm unknown/missing coverage. Có thể điều tra dòng lỗ, nhưng không đổi nhãn thành “đơn lỗ”. Q7 và loss-order rate chờ order gate.
2. **B03/B04 sau line facts:** product/monthly contribution từ cùng snapshot và population, period/currency caveats rõ. Giữ marts hẹp, chỉ thêm dimensions hoặc intermediate models khi phục vụ query/reuse/test cụ thể.
3. **B05/B06 giữ P2:** không rút ra churn, repeat-order hoặc cross-sell từ identity chưa được xác minh. Nếu key audit không đạt thì báo giới hạn/các quan sát còn đáng tin, không tự chế khóa để chạy cho đủ câu hỏi.
4. **Quality + metadata là điều kiện trình bày:** thêm mart_data_quality/mart_pipeline_metadata theo plan kỹ thuật; dashboard biết số sales lines, unknown keys, missing money, extraction instant, date coverage và build time. Đây là guardrails kỹ thuật, không tạo thêm primary commercial KPI hoặc coi test pass là insight.

Không sao chép VND/SGD, mapping order_status, observation_id hoặc weighted unit-price metrics của VN thành contract ở ecom khi không có bằng chứng nguồn. Tương tự, không dùng công thức margin/sales/profit của ecom để suy lợi nhuận của VN. Context và metric grain quyết định model, công cụ chỉ thực thi.

Chọn **một lát cắt từ nguồn tới câu trả lời đã kiểm chứng**, rồi mở rộng câu hỏi. VN đã có E2E code/fixture CI nên là ví dụ về hoàn thiện đầu ra; không coi đó là benchmark hiệu năng hoặc bằng chứng nó đúng hơn cho dataset này.
