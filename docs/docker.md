# Chạy môi trường e-commerce bằng Docker

[Sổ lệnh để copy vào Notepad](docker-commands.txt) dùng PowerShell 7, chia theo từng việc: kiểm tra, bật PostgreSQL có sẵn, build, bootstrap/extract, audit và dừng có điều kiện. Chỉ copy nhóm cần dùng; không chạy cả file như script. [Kết quả kiểm môi trường ngày 26/10/2026](#8-kiểm-môi-trường-ngày-26102026) ở cuối trang.

Môi trường dev dùng Python, psycopg, DuckDB và dbt-duckdb trong Docker. PostgreSQL dùng chung service với database và role riêng. Trên snapshot 24/10, [mốc C4](plans/raw-to-gold.md#evidence) ghi nhận 14 model và 136 test. Xem [cách build/test](#dbt-checks) và [kiểm tra offline](#offline-dbt).

## 1. Hiểu đúng thành phần đang dùng

```mermaid
---
config:
  look: classic
---
flowchart LR
    CSV[4 CSV local<br/>mount chỉ đọc] --> R[Container ecom-runtime<br/>chạy theo lệnh rồi tự xóa]
    R -->|ecom_reader: đọc nguồn| PG[(PostgreSQL dùng chung<br/>DB ecom_source_dev)]
    O[Owner runtime<br/>chỉ dùng khi bootstrap] -->|ecom_owner: ghi nguồn| PG
    R --> B[(ecom-dev-build<br/>DuckDB candidate + writer lock)]
    R --> A[(ecom-dev-artifacts<br/>logs và báo cáo kiểm tra)]
    R --> G[(ecom-dev-releases<br/>dành cho Gold publish sau này)]
    AF[Airflow dùng chung<br/>chưa tích hợp DAG ecom] -.-> R
```

Không có DuckDB server, MinIO hay PostgreSQL container mới. `compose.shared.yaml` dùng network `laplaptech-lab` và warehouse hiện có. Build image không nạp CSV hoặc secrets vào image. Hai service `runtime` và `owner` dùng cùng image nhưng chỉ được mount mật khẩu đúng vai trò; mặc định dùng reader.

| Thành phần | Cấu hình |
| --- | --- |
| Image | `ecom-runtime:local-v1`, Python base ghim digest; dependencies trong `requirements.lock.txt` |
| Runtime | 1024 MiB RAM, 1 CPU, 256 PID, không swap; chạy user 10001, root filesystem chỉ đọc |
| DuckDB/dbt | 512 MB memory, 1 thread, spill tối đa 1 GB trong build volume |
| PostgreSQL source | `ecom_source_dev`; schemas `e_commerce`, `pipeline_meta` |
| Owner / reader | `ecom_owner` / `ecom_reader`, đều không có quyền admin; connection limit 4 / 2 |
| Credentials | `.local/secrets/owner.password`, `.local/secrets/reader.password`, không commit |
| Resource policy | `projects.ecom.tasks.refresh`: 1024 MiB/1 CPU, 2 slot trong pool chung; chưa có DAG sử dụng |

## 2. Bật PostgreSQL nguồn

Mở Docker Desktop trước. Với platform trên máy maintainer, chỉ bật warehouse:

```powershell
Set-Location 'D:\Dev\Project\airflow-platform'
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml start --wait --wait-timeout 60 warehouse-laplaptech
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml ps warehouse-laplaptech
```

Lệnh `start` dùng container đã có, không recreate shared service; chỉ dùng khi đủ ngân sách và không có thao tác thay shared services đồng thời. Máy mới chưa có container phải onboard theo platform trước, không tự tạo lại database/users của máy đang dùng. Chờ `healthy`. Các lệnh CLI môi trường yêu cầu **shared scheduler đang tắt** để tránh Airflow đồng thời nhận job ngoài cửa sổ kiểm tra thủ công. Platform hiện không có Manager web riêng: người vận hành phối hợp pause lịch bằng Airflow UI, chờ mọi queued/running runs/tasks và runtime containers kết thúc, kiểm clients SQL ngoài Airflow rồi mới dừng scheduler/chuyển sang cửa sổ CLI. Không tự tắt công việc project khác. Khi tích hợp DAG sau này, dùng `BudgetDockerOperator`; không cần tắt scheduler để chạy qua Airflow.

Người clone chưa có platform phải đọc quy ước của platform mình đang dùng và cấp DB/roles theo phần dưới. **Compose standalone cho người chưa có shared platform chưa được triển khai.** Không chạy bootstrap LapLapTech để ghi đè workspace chung.

## 3. Cấu hình lần đầu

```powershell
Set-Location 'D:\Dev\Project\e_commerce'
.\scripts\Initialize-LocalEnv.ps1
docker compose -f compose.shared.yaml config --quiet
```

Script tạo root `.env` từ mẫu và sinh hai mật khẩu ngẫu nhiên riêng. Chạy lại giữ nguyên file và mật khẩu hiện có. Không cần activate venv hoặc cài Python packages trên Windows. Các script dùng PowerShell 7 và Docker CLI.

Trên máy này database/roles đã được cấp. Khi setup một shared warehouse mới tương thích, admin chạy **một lần**, sau khi kiểm tra đúng target:

```powershell
.\scripts\Provision-SharedSource.ps1
```

Script quản trị này khóa vào container/role admin hiện tại của platform, kiểm PostgreSQL 16 và database `postgres`, rồi tạo database/roles riêng nếu **tất cả đều chưa tồn tại**. Nó không reset password hoặc xóa DB có sẵn; trạng thái tạo dở phải được kiểm tra trước khi thử lại. Runtime không nhận credential admin. Script tạo hai schema rỗng và default privilege SELECT cho bảng do owner tạo trong `e_commerce`; không tạo bốn bảng nghiệp vụ. Reader không được ghi nguồn hoặc truy cập `pipeline_meta`.

Khi thêm máy khác, điều chỉnh phần admin target có chủ đích theo contract của platform đó. Trong registry vận hành phải có entry `ecom/refresh` theo [mục 7](#7-registry-ecom); wrapper sẽ từ chối nếu chưa đăng ký.

## 4. Build và kiểm tra

```powershell
Set-Location 'D:\Dev\Project\e_commerce'
$ecomPlatformDir = 'D:\Dev\Project\airflow-platform'
.\scripts\Invoke-Dev.ps1 -Action Build -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action Versions -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action Check -Role reader -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action Check -Role owner -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action DbtDebug -PlatformDir $ecomPlatformDir
```

`Invoke-Dev.ps1` đọc registry thật, kiểm scheduler đang tắt, giới hạn của container đang chạy và phần RAM còn lại, rồi chạy Compose với đúng resource cap. Đây là kiểm tra tại thời điểm bắt đầu: không đồng thời bật stack hoặc chạy writer khác trong cửa sổ CLI. Docker BuildKit có tiến trình build riêng; phép tính này không phải trần RAM riêng cho từng bước build. Build khi các project nặng đang tắt, như lần triển khai ban đầu.

`Check` xác thực mật khẩu qua TCP, đúng database/user, role không có quyền admin, schema ACL; thử ghi/đọc DuckDB và các volume bằng dữ liệu tổng hợp rồi xóa file thử. Nó không đọc/in các dòng khách hàng. Trước bootstrap có `source_tables: 0`, sau bootstrap thành công phải có 4 bảng. `input_files_present: false` nghĩa thiếu CSV local, không phải PostgreSQL lỗi.

`DbtDebug` dùng DuckDB tạm trong build volume và profile thật; thành công có `All checks passed`. Review 24/10 đã build 4 Bronze views nhưng chưa có dbt test nodes; checkpoint 06/12 đã bổ sung và chạy đạt 35 tests theo mục 9. dbt debug không thay thế build hoặc quality tests. Bootstrap/Extract và DbtBuild/DbtTest dùng `.writer.lock`; runner refresh sau này phải giữ lock xuyên các stage; sau extract phải đóng DuckDB trước khi gọi dbt.

Report cuối lưu trong volume `ecom-dev-artifacts` tại `environment-latest.json`. `dbt debug` có log theo lần chạy; kiểm tra và dọn artifacts đúng project theo nhu cầu, không có retention tự động. Input CSV và file report không được bake vào image.

## 5. Bật/tắt và kiểm tra nhanh

```powershell
Set-Location 'D:\Dev\Project\e_commerce'
docker compose -f compose.shared.yaml ps -a
```

Runtime dùng `run --rm`, kết thúc là container tự xóa; không cần giữ Python/dbt chạy ngầm. Không dùng `docker compose up -d` để duy trì job môi trường. PostgreSQL chung vẫn chạy và có thể phục vụ project khác; chỉ dừng warehouse khi đã xác nhận mọi consumer của nó đều ngừng. Không dùng `down -v` để tắt: named volumes chứa state của project.

Đăng nhập bằng DataGrip/DBeaver từ Windows:

| Trường | Giá trị |
| --- | --- |
| Host | `127.0.0.1` |
| Port | `WAREHOUSE_HOST_PORT` từ `.env` platform, hiện `55434` |
| Database | `ecom_source_dev` |
| User | `ecom_owner` để bootstrap; `ecom_reader` để đọc |
| Password | Đọc đúng file local của role trong `.local/secrets/` trên máy mình |

Nếu báo sai mật khẩu, dùng lại file secret đã provision. Sửa `.env` hoặc sinh file secret mới không tự đổi mật khẩu trong volume PostgreSQL. Không xóa volume hay reset tài khoản của project khác để chữa lỗi đăng nhập.

### Mở DuckDB bằng DataGrip

DuckDB ở đây là database file, không có host/port/user/password như PostgreSQL. **Bản Windows dưới đây là inspection copy layout Bronze cũ**, chưa được thay sau lần extract raw mới; không dùng nó với dbt raw source declarations hiện tại. Các truy vấn bronze bên dưới chỉ dành cho bản legacy này. Bản đã xuất cho Windows:

`D:\Dev\Project\e_commerce\.local\datagrip\ecom_analytics.duckdb`

1. DataGrip → **New → Data Source → DuckDB**; chọn kiểu kết nối bằng file.
2. Chọn file trên; tải driver **org.duckdb:duckdb_jdbc:2.0.0** để khớp runtime.
3. Trong Advanced đặt `duckdb.read_only=true`, `memory_limit=512MB` và `threads=1`. Có thể bật thêm Options → Read-only. Không dùng tài khoản PostgreSQL cho DuckDB.
4. Test Connection; trong Schemas chọn **bronze** rồi Apply/OK.

JDBC URL tương đương cho driver 2.0.0 (Connection type: URL only):

```text
jdbc:duckdb:D:/Dev/Project/e_commerce/.local/datagrip/ecom_analytics.duckdb;duckdb.read_only=true;memory_limit=512MB;threads=1
```

Kiểm tra trong query console:

```sql
SELECT 'customer' AS table_name, count(*) AS row_count FROM bronze.customer
UNION ALL SELECT 'product', count(*) FROM bronze.product
UNION ALL SELECT 'region', count(*) FROM bronze.region
UNION ALL SELECT 'ecom_sales', count(*) FROM bronze.ecom_sales;
```

Bản copy đã được kiểm tra read-only và khớp hash/rows/nulls/totals của candidate: 17.415 / 28.356 / 3.828 / 51.290 dòng. Đây là snapshot phục vụ kiểm tra, **không tự cập nhật** sau lần Extract tiếp theo. Không trỏ DataGrip trực tiếp vào build volume đang có writer. Khi muốn thay bản copy, ngắt kết nối DataGrip trước và chỉ copy candidate đã đóng writer/đạt đối soát.

Mở bản copy này không cần bật Docker/PostgreSQL. Query chạy trong process DataGrip trên Windows, nên RAM của DataGrip không nằm trong giới hạn container Docker. File chứa dữ liệu khách hàng, giữ private; `.local/datagrip` đã được Git ignore. `receipt.json` cạnh file ghi extraction_id, phiên bản, checksum và counts, không có mật khẩu.

Tham khảo: [DataGrip DuckDB](https://www.jetbrains.com/help/datagrip/duckdb.html), [JDBC read-only và giới hạn tài nguyên](https://duckdb.org/docs/2.0/clients/java/connecting).

### Vì sao không thấy ecom container nhưng Docker vẫn dùng RAM?

- Container runtime ecom chỉ chạy lúc Bootstrap/Extract rồi tự xóa bằng `run --rm`; nó không chạy nền sau khi hoàn tất.
- `warehouse-laplaptech` nằm trong stack **airflow-platform** nhưng là PostgreSQL dùng chung, chứa cả database ecom_source_dev. Vì vậy ecom không có một PostgreSQL container mang tên riêng.
- Lần kiểm tra 24/10/2026: chỉ warehouse chạy, khoảng 59 MiB. Airflow và BrewLite đã dừng; không có ecom runtime còn chạy.
- RAM trong thanh trạng thái Docker Desktop gồm Docker/WSL và cache. Không dùng số vài GB đó để kết luận ecom vẫn chạy. Trần 1 GiB/container là giới hạn tối đa, không phải bộ nhớ luôn giữ sẵn.
- Máy đã có `autoMemoryReclaim=gradual` để Windows thu hồi cache dần. Dữ liệu và image trên ổ đĩa vẫn tồn tại khi container dừng; xóa file backup không giải phóng RAM của WSL.

```powershell
docker ps --format '{{.Names}} | {{.Status}}'
docker stats --no-stream
```

PostgreSQL vẫn cần chạy khi đọc nguồn hoặc extract lần mới. Chỉ dừng warehouse chung sau khi mọi consumer không còn dùng; không dùng `down -v` hoặc ép shutdown WSL để xử lý số RAM trên UI. Xem [Docker WSL memory reclaim](https://docs.docker.com/desktop/features/wsl/).

### Giữ gì trong .local?

Chỉ cần `secrets/` (hai mật khẩu đang dùng) và `datagrip/` (bản DuckDB xem local cùng receipt). Các thư mục cleanup, dependency-resolver và backup trước chỉnh sửa đã được xóa sau khi kiểm chứng hệ thống; chúng không tham gia runtime. Không xóa secrets để dọn cache; provisioning database cũ không tự tạo lại đúng mật khẩu.

## 6. Bootstrap và extract

```powershell
Set-Location 'D:\Dev\Project\e_commerce'
$ecomPlatformDir = 'D:\Dev\Project\airflow-platform'
.\scripts\Invoke-Dev.ps1 -Action Bootstrap -Role owner -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action Extract -Role reader -PlatformDir $ecomPlatformDir
```

Bootstrap tự tạo bảng từ typed contract, COPY bốn CSV và ghi ledger trong một transaction; không chạy SQL DDL riêng. Cùng baseline chạy lại là skipped, không reset nguồn. Extract đọc một PG snapshot, ghi candidate mới và đối soát hash/counts/nulls/totals trước khi xác nhận `validated_raw`, `storage_schema: raw`. Python không tạo Bronze/Silver/Gold; các lớp đó do DbtBuild tạo. Candidate mới không sửa/xóa candidate Bronze cũ.

Lần đổi raw đã kiểm ngày 24/10/2026: extraction_id `28f756d06b334dfca12f078774f00db9`, tổng 100.889 dòng; [record và đường dẫn candidate/receipt](plans/raw-to-gold.md#evidence). Bản DataGrip ở mục 5 vẫn là Bronze cũ.

Receipt bootstrap/extract nằm trong ecom-dev-artifacts theo run_id/extraction_id; candidate ở ecom-dev-build/candidates/extraction_id/ecom_analytics.duckdb. Không có retention tự động. Hướng dẫn code/contract, output và test: [Bootstrap → raw](plans/raw-to-gold.md).

```powershell
python .\tests\integration\test_ingestion.py --platform-dir $ecomPlatformDir
```

Python host chỉ cần stdlib; test dùng PostgreSQL/runtime fixture riêng, không sửa nguồn thật. Cần scheduler OFF và ngân sách fixture PG 384 MiB + runtime 1024 MiB.

Nếu thiếu secret, khôi phục đúng **file mật khẩu cũ**; không tự sinh lại mật khẩu cho DB đã provision. Wrapper dừng trước Docker khi secret là directory/missing. Không copy password vào terminal output hoặc Git.

Phân tích B01–B04 dùng bản build đã đối soát. Chưa có lệnh publish, dashboard hoặc DAG cho e-commerce.

Tham khảo: [Compose services](https://docs.docker.com/reference/compose-file/services/), [dbt-duckdb profile](https://github.com/duckdb/dbt-duckdb), [Psycopg connections](https://www.psycopg.org/psycopg3/docs/api/connections.html).


## 7. Registry ecom

Registry vận hành đã có `projects.ecom`: `dbt_threads=1`, `services={}`, task
`refresh={"memory_mib":1024,"cpus":1}`. Task dùng hai slot trong pool chung;
không thêm service thường trực hoặc tăng pool. DuckDB nằm trong runtime, code
dbt ở `/app/dbt`; Python nạp physical schema `raw`, dbt tạo
`bronze`/`silver`/`gold`. Raw source YAML ở `dbt/models/raw/sources.yml`
chỉ khai báo nguồn. Macro giữ đúng tên schema thay vì ghép thành `silver_gold`;
Bốn Bronze view, năm Silver view và năm Gold table đã có tests và kiểm tra lineage.

Standalone Compose, Gold publication,
DAG distribution và CI còn là các bước triển khai tiếp theo theo
[roadmap](roadmap.md). Khi sửa code Python/dbt/Dockerfile, rebuild bằng Action
Build; không sửa dependencies trong runtime đang chạy hoặc dùng `.venv` TikTok.


## 8. Kiểm môi trường ngày 26/10/2026

Đã kiểm trực tiếp trên máy maintainer. Lúc bắt đầu Docker Desktop chạy nhưng tất cả containers đang tắt. Đã dùng `start --wait` bật riêng warehouse container hiện có để kiểm TCP; không recreate hoặc bật Airflow/BrewLite. Cuối kiểm tra giữ warehouse healthy để dùng CLI, runtime probes tự xóa sau khi kết thúc.

| Kiểm tra | Kết quả |
| --- | --- |
| Docker Engine / Compose | 29.9.2 / v5.6.1; Engine báo 7942 MiB RAM, 6 CPU |
| Ecom + platform Compose | config --quiet đạt, không in resolved env |
| Image / network / volumes | ecom-runtime:local-v1 có sẵn; laplaptech-lab; đủ ecom-dev-build/releases/artifacts |
| Secrets / CSV | Hai secret files tồn tại; đủ bốn CSV trong runtime; không in mật khẩu |
| PostgreSQL reader | TCP vào ecom_source_dev bằng ecom_reader; non-admin; 4 source tables; không CREATE source hoặc USAGE pipeline_meta |
| PostgreSQL owner | TCP bằng ecom_owner; non-admin; 4 source tables; source CREATE và metadata USAGE đúng contract |
| DuckDB / volume probes | Round-trip file tạm và thử artifacts/releases volume đạt; file probes được cleanup |
| dbt debug | All checks passed; profile/project/git và DuckDB connection đạt; không build business models |
| Dependencies runtime | Python 3.13.17, dbt-core 1.12.6, dbt-duckdb 1.11.0, DuckDB 2.0.0, psycopg 3.3.6 |
| Runtime cgroup | 1073741824 bytes RAM, cpu.max=100000/100000, pids.max=256; user 10001 |
| Warehouse limits | 1024 MiB, 1.5 CPU, PID 256, memory swap cap bằng RAM cap |
| Platform audit | Active-mode success, không unmanaged running hoặc OOM; chỉ warehouse healthy |

Resource policy vẫn ecom/refresh=1024 MiB/1 CPU; manual runtime cộng warehouse và reserves cần **3328/8192 MiB**. Sau khi runtime kết thúc, audit active workload là **2304/8192 MiB** gồm warehouse + reserves; đây là phép tính ngân sách theo caps, không phải RAM thực dùng. Metadata đang OFF nên **chưa kiểm live Airflow pool** và không tuyên bố full Airflow stack đã được test.

Audit snapshot local: `reports/docker-review-2026-10-26/platform-audit.json` (Git ignored). Environment report trong ecom-dev-artifacts tại `environment-latest.json`; DbtDebug có logs/target theo environment run. Các lệnh đã chạy: Versions, reader Check, owner Check, DbtDebug, policy/Compose validation, filtered inspect và platform resource audit.

Không chạy lại Bootstrap/Extract, dbt build/data tests hoặc 12 ingestion fixtures trong đợt kiểm này. Raw/Bronze reconciliation gần nhất vẫn là [evidence 24/10](plans/raw-to-gold.md#evidence), không phải kiểm mới ngày 26/10. Root secrets, source data và registrations của project khác được giữ nguyên.

[Sổ lệnh](docker-commands.txt) liệt kê từng action. Extract chỉ tạo raw. Dùng DbtBuild cho các lớp dbt.


<a id="9-rawbronze-build-và-test--đã-kiểm-ngày-06122026"></a>
<a id="dbt-checks"></a>
## 9. Kiểm tra raw và build Bronze, Silver, Gold

```powershell
$ecomPlatformDir = 'D:/Dev/Project/airflow-platform'
# Rebuild image sau thay đổi Python/dbt; không phải dbt build:
.\scripts\Invoke-Dev.ps1 -Action Build -PlatformDir $ecomPlatformDir
$extractionId = '28f756d06b334dfca12f078774f00db9' # Chọn đúng receipt validated_raw của mình
.\scripts\Invoke-Dev.ps1 -Action DbtBuild -ExtractionId $extractionId -Role reader -PlatformDir $ecomPlatformDir
.\scripts\Invoke-Dev.ps1 -Action DbtTest -ExtractionId $extractionId -Role reader -PlatformDir $ecomPlatformDir
```

DbtBuild đối soát receipt, schema, hash và lineage của raw. Dưới `.writer.lock`, dbt chạy trên bản sao riêng `/state/build/dbt/<run_id>/ecom_analytics.duckdb`. Runner so `invocation_id`, phiên bản, lệnh, node, trạng thái và quan hệ phụ thuộc. Sau khi mở lại read-only và đối soát fact cùng hai mart theo nhóm, runner mới thay con trỏ nội bộ `/state/artifacts/dbt-build/<extraction_id>.json`. Nếu thất bại, bản tốt cũ vẫn giữ nguyên. DbtTest dùng bản sao khác của build đạt cùng extraction và hash code dbt. Khi sửa code, rebuild image rồi chạy lại DbtBuild.

Manual wrapper vẫn yêu cầu scheduler OFF và kiểm live budget. Không cần kết nối PostgreSQL để chạy models trên file đã extract; Compose vẫn dùng cấu hình/platform/secrets hiện có. Không tự tắt shared services hoặc reset nguồn. Timeout dbt 300 giây; artifacts/candidates còn giữ để chẩn đoán, chưa có retention tự động.

**Lịch sử** ngày 06/12 đạt 4 model và 35 test. Ngày 07/12 đạt 14 model và 136 test trên cùng snapshot 24/10, cùng 27 nhóm fixture Docker. [Mã lần chạy và bằng chứng](plans/raw-to-gold.md#evidence) thuộc phiên bản trước thay đổi batch và đối soát theo nhóm.

<a id="offline-dbt"></a>
## 10. Kiểm thử cô lập khi không dùng Docker

Từ thư mục gốc, trong môi trường Python 3.13 có dbt CLI và các gói của `requirements.lock.txt`, chạy `python -m tests.offline_dbt`. Script tự tạo thư mục tạm và profile DuckDB riêng. Không cần CSV thật, PostgreSQL hay volume. Bốn bảng giả lập dùng ngày bán trong tháng 1 và tháng 3/2025, mốc trích xuất 01/04/2025 UTC.

Bộ kiểm tra chạy build và test, đối soát với raw, đổi nhãn thị trường, thay một xu, xóa nhóm NULL và ghép sai artifact. Mỗi thay đổi dữ liệu thử nghiệm được rollback. Dùng [fixture Docker](../tests/integration/test_ingestion.py) để kiểm thêm PostgreSQL, role, writer lock và con trỏ bản tốt. Lệnh offline chỉ dùng file tạm.

**Phép đo riêng bước ghi.** Dùng `python -m tests.benchmark_batch` để chạy lại. Python 3.13.15 trên Windows, DuckDB 2.0.0 trong bộ nhớ, 512 MB và 1 luồng. Cùng 5.000 dòng giả lập, 5 batch, chạy xen kẽ hai cách, bỏ lượt khởi động cho mỗi cách. Thời gian gồm ghi và commit, chưa gồm đọc PostgreSQL hay dbt.

| Cách ghi | 5 lần đo (ms) | Trung vị (ms) |
| --- | --- | ---: |
| executemany | 3203,36 · 3152,95 · 3190,97 · 3076,55 · 3085,12 | 3152,95 |
| INSERT với danh sách theo cột | 74,35 · 72,90 · 73,60 · 73,37 · 77,39 | 73,60 |

Số dòng, NULL, tổng và SHA-256 theo khóa trùng khớp. Phép thử quy mô riêng trên 100.889 dòng **giả lập** gồm 51.290 dòng bán hàng cũng đạt build, lineage và đối soát. [Nghiệm thu trên hai snapshot thật](plans/raw-to-gold.md#foundation-acceptance) xác nhận kết quả của image sau tối ưu.

**Đo lại trong Docker.** Cùng fixture 5.000 dòng, Python 3.13.17, DuckDB 2.0.0, runtime giới hạn 1 CPU và 1.024 MiB. Trung vị 5 lượt của `executemany` là 2.517,11 ms và của `write_batch` là 55,93 ms. Thời gian ghi và commit giảm 97,78% trên fixture. Chưa đo mức tăng tốc của toàn pipeline.
