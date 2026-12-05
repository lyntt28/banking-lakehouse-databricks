# Coding standards

## Cấu trúc
Code nằm trong package `src/lakehouse/`, chia tầng. Tầng trên được import tầng dưới, **không
ngược lại** (`tests/test_architecture.py` kiểm tra trong CI):

| Thư mục | Trách nhiệm | Được import |
|---|---|---|
| `src/0*/` (notebook) | Entry point: đọc widget -> gọi `lakehouse.pipelines.*.run()` | mọi tầng |
| `lakehouse/pipelines/` | Điều phối 1 lần chạy: thứ tự bước, ghi trạng thái, rollback | control, transforms, contract, common |
| `lakehouse/bi/`, `lakehouse/admin/` | View / dashboard; governance, bảo trì Delta, mô tả bảng | control, contract, common (admin: + transforms, bi) |
| `lakehouse/control/` | Lịch ngày, `ops.*`, khoá ghi, rollback, publish Gold, danh mục bảng Gold | transforms, contract, common |
| `lakehouse/transforms/` | Logic nghiệp vụ thuần Spark: DataFrame vào -> DataFrame ra, không ghi bảng | contract, common |
| `lakehouse/contract.py` | Data contract với hệ thống nguồn (thuần Python) | - |
| `lakehouse/common/` | Hạ tầng không có nghiệp vụ: tên bảng (`fq`), ngày, ghi Delta, log, SCD2 | - |
| `tests/` | Unit test (nhanh), không cần Databricks | |
| `tests/integration/` | Bronze -> Silver -> Gold trên Delta local + kịch bản lỗi | `pytest -m integration` |

Đọc 1 pipeline từ trên xuống: `pipelines/daily.py` -> `pipelines/silver.py` (mỗi bước 1 hàm:
`check_manifest`, `check_tables`, `record_dq`, `gate`, `publish`) -> `pipelines/gold.py`
(điều phối) + `pipelines/gold_steps.py` (`build_stage`, `run_gate`, `publish_*`, `activate`).

## Thêm bảng Gold mới
1. Khai báo 1 dòng trong `control/gold_tables.py` (tên, loại batch, nhánh).
2. Dựng bảng trong hàm `publish_<nhánh>` của `pipelines/gold_steps.py` bằng `ctx.put(df, "tên")`.
3. `tests/test_gold_tables.py` đỏ nếu 2 nơi lệch nhau; job cũng chặn kích hoạt nếu lệch.

## Quy tắc
- **Idempotent**: mọi lệnh ghi phải chạy lại được (MERGE theo khóa, `replaceWhere` theo ngày,
  SCD2 so hash). Không `append` vào bảng nghiệp vụ trừ `insert_only` có khóa.
- **Fail fast, không bỏ qua**: thiếu file, DQ vượt ngưỡng, đối soát lệch -> raise exception có
  ngữ cảnh (ngày, bảng, run_id, bảng ops cần xem). Không `except: pass`.
- **Không ghi Gold khi chưa qua gate**: mart mới cần đối soát -> stage trước, kiểm tra, rồi publish.
- **Quan sát được**: bước mới bọc trong `StepRecorder.step(...)`; log bằng `ops_log.log` (JSON).
- **Serverless**: không `.cache()`, `.persist()`, RDD, `sparkContext` (có test chặn).
- **SQL động**: ngày đi qua `check_date`, chuỗi tự do phải escape; không ghép input người dùng.
- **Quyền**: bảng mới ở `gold`/`ops` mặc định không cấp cho nhóm đọc giới hạn; thêm vào
  `TABLE_GRANTS` có chủ đích.
- **Quyết định kiến trúc phải có ADR.** Đổi `write_mode` của bảng Silver, thêm / bỏ một gate,
  đổi cách publish, đổi ngữ nghĩa chạy lại, chọn (hay loại) một dịch vụ của Databricks → thêm 1
  mục vào `docs/decisions.md` theo đúng khung *context → decision → alternatives → consequences*.
  Không có ADR thì người đọc sau chỉ thấy phần hệ quả (vd một exception lạ) mà không biết vì sao
  nó tồn tại. ADR-023 → ADR-026 là ví dụ đầy đủ: ADR-023 ghi lại quyết định lưu trữ và BỐN
  exception sinh ra từ nó, ADR-026 đảo quyết định đó và chỉ ra ADR-023 đã quy sai một trong bốn
  exception (`OutOfOrder`) cho ba bảng snapshot — nó thực ra bảo vệ SCD2 + hai dimension tham
  chiếu. **Đảo một ADR thì giữ bản cũ**, đánh dấu superseded, viết ADR mới nói rõ vì sao đảo và
  điều gì trong bản cũ là sai; không sửa lại lịch sử.
- **Bảng snapshot theo ngày** (`write_mode="replace_day"`, khóa `[<cột ngày>, <khóa thực thể>]`):
  mọi transform Gold đọc chúng PHẢI lọc theo ngày — `= as_of_date` cho fact snapshot
  (`DayContext.silver_day`), hoặc bản mới nhất `<= as_of_date` cho dimension SCD1 / mart luỹ kế
  (`DayContext.silver_as_of` → `gold.snapshot_as_of`). Đọc cả bảng sẽ cộng trùng nhiều ngày và
  làm Gold ngày cũ nhìn thấy dữ liệu tương lai. Thêm cột clustering vào `admin/maintenance.py`.
- **Ngôn ngữ**: mọi thứ người ngoài đọc đầu tiên khi đánh giá repo là **tiếng Anh** —
  `README.md`, `docs/*.md`, `databricks.yml`, `resources/*.yml`, `.github/workflows/*`.
  Comment / docstring **tiếng Việt** chỉ dùng trong code Python để giải thích nghiệp vụ ngân
  hàng (TT 11/2021, grain file nguồn, ngữ nghĩa correction); tên biến / hàm / bảng luôn tiếng
  Anh. `CONTRIBUTING.md` và PR template giữ tiếng Việt (dành cho người đóng góp).
- Python 3.11, `ruff` (line 100; độ phức tạp hàm <= 12, <= 60 câu lệnh: tách hàm thay vì tắt
  rule). Format bằng `ruff format` (CI chạy `ruff format --check`, phiên bản ruff ghim trong requirements-dev.txt).
- **Coverage là gate, không phải báo cáo**: `[tool.coverage.report] fail_under` trong
  `pyproject.toml` (hiện 80, đo được 81.6% từ `pytest -m "not integration" --cov`). Tính cho CẢ
  package `lakehouse`, gồm `bi/lakeview`. Giảm coverage thì nâng test, không hạ ngưỡng.
- Tên bảng luôn qua `lakehouse.common.names.fq` (kiểm tra identifier: tên ghép vào SQL).

## Chạy local
```bash
pip install -r requirements-dev.txt && pip install -e .
pytest -m "not integration" --cov
pytest -m integration
```
