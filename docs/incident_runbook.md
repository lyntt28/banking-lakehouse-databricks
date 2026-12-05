# Incident runbook

Mở dashboard **Lakehouse Operations Monitor** trước. Mọi truy vấn dưới đây thay `<c>` = catalog.

## 0. Phân loại nhanh
```sql
-- trạng thái mới nhất của từng ngày / layer
SELECT * FROM <c>.ops.pipeline_runs
QUALIFY row_number() OVER (PARTITION BY as_of_date, layer ORDER BY started_at DESC) = 1
ORDER BY as_of_date DESC;
-- bước lỗi
SELECT * FROM <c>.ops.task_runs WHERE status = 'FAILED' ORDER BY logged_at DESC LIMIT 20;
-- Gold đang phục vụ batch nào
SELECT max(as_of_date) FROM <c>.ops.published_batches;
```
**Dashboard business có đang sai không?** Không, nếu lỗi xảy ra trước bước `gold:publish`:
Gold chỉ ghi sau gate. Nếu lỗi ở `gold:publish` (hạ tầng giữa chừng) → mục 5.

## 1. `SourceFilesMissing` (bước `file_manifest`)
- Xem `ops.file_manifest` ngày đó, `status IN ('MISSING', 'INCOMPLETE')`. `INCOMPLETE` = đã
  nhận một phần (vd: 5/9 file KPI thẻ); thông báo lỗi liệt kê nhóm file còn thiếu.
- Liên hệ hệ thống nguồn; khi file về landing: chạy lại job (as_of_date trống). Bronze nạp file
  mới, pipeline tiếp tục từ ngày lỗi. Không cần thao tác dữ liệu.

## 2. `DQGateFailed` (bước `silver:<table>`)
- `SELECT * FROM <c>.ops.dq_results WHERE run_id = '<run_id>' AND status <> 'PASS'`
- Mẫu lỗi: `ops.dq_quarantine` (chỉ data_engineers – có PII).
- Lỗi nguồn → yêu cầu gửi lại file (tên khác) → chạy lại. Rule quá chặt → sửa rule qua PR.

## 3. `GateFailed` (bước `gold:gate`)
- `ops.recon_card_kpi` / `ops.recon_deposit` ngày đó, status ≠ MATCH; số liệu gate ở cột
  `error` của `task_runs` và log JSON `gold_gate`.
- Gold **chưa** bị ghi. Sửa nguyên nhân (file tổng hợp sai → nguồn gửi lại; lỗi logic → PR + test
  hồi quy) rồi chạy lại job: lần chạy sau tự dựng lại Gold ngày đó, kể cả khi job đã đi qua
  nhiều ngày sau đó (Silver giữ snapshot theo ngày, ADR-026).

## 4. `OutOfOrder` (Silver ngày cũ) / Gold cho ngày Silver chưa SUCCESS
- `OutOfOrder`: có người chạy lại Silver cho ngày cũ hơn watermark. Bị chặn **trước khi ghi**,
  không phải làm gì với dữ liệu. Lý do không còn là ba bảng snapshot thực thể (đã giữ lịch sử
  theo ngày từ ADR-026) mà là `core_customers` (SCD2: khoảng `valid_from`/`valid_to` sẽ ngược)
  và `ref_branches` / `ref_products` (MERGE theo khoá không có ngày: file cũ ghi đè tên / thuộc
  tính tham chiếu hiện hành). Cần sửa ngày cũ thật sự → mục 6.
- Gold cho ngày Silver CHƯA SUCCESS → `ValueError` ("Silver chưa SUCCESS ngày này"). Chạy job
  daily (Silver rồi Gold) thay vì notebook Gold riêng.
- **Không còn `GoldGap` / `NotReproducible`.** Gold thiếu một ngày ở GIỮA các ngày đã publish
  (vd chạy riêng notebook Silver nhiều ngày, hoặc Gold fail gate rồi job đi tiếp) KHÔNG còn là
  lỗi: lần chạy daily sau dựng lại mọi ngày Silver đã xong mà Gold còn nợ, từ snapshot Silver
  của đúng ngày đó. Kiểm tra bằng `control.runs.gold_missing_days`.
- Lưu ý khi dựng lại ngày cũ: `dim_branch` / `dim_product` dùng `ref_branches` / `ref_products`
  **hiện tại** (dimension tham chiếu SCD1), nên một chi nhánh đã đổi tên sẽ hiện tên mới.
  `dim_customer` không bị (SCD2, join as-of). Nếu phải khớp tuyệt đối thuộc tính tham chiếu của
  ngày đó → replay như mục 6.

## 5. Lỗi giữa `silver:publish` / `gold:publish` (lỗi hạ tầng sau khi đã qua mọi gate)
Silver và Gold đều **stage → kiểm tra tất cả → publish**: lỗi DQ / đối soát không bao giờ để lại
bảng ghi dở. Chỉ lỗi hạ tầng trong chính bước publish mới có thể làm một số bảng đã ghi, số khác chưa.
- **Silver**: lỗi giữa `silver:publish` -> job TỰ `RESTORE` mọi bảng Silver đã ghi về version
  trước publish (log `silver_rolled_back`, message có "rollback N bảng").
Gold publish ghi THÊM dòng của batch mới (`batch_id` = run_id) rồi mới kích hoạt bằng 1 dòng vào
`ops.published_batches`. Người đọc chỉ đọc `gold_serving` (view lọc batch đã kích hoạt), nên batch
dở dang luôn vô hình. Xem `pipeline_runs.message` để biết lỗi xảy ra trước hay sau kích hoạt:
- **Trước kích hoạt** (message có "rollback N bảng"): job TỰ `RESTORE` các bảng Gold đã ghi về
  version trước publish (log `gold_rolled_back`) để dọn dòng batch lỗi. Người đọc vẫn ở batch cũ.
- **Sau kích hoạt** (message có "batch ĐÃ kích hoạt, không rollback"): batch mới đầy đủ và đang
  được dùng; job KHÔNG RESTORE (RESTORE lúc này sẽ để con trỏ trỏ vào batch đã bị xoá). Kiểm tra
  `SELECT * FROM <c>.ops.published_batches ORDER BY published_at DESC LIMIT 1`, đối chiếu số liệu,
  rồi chạy lại job để ghi SUCCESS (tạo batch mới cùng nội dung).
- **View gold_serving lỗi** (`ServingViewsInvalid`, message có "view gold_serving cần sửa"): batch
  đã kích hoạt nhưng view thiếu / không truy vấn được (vd: bảng mới, cột đổi kiểu). Sửa nguyên nhân
  rồi chạy `03_gold/02_dashboard_views` hoặc chạy lại job.
- `message` có "ROLLBACK FAILED": rollback tự động cũng lỗi -> làm tay theo Cách 2.
- Cách 1 (thường dùng): chạy lại job. Publish idempotent (batch mới thay batch cũ, dòng batch cũ
  được dọn sau kích hoạt) nên kết quả hội tụ.
- Cách 2 (cần quay lại ngay): version trước publish được lưu ở `ops.publish_versions`:
  ```sql
  SELECT table_name, version_before FROM <c>.ops.publish_versions WHERE run_id = '<run_id>';
  RESTORE TABLE <table_name> TO VERSION AS OF <version_before>;   -- từng bảng
  ```
  `version_before` NULL = bảng được tạo trong lần chạy đó → DROP nếu cần.

## 5b. `WriterBusy` / `LockLost` (khoá ghi `ops.writer_lock`)
Mọi job ghi (daily, chạy tay Silver / Gold, backfill reset, bảo trì OPTIMIZE / VACUUM) giữ chung
1 khoá. Job thứ 2 dừng ngay với `WriterBusy`, không ghi gì.
- Có job khác đang chạy thật: chờ nó xong rồi chạy lại.
- `LockLost`: job chạy quá hạn khoá (hoặc ai đó xoá khoá) và job khác đã lấy khoá. Job dừng ngay
  trước commit tiếp theo (publish Silver / kích hoạt batch Gold), KHÔNG rollback (RESTORE lúc này
  có thể xoá dữ liệu của job đang giữ khoá). Silver và Gold cùng kiểm tra lại khoá trước MỌI
  rollback (`batch.safe_rollback`), kể cả khi lỗi gốc không phải `LockLost`: message có "mất
  khoá ghi: KHÔNG rollback". Bảng Silver có thể còn phần ghi dở của job cũ -> sau khi job kia
  xong, chạy lại ngày đó. Dòng batch Gold chưa kích hoạt vô hình với người
  đọc và được dọn ở lần publish sau. Chờ job kia xong rồi chạy lại. Job chạy lâu bình thường
  không bị mất khoá: mỗi commit quan trọng gia hạn khoá thêm 6 giờ.
- Khoá treo (job trước bị kill, không nhả khoá): khoá tự hết hạn sau 6 giờ (`expires_at`). Cần
  gỡ sớm, sau khi CHẮC CHẮN không còn job nào chạy:
  ```sql
  SELECT * FROM <c>.ops.writer_lock;
  DELETE FROM <c>.ops.writer_lock WHERE owner = '<owner>';
  ```

## 6. Correction / backfill ngày cũ (prod)
> Chuyển một workspace ĐÃ CHẠY sang ADR-026 cũng dùng đúng quy trình này: ba bảng
> `core_accounts` / `card_master` / `ins_policies` hiện không có cột `as_of_date` nào, nên phải
> replay từ Bronze một lần trước khi job daily phiên bản mới chạy được (nếu không, bước
> `silver:publish` sẽ lỗi vì `replaceWhere` trên cột chưa tồn tại).
Job daily tự nhận diện file sửa: Bronze có file nạp SAU lần Silver SUCCESS của ngày đó.
- Ngày sửa = watermark Silver: job tự chạy lại Silver rồi dựng lại Gold ngày đó (log
  `daily_correction`), không dựng Gold từ Silver cũ; file nạp sau cùng thay thế file trước.
  Không cần thao tác. Từ ADR-026, file sửa **rút bớt** TK / thẻ / hợp đồng cũng xử lý được:
  ba bảng đó ghi `replaceWhere` theo `as_of_date` nên thực thể bị rút biến mất khỏi ngày đó
  (trước đây giữ bản cũ và phải replay). KH bị rút (`core_customers`, SCD2) thì **vẫn** giữ
  bản cũ → replay như dưới.
- Giao dịch (`core_transactions`, `card_transactions_hist` và fact giao dịch Gold) là
  **bất biến**: chỉ thêm `txn_id` mới, file sửa KHÔNG đổi / xoá giao dịch đã nạp. Nguồn sửa
  giao dịch đã có → replay như dưới.
- Ngày sửa < watermark: job dừng với `CorrectionNeedsReplay` (chạy lại Silver ngày đó bị
  `OutOfOrder` chặn, xem mục 4), làm thủ công như dưới:
1. Dựng catalog song song (vd `bank_prod_rebuild`) với `05_backfill reset=true` từ Bronze.
2. So sánh với prod (đối soát, số dòng, tổng số dư).
3. Chuyển consumer (view / dashboard `dataset_catalog`) hoặc `DEEP CLONE` từng bảng vào prod
   trong cửa sổ bảo trì. Không drop bảng prod đang phục vụ.

## 7. Task cha chỉ báo `WorkflowException` / "see run output for details"

Task gọi notebook khác (`05_backfill` -> `dbutils.notebook.run("../02_silver/00_daily_silver_gold")`)
thì lỗi trên task cha CHỈ là lớp bọc, không có nguyên nhân:
```
Py4JJavaError ... com.databricks.WorkflowException:
com.databricks.NotebookExecutionException: FAILED: Workload failed, see run output for details
```
Lỗi thật nằm ở **run của notebook con**, là một run riêng kiểu `WORKFLOW_RUN` (không có trong
`tasks[]` của run cha). Cách lấy:
```bash
# 1. thời điểm chạy của task cha (start_time / end_time, epoch ms)
databricks api get "/api/2.1/jobs/runs/get?run_id=<run_id_cha>&include_history=true"
# 2. run con = WORKFLOW_RUN nằm trong khoảng đó (mỗi lần retry của task cha có 1 run con riêng)
databricks api get "/api/2.2/jobs/runs/list?limit=25&run_type=WORKFLOW_RUN\
&start_time_from=<start_ms>&start_time_to=<end_ms>"
# 3. lỗi thật + traceback
databricks api get "/api/2.1/jobs/runs/get-output?run_id=<run_id_con>"   # xem error, error_trace
```
Trên UI: trang run cha -> task -> output có link "Notebook job #<id>" dẫn tới run con.

**Đừng kết luận nguyên nhân từ lỗi của task cha** (vd đoán là bước drop của `reset=true` hay
`WriterBusy`): sự cố 2026-12-02 (`rebuild_bronze_silver_gold`, task `backfill_reset`) có lỗi thật
là `PySparkAttributeError: [JVM_ATTRIBUTE_NOT_SUPPORTED] ... '_jdf' ... not supported on
serverless compute` ở `silver.record_dq` — bug code, không liên quan gì tới drop hay khoá ghi.

### `JVM_ATTRIBUTE_NOT_SUPPORTED` (`_jdf` / `_jseq` / `_jmap` / `_jcols`)
Trên serverless, df là `pyspark.sql.connect.dataframe.DataFrame`, không kế thừa lớp classic.
Lấy hàm chưa bind của lớp classic (`reduce(DataFrame.unionByName, dfs)`) rồi gọi với df connect
-> thân hàm classic chạy -> `self._jdf` -> lỗi này. Test local dùng Spark classic nên CI vẫn
xanh. Sửa: gọi method qua chính object (bound), nối nhiều DataFrame dùng
`lakehouse.common.frames.union_all`; `tests/test_serverless_compat.py` chặn cách viết cũ.

## Sau sự cố
- Ghi lại: ngày, run_id, nguyên nhân, thời gian khắc phục.
- Thêm regression test (`tests/integration/test_pipeline_scenarios.py` có mẫu kịch bản lỗi).
