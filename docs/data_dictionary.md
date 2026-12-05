# Data dictionary – grain & lineage (Gold + Ops)

Ký hiệu ghi: **snapshot/day** = `replaceWhere as_of_date = D` (chạy lại / correction ghi đè cả
ngày); **merge** = MERGE theo khóa; **insert-only** = chỉ chèn khóa mới; **full** = ghi đè cả bảng.
Mọi bảng Gold chỉ được ghi sau khi ngày đó qua gate đối soát (`lakehouse/pipelines/gold.py`).
Gold: mỗi dòng có `batch_id`; publish ghi THÊM batch mới rồi kích hoạt qua `ops.published_batches`,
sau đó mới dọn batch lỗi và batch cũ (giữ lại batch đang dùng ngay trước cho truy vấn đang chạy). "snapshot/day" ở Gold = batch mới thay cả ngày khi được kích hoạt.
Người đọc dùng view `gold_serving.<bảng>` (lọc batch đang dùng), không đọc `gold.<bảng>` trực tiếp.
Bảng daily / snapshot có thêm cột kỹ thuật `_batch_marker`: 1 dòng đánh dấu / batch (mọi cột khác
NULL) để batch hợp lệ 0 dòng vẫn được nhận ra; view `gold_serving` đã loại dòng này. Đọc bảng gốc
(chỉ data_engineers) phải lọc `NOT coalesce(_batch_marker, false)`.

## Lineage
```
landing (CSV/JSON, Volume)
  -> bronze.<source>                 Auto Loader, append, string + _source_file/_as_of_date/_load_ts
  -> silver.<table>                  lakehouse/pipelines/silver.py: cast, dedup, DQ, quarantine,
                                     replaceWhere theo ngày / MERGE / SCD2 (write_mode)
  -> gold_stage.<mart>               lakehouse/pipelines/gold.py: bản ứng viên để đối soát
  -> gold.<table>                    publish sau gate
  -> gold views (02_dashboard_views) -> 4 dashboard AI/BI; ML feature table
```

## Silver – bảng snapshot theo ngày
Năm bảng Silver giữ **1 dòng / thực thể / ngày dữ liệu** (`write_mode="replace_day"`), nên Gold
của một ngày cũ dựng lại được từ Silver (ADR-026):

| Bảng | Khóa | Cột ngày |
|---|---|---|
| `loan_snapshots` | as_of_date × acctnbr | `as_of_date` (từ `etl_dt` của nguồn) |
| `core_accounts` | as_of_date × account_id | `as_of_date` (= thư mục landing `_as_of_date`) |
| `card_master` | as_of_date × card_no | `as_of_date` (= thư mục landing; `snapshot_date` là cột nguồn tự khai) |
| `ins_policies` | as_of_date × policy_id | `as_of_date` (= thư mục landing) |
| `card_overdue_source` | report_dt × product_group × product_name × mng_br × sal_br × del_grp | `report_dt` (từ `REPORT_DT`) |

Các bảng Silver còn lại: `core_customers` SCD2; `core_transactions` / `card_transactions_hist`
insert-only; `card_statements_hist` / `card_kpi_source` / `dep_summary_source` / `ref_fx_rates` /
`ref_targets` MERGE theo khóa CÓ cột ngày; `ref_branches` / `ref_products` MERGE theo khóa không
có ngày (chỉ giữ trạng thái hiện tại — dimension tham chiếu SCD1).

## Gold
| Bảng | Grain | Ghi | Nguồn (Silver) | Ghi chú |
|---|---|---|---|---|
| `dim_date` | date_key | full | – | Từ ngày Silver sớm nhất / năm trước đến hết năm sau |
| `dim_branch` | branchnbr | full | ref_branches | |
| `dim_product` | prodcode | full | ref_products | |
| `dim_customer` | customer_sk (= hash customer_id, valid_from) | full | core_customers (SCD2) | Tối đa 1 phiên bản / KH / ngày; khoảng hiệu lực không chồng lấn |
| `dim_card` | card_no | full | card_master (bản mới nhất `as_of_date <= ngày`) | SCD1: trạng thái theo ngày nằm ở fact_card_daily |
| `fact_deposit_daily` | as_of_date × account_id | snapshot/day | core_accounts (`as_of_date` = ngày), ref_fx_rates, dim_customer (as of) | balance_vnd theo tỷ giá cùng ngày; int_rate, tenor_months |
| `fact_card_daily` | as_of_date × card_no | snapshot/day | card_master (`as_of_date` = ngày), card_statements_hist, dim_customer (as of) | credit_limit, outstanding / revolving balance, dpd |
| `fact_card_transaction` | txn_id | insert-only | card_transactions_hist, card_master, dim_customer (as of) | Giao dịch thẻ không sửa |
| `loan_fact_daily` | as_of_date × acctnbr | snapshot/day | loan_snapshots | customer_sk theo as-of join |
| `core_fact_transaction` | txn_id | insert-only | core_transactions, core_accounts (bản mới nhất `as_of_date <= ngày`) | Sửa giao dịch cần bút toán điều chỉnh từ nguồn |
| `loan_mart_overdue_daily` | as_of_date × branchnbr × product_group × scope × debt_group | snapshot/day | loan_fact_daily | Gate: Σ portfolio_balance = Σ dư nợ Silver |
| `loan_mart_npl_daily` | as_of_date | full | loan_mart_overdue_daily | So sánh D-1 / M-1 / Y-1 |
| `dep_mart_daily` | as_of_date × branchnbr × product_type × currencycd | snapshot/day | core_accounts (`as_of_date` = ngày) | Gate: khớp deposit_summary |
| `dep_mart_trend` | as_of_date × account_group × group_class × currencycd × region × branchnbr × nationality | snapshot/day | core_accounts, ref_fx_rates, dim_customer (as of) | balance_vnd, MTD avg (+ complete flag), D1/M1/Y1 balance / diff / avg + comparison dates. Snapshot thiếu = NULL |
| `dep_mart_monthly` | as_of_date × month_id × (dims như trend) | snapshot/day | dep_mart_trend | Số dư cuối tháng (tháng hiện tại = as_of_date), bình quân tháng, is_month_closed; từ tháng 1 năm trước |
| `dep_mart_by_tenor` | as_of_date × group_class × product_type × tenor × currencycd × branchnbr | snapshot/day | core_accounts | tenor_bucket / sort, tử + mẫu lãi suất gia quyền |
| `dep_mart_casa_customer` | as_of_date × … | snapshot/day | core_accounts, dim_customer | |
| `dep_mart_new_accounts` | as_of_date × tháng mở | snapshot/batch | core_accounts (bản mới nhất `as_of_date <= ngày`) | Tính lại toàn bộ, lưu 1 bản / batch: dashboard đọc bản của batch đã publish |
| `cust_mart_360` | customer_id | full | dim_customer, facts | Trạng thái ngày chạy gần nhất |
| `card_mart_kpi_daily` | as_of_date × branchnbr × … | snapshot/day | card_master, card_transactions_hist, card_statements_hist | Gate: khớp file card_kpi |
| `card_mart_spend_mix` | as_of_date × dimension | snapshot/day | card_transactions_hist | |
| `card_mart_kpi_monthly` | as_of_date × month × branchnbr | snapshot/batch | card_mart_kpi_daily, ref_targets | Tính lại toàn bộ, lưu 1 bản / batch |
| `card_mart_overdue_daily` | as_of_date × product_type × product_group × product_name × mng_br × sal_br × del_grp | snapshot/day | card_overdue_source | SUM port_acc / ovd_acc (BIGINT), port_bal / ovd_bal (DECIMAL VND); không lưu tỷ lệ. Gate: Σ 4 chỉ tiêu Silver = Gold tuyệt đối |
| `ins_feature_customer` | as_of_date × customer_id | snapshot/day (job ML) | core_customers, core_accounts, loan_snapshots, card_master, card_transactions_hist | Feature model cross-sell bảo hiểm, chỉ KH cá nhân; không dùng bảng bảo hiểm (tránh rò rỉ nhãn). Giữ các ngày cũ để chấm out-of-time |
| `ins_propensity_scores` | as_of_date × customer_id | snapshot/day (job ML) | ins_feature_customer + model MLflow | KH chưa có hợp đồng bảo hiểm hiệu lực: score, score_decile (1 = cao nhất), model_run_id. Danh sách ưu tiên cho telesale |
| `gold_serving.overdue_report_calendar` (view) | report_date | – | ops.published_batches + card_mart_overdue_daily | Ngày Overdue đã publish + previous_date / previous_month_date / previous_year_date (NULL = không có data), is_month_last. Xem docs/overdue_dashboard.md |
| `gold_serving.deposit_report_calendar` (view) | report_date | – | ops.published_batches + dep_mart_trend | Ngày Deposit đã publish + ngày so sánh D-1 / M-1 / Y-1 (cùng cách tính với lịch Overdue) |
| `gold_serving.card_report_calendar` (view) | report_date | – | ops.published_batches + card_mart_kpi_daily | Ngày Card KPI đã publish + ngày so sánh D-1 / M-1 / Y-1 (cùng cách tính với lịch Overdue) |

## Cột dùng chung
Mô tả 1 lần cho mọi bảng Silver / Gold có cột đó. Task `table_docs` của job daily ghi mô tả bảng
(mục Gold / Ops ở trên; Silver sinh từ spec trong `lakehouse/transforms/silver.py`) và mô tả cột
(bảng dưới) vào Unity Catalog (`COMMENT`), chỉ khi khác bản đang có. Cột PII được ghi thêm
"(PII, có column mask)" theo `PII_COLUMNS` trong `lakehouse/admin/governance.py`.

| Cột | Ý nghĩa |
|---|---|
| `as_of_date` | Ngày dữ liệu: ngày hệ thống nguồn chốt số (không phải ngày chạy job) |
| `date_key` | Khoá `dim_date`, dạng yyyyMMdd |
| `batch_id` | Lần publish Gold đã ghi dòng này (= run_id Gold); người đọc dùng `gold_serving`, chỉ thấy batch đã kích hoạt |
| `_batch_marker` | Dòng đánh dấu batch (mọi cột khác NULL); bỏ qua khi đọc bảng gốc |
| `branchnbr` | Mã chi nhánh (`dim_branch`) |
| `mng_br` | Chi nhánh quản lý khoản thẻ (`dim_branch`) |
| `sal_br` | Chi nhánh bán thẻ (`dim_branch`) |
| `customer_id` | Mã khách hàng trên core banking |
| `customer_sk` | Khoá thay thế `dim_customer`: phiên bản khách hàng hiệu lực tại ngày dữ liệu (SCD2); NULL = hồ sơ khách hàng bị cách ly ở Silver |
| `acctnbr` | Số tài khoản vay |
| `account_id` | Số tài khoản tiền gửi / thanh toán |
| `card_no` | Số thẻ tín dụng |
| `prodcode` | Mã sản phẩm (`dim_product`) |
| `product_type` | Loại sản phẩm |
| `currencycd` | Mã tiền tệ gốc của số dư / giao dịch |
| `balance` | Số dư theo nguyên tệ |
| `balance_vnd` | Số dư quy đổi VND theo tỷ giá cùng ngày dữ liệu |
| `dpd` | Số ngày quá hạn (days past due) |
| `debt_group` | Nhóm nợ 1-5 theo số ngày quá hạn (Thông tư 11/2021/TT-NHNN) |
| `is_npl` | Nợ xấu: nhóm nợ 3-5 |
| `portfolio_balance` | Tổng dư nợ của nhóm |
| `overdue_balance` | Dư nợ quá hạn của nhóm |
| `npl_balance` | Dư nợ xấu (nhóm 3-5) của nhóm |
| `txn_id` | Mã giao dịch (khoá, giao dịch không sửa: sai thì nguồn gửi bút toán điều chỉnh) |
| `amount` | Số tiền giao dịch, luôn dương |
| `signed_amount` | Số tiền có dấu: ghi Có dương, ghi Nợ âm |
| `year_month` | Tháng của kỳ, dạng yyyy-MM |
| `snapshot_date` | Ngày của snapshot dùng cho kỳ (tháng hiện tại: ngày báo cáo; tháng đã đóng: ngày cuối có dữ liệu) |
| `is_month_closed` | Kỳ là tháng đã kết thúc |
| `flow_complete` | Có đủ dữ liệu mọi ngày của kỳ; false thì chỉ tiêu luỹ kế để NULL (N/A), không hiện số thiếu |
| `ytd_complete` | Có đủ dữ liệu mọi ngày từ đầu năm đến kỳ này |
| `monthly_avg_complete` | Có đủ số dư mọi ngày trong tháng để tính bình quân tháng |
| `valid_from` | SCD2: ngày bắt đầu hiệu lực của phiên bản |
| `valid_to` | SCD2: ngày hết hiệu lực (NULL = phiên bản hiện hành) |
| `is_current` | SCD2: phiên bản hiện hành |
| `row_hash` | SCD2: hash các cột theo dõi, để phát hiện thay đổi |
| `_source_file` | File nguồn đã nạp dòng này (lineage) |
| `_as_of_date` | Ngày dữ liệu lấy từ thư mục `as_of_date=...` của file nguồn |
| `_load_ts` | Thời điểm Auto Loader nạp dòng vào Bronze |

## Ops
| Bảng | Grain | Dùng để |
|---|---|---|
| `pipeline_runs` | as_of_date × layer × run_id × status (append) | Watermark, lịch sử chạy |
| `task_runs` | run_id × step | Thời gian, số dòng, lỗi từng bước |
| `file_manifest` | as_of_date × table_name | File nào về / thiếu / gửi nhiều lần |
| `published_batches` | as_of_date × run_id | Con trỏ kích hoạt batch Gold (đã qua gate); `gold_serving` đọc batch mới nhất theo `published_at` |
| `publish_versions` | run_id × layer × table_name | Version Delta của từng bảng trước khi publish ghi: rollback khi lỗi giữa chừng (runbook) |
| `serving_views` | view_name | Hash định nghĩa view `gold_serving.*` lần tạo gần nhất: chỉ tạo lại view khi định nghĩa đổi / view bị thiếu |
| `writer_lock` | lock_name | Khoá ghi dùng chung cho mọi job ghi (owner, expires_at) |
| `dq_results` | run_id × table × rule | Kết quả DQ |
| `dq_quarantine` | bản ghi lỗi | **Restricted** – chứa PII gốc |
| `recon_card_kpi`, `recon_deposit` | as_of_date × chỉ tiêu | Kết quả đối soát |
