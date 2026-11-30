"""Banking lakehouse: code chạy trên Databricks và test được trên Spark + Delta local.

Các tầng (tầng trên được import tầng dưới, KHÔNG ngược lại):

    pipelines/   điều phối 1 lần chạy: thứ tự bước, ghi trạng thái, rollback   (daily, silver, gold)
    bi/, admin/  dashboard, view báo cáo; governance, bảo trì Delta
    control/     điều khiển batch: lịch ngày, trạng thái chạy, khoá ghi, rollback, publish Gold
    transforms/  logic nghiệp vụ thuần Spark: DataFrame vào -> DataFrame ra, không ghi bảng
    contract.py  data contract với hệ thống nguồn (thuần Python)
    common/      hạ tầng không có nghiệp vụ: tên bảng, ngày, ghi Delta, log, SCD2, song song

Notebook trong src/0*_*/ chỉ đọc widget rồi gọi `lakehouse.pipelines.*.run()`.
"""
