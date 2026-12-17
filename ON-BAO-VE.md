# Tờ ôn bảo vệ Project 23 — Đối soát giao dịch thanh toán số

## Demo 5 phút theo thứ tự

1. Mở `results/kpi.json`: 5.000.000 giao dịch, MATCH 4.924.831 (98,50%),
   ngoại lệ 75.169, ground truth đúng 5.000.000/5.000.000.
2. Mở sơ đồ kiến trúc trong báo cáo/slide: generator → Raw → Spark → Serving
   Parquet → dashboard; ground truth chỉ đối chứng.
3. Mở `src/reconcile.py` hàm `classify`: chỉ thứ tự ưu tiên xung đột → thiếu
   → lệch tiền → lệch trạng thái → MATCH.
4. Mở dashboard: lọc 1 kênh + 1 ngày, drill-down một ngoại lệ, đánh dấu REVIEWED.
5. Mở `results/benchmark.csv`: S/M/L median 36,5s / 125,4s / 246,6s;
   tối ưu phân vùng 1,277s → 0,415s, kết quả giống hệt.

## Câu hỏi giảng viên hay hỏi

- **Vì sao full outer join?** Inner join làm mất giao dịch chỉ có một phía,
  đúng nhóm thiếu cần phát hiện.
- **Xung đột trùng khác bản sao giống hệt thế nào?** Giống hệt mọi cột thì
  khử trùng; cùng txn_id nhưng khác tiền/trạng thái/kênh là DUPLICATE_CONFLICT.
- **Vì sao xung đột ưu tiên đầu tiên?** Chưa biết bản ghi nào đúng nên so
  tiền/trạng thái không tin cậy.
- **PENDING/CONFIRMED?** Thiếu một phía dưới 30 phút từ bản tin đầu tiên là
  PENDING, từ 30 phút là CONFIRMED; mốc `--as-of` quyết định.
- **Ground truth có rò rỉ không?** Không. Pipeline chỉ đọc ledger/switch;
  expected_issue nối sau để tính precision/recall.
- **Accuracy 100% có đáng ngờ không?** Luật phân loại xác định, lỗi tiêm
  không giao nhau nên 100% là kỳ vọng; giá trị là chứng minh không mất/nhân
  đôi ở 5 triệu dòng, kèm kiểm thử đáp án tay độc lập.
- **Đã chạy HDFS thật chưa?** Đã chạy HDFS pseudo-distributed thật
  (Hadoop 3.4.1, 1 NameNode + 1 DataNode, replication 1): nạp raw mẫu lên
  hdfs://localhost:9000, Spark đọc/ghi serving + kpi.json trên HDFS và đọc lại
  kiểm chứng, bằng chứng results/hdfs_evidence.txt. Benchmark S/M/L vẫn chạy
  local[4]; compose mở rộng 2 DataNode + 2 Spark worker qua
  scripts/run_hdfs_demo.sh. Không tuyên bố hiệu năng cụm nhiều máy.
- **Phân vùng Parquet hiệu quả thế nào?** Truy vấn 1 ngày + 1 kênh: median
  1,277s → 0,415s (khoảng 3,1 lần), kết quả giống hệt. Lần đầu không
  repartition theo ngày tạo hàng nghìn file nhỏ nên còn chậm hơn; sửa bằng
  repartition trước khi ghi.
- **Stream đối soát hai nguồn thế nào?** Nhận cả ledger CSV và switch JSON,
  foreachBatch ghi sự kiện hợp lệ vào kho trạng thái Parquet rồi tính lại
  đối soát bằng cùng classify() của batch. Mới một phía là PENDING; phía còn
  lại tới muộn thì snapshot cập nhật MATCH/lệch tương ứng. Kiểm chứng 2 giai
  đoạn trong tests/test_streaming.py.
- **Stream chống nhân đôi thế nào?** Checkpoint ghi nhớ file đã xử lý;
  chạy lại không xử lý lại file cũ, snapshot không nhân đôi.
- **Watermark 30 phút để làm gì?** Ngưỡng chờ dữ liệu muộn; bản tin muộn hơn
  watermark được đếm riêng late_beyond_watermark và vẫn vào kho trạng thái
  để đối soát, không mất âm thầm. Batch cuối ngày là kết quả chính thức.
- **NULL status/channel xử lý sao?** Kiểm tra isNull tường minh trước isin
  vì ~isin cho NULL trong Spark SQL; có test quarantine NULL đầy đủ.
- **Chi tiết trùng xung đột ở đâu?** Bảng duplicate_conflicts bảo toàn mọi
  phiên bản của cả hai nguồn, dashboard tra theo txn_id.
- **Dashboard lọc có đồng bộ không?** Một bộ lọc ngày/kênh/đơn vị/loại áp
  dụng cho KPI, biểu đồ và drill-down toàn bộ exceptions_all có phân trang,
  cộng mục streaming snapshot làm mới được.
- **Đơn vị của giao dịch thiếu ledger?** UNKNOWN vì switch không có unit_id.
- **Chênh lệch SUCCESS 6.529.930.000 VND nghĩa là gì?** Tổng lệch sổ cộng dồn
  từ thiếu/lệch tiền/lệch trạng thái, dùng định lượng mức lệch; không phải số
  tiền điều chỉnh trực tiếp, từng ngoại lệ phải xác minh nguyên nhân.

## Số liệu phải thuộc

| Chỉ số | Giá trị |
|---|---|
| Giao dịch gốc mức L | 5.000.000 / 30 ngày / 40 đơn vị / 4 kênh |
| Đầu vào ledger / switch | 5.013.262 / 4.986.544 dòng |
| Cách ly ledger / switch | 3.350 / 1.650 dòng |
| MATCH / ngoại lệ | 4.924.831 (98,50%) / 75.169 (1,50%) |
| Trùng xung đột | 25.021 (nhóm ngoại lệ lớn nhất) |
| Kiểm thử | pytest 18/18 |
| Benchmark median S/M/L | 36,5s / 125,4s / 246,6s, mỗi mức 3 lần |
| Tối ưu phân vùng | 1,277s → 0,415s, kết quả giống hệt |
