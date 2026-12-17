# CS330 Project 23 — Đối soát giao dịch thanh toán số

Pipeline dữ liệu lớn đối soát giữa hệ ghi sổ nội bộ (**ledger**, CSV) và hệ
chuyển mạch (**switch**, JSON) bằng **Apache Spark (PySpark DataFrame/Spark SQL)**,
lưu trữ trên **HDFS thật** (`hdfs://`, đã kiểm chứng pseudo-distributed
1 NameNode + 1 DataNode — xem `results/hdfs_evidence.txt`; `docker-compose.yml`
mở rộng 1 NameNode + 2 DataNode + Spark 1 master + 2 worker).
Dữ liệu hoàn toàn mô phỏng VND, không chứa thông tin cá nhân hay tài khoản thật.

## Bài toán và chức năng

| Mã | Chức năng | Nơi cài đặt |
|---|---|---|
| F01 | Thu nhận 2 nguồn, kiểm tra schema/miền giá trị, cách ly bản ghi hỏng, khử trùng bản sao giống hệt, giữ xung đột riêng | `src/reconcile.py: split_valid_quarantine, dedup_identical` |
| F02 | Full outer join theo `txn_id`, phân loại MATCH / MISSING_LEDGER / MISSING_SWITCH / AMOUNT_MISMATCH / STATUS_MISMATCH / DUPLICATE_CONFLICT, ưu tiên xung đột → thiếu → tiền → trạng thái | `src/reconcile.py: classify` |
| F03 | Thiếu tạm thời (PENDING, <30 phút từ bản tin đầu tiên) vs thiếu đã xác nhận (CONFIRMED) theo mốc `--as-of` | `src/reconcile.py: classify` |
| F04 | Báo cáo theo ngày/kênh/đơn vị, tổng SUCCESS từng nguồn và chênh lệch, drill-down ngoại lệ | `src/reconcile.py: summaries` |
| F05 | Dashboard ngoại lệ + kết quả cuối ngày, bộ lọc, trạng thái NEW/REVIEWED mô phỏng | `dashboard/app.py` (Streamlit) |
| — | Đối soát streaming tăng dần hai nguồn (chỉ tính lại txn bị ảnh hưởng/PENDING hết hạn) + cửa sổ stateful watermark thật, checkpoint/replay không nhân đôi, đồng hồ stream tiến khi không có dữ liệu mới để PENDING quá 30 phút chuyển CONFIRMED | `src/stream_replay.py` |
| — | Benchmark streaming 100/1.000 txn/s: throughput đầu-cuối + ổn định, p95, backlog, late, dropped_window | `src/benchmark_stream.py` |
| — | Cụm đa tiến trình HDFS 2 DataNode + Spark 2 executor | `scripts/run_cluster_demo.sh` |

## Cấu trúc thư mục

```
generator/generate_data.py   Sinh dữ liệu mô phỏng (CLI: seed, n, start/end, output, batch-size, rate)
src/reconcile.py             Pipeline Spark F01–F04 + đối chứng ground truth
src/stream_replay.py         Streaming đối soát 2 nguồn (watermark + checkpoint + kho trạng thái)
src/benchmark.py             Benchmark S/M/L 3 lần + tối ưu phân vùng Parquet
dashboard/app.py             Dashboard Streamlit (F05)
tests/                       18 test: đáp án tay, NULL/biên 30 phút, pipeline, dashboard, streaming 2 giai đoạn
configs/config.yaml          Cấu hình cố định phiên bản/tỷ lệ lỗi
data/sample/raw/             Dữ liệu mẫu 10.000 giao dịch + manifest + ground truth
results/                     KPI, benchmark CSV, biểu đồ, kết quả test
report/                      Báo cáo Word + PDF
slides/                      Slide thuyết trình PPTX + PDF
docker-compose.yml           HDFS + Spark standalone + dashboard
scripts/run_all.sh           Chạy toàn bộ trên Linux/macOS
scripts/CHAY-TREN-WINDOWS.bat Chạy trên Windows
```

## Yêu cầu môi trường

- Python 3.11/3.12, Java 17 (Spark 3.5.3), `pip install -r requirements.txt`
- Windows cài Java: `winget install EclipseAdoptium.Temurin.17.JRE`
- Không bắt buộc dịch vụ trả phí. Spark chạy `local[4]` cho benchmark S/M/L;
  HDFS đã chạy thật pseudo-distributed (1 NameNode + 1 DataNode, replication 1)
  và đọc/ghi `hdfs://localhost:9000` — bằng chứng ở `results/hdfs_evidence.txt`.
  Chưa tuyên bố hiệu năng cụm phân tán nhiều máy.

## Chạy nhanh

```bash
pip install -r requirements.txt
bash scripts/run_all.sh 1000000        # sinh 1 triệu giao dịch + đối soát + test
# Windows: scripts\CHAY-TREN-WINDOWS.bat [N]  (mặc định N=1000000, mức L: 5000000)
# Chạy đầy đủ mức L + benchmark S/M/L: bash scripts/run_benchmark.sh
streamlit run dashboard/app.py -- --data data/serving/dashboard_data
```

Chạy từng bước:

```bash
# 1) Sinh dữ liệu (mức L của đề: 5.000.000 giao dịch, 30 ngày, 40 đơn vị, 4 kênh)
python generator/generate_data.py --n 5000000 --seed 42 \
  --start 2026-11-01 --end 2026-11-30 --output data/raw --batch-size 100000

# 2) Đối soát Spark, ghi serving Parquet phân vùng theo ngày, đọc lại kiểm chứng
python src/reconcile.py --raw data/raw --output data/serving \
  --as-of 2026-12-02T00:00:00Z \
  --ground-truth data/raw/ground_truth/expected_issue.csv

# 3) Stream đối soát hai nguồn (PENDING -> cập nhật khi phía còn lại tới muộn)
mkdir -p data/stream-in/ledger data/stream-in/switch
cp data/raw/ledger/*.csv data/stream-in/ledger/
cp data/raw/switch/*.json data/stream-in/switch/
python src/stream_replay.py --ledger-input data/stream-in/ledger \
  --switch-input data/stream-in/switch --output data/stream_out \
  --checkpoint data/checkpoint/stream-reconcile --available-now

# 3b) Benchmark streaming hai tốc độ + biểu đồ trong báo cáo
python src/benchmark_stream.py --rates 100,1000 --n 2000 --chunk 100

# 3c) HDFS thật bằng Docker Compose (NameNode + 2 DataNode + Spark standalone)
bash scripts/run_hdfs_demo.sh
# Không có Docker: cụm đa tiến trình 2 DataNode + 2 Spark executor
HADOOP_HOME=/path/hadoop-3.4.1 JAVA_HOME=/path/java17 bash scripts/run_cluster_demo.sh
# Hoặc HDFS pseudo-distributed đã cài sẵn: đặt HDFS_NAMENODE=hdfs://localhost:9000
# rồi dùng --raw hdfs://localhost:9000/cs330/raw --output hdfs://localhost:9000/cs330/serving

# 4) Benchmark S/M/L + tối ưu
python src/benchmark.py --sizes S=data-S/raw,M=data-M/raw,L=data-L/raw \
  --serving-l data/serving --output results/benchmark.csv

# 5) Kiểm thử
python -m pytest tests/ -q
```

## Quy tắc dữ liệu mô phỏng

- Nhóm lỗi **không giao nhau**: thiếu ledger 0,3%, thiếu switch 0,3%,
  lệch tiền 0,2%, lệch trạng thái 0,2%, trùng xung đột 0,5%; còn lại MATCH.
- 2% bản tin đến muộn tới 30 phút (`ingest_time` tách khỏi `event_time`/
  `posting_time`, lưu UTC); ngày cuối tháng mật độ gấp đôi.
- 0,1% bản ghi hỏng tiêm thêm (tiền âm, trạng thái/kênh ngoài miền) để kiểm
  chứng quarantine; các bản ghi này không thuộc ground truth.
- `expected_issue.csv` là ground truth độc lập, chỉ dùng đối chứng sau đối
  soát, không đưa vào pipeline. Manifest ghi seed/N/bytes/checksum.

## Kết quả kiểm chứng

Xem `results/kpi.json`, `results/benchmark.csv`, `results/benchmark_summary.json`,
`results/hdfs_evidence.txt`, `results/stream_evidence.txt`,
`results/test_results.txt` (18/18 test), `results/stream_benchmark.csv`, `results/cluster_evidence.txt`, `results/generator_rate_evidence.txt` và chương benchmark/đối chứng trong
báo cáo. Benchmark S/M/L chạy thật trên `local[4]`; HDFS chạy thật
pseudo-distributed 1 DataNode. Không phải số liệu sản xuất.


Streaming tối ưu bucket: kho trạng thái và snapshot phân vùng theo bucket
hash(txn_id) (16 bucket), mỗi micro-batch chỉ đọc/ghi bucket bị ảnh hưởng,
số liệu tổng hợp giữ trong bộ nhớ và lưu `stream_state.json` để khôi phục
clock/pending/counts sau khởi động lại. Đồng hồ mặc định `--clock-mode
realtime` tiến theo thời gian thật; `--clock-mode simulated` chỉ dùng cho
demo/kiểm thử. Benchmark streaming có cột `final_backlog_txn`.
