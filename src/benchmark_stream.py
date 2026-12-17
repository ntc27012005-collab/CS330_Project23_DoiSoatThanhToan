#!/usr/bin/env python3
"""Benchmark streaming đối soát hai nguồn ở hai tốc độ phát.

Với mỗi tốc độ (mặc định 100 và 1.000 giao dịch/giây):
  - Sinh sẵn dữ liệu theo lô nhỏ, bộ phát (feeder) thả từng lô vào inbox
    ledger/switch đúng nhịp rate, ghi thời điểm phát.
  - stream_replay chạy thường trực (trigger 2 giây; metrics từng
    micro-batch ghi processing_ms).
  - Đo: throughput đầu-cuối (giao dịch/giây từ lúc phát lô đầu tới khi
    snapshot đủ N), p95 processing_ms của micro-batch, backlog lớn nhất
    (giao dịch đã phát nhưng snapshot chưa thấy) lấy mẫu mỗi giây.
Kết quả ghi CSV để vẽ biểu đồ và đưa vào báo cáo.
"""
from __future__ import annotations

import argparse
import csv
import glob
import os
import shutil
import statistics
import subprocess
import sys
import time

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


def snapshot_rows(metrics_path: str) -> int:
    if not os.path.exists(metrics_path):
        return 0
    try:
        with open(metrics_path, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        return int(rows[-1]["snapshot_rows"]) if rows else 0
    except Exception:
        return 0


def run_rate(rate: int, n: int, chunk: int, workdir: str) -> dict:
    raw = os.path.join(workdir, f"raw-{rate}")
    subprocess.run([sys.executable,
                    os.path.join(ROOT, "generator", "generate_data.py"),
                    "--n", str(n), "--seed", "42", "--output", raw,
                    "--batch-size", str(chunk)],
                   check=True, capture_output=True, text=True)
    ledger_in = os.path.join(workdir, f"ledger-in-{rate}")
    switch_in = os.path.join(workdir, f"switch-in-{rate}")
    out = os.path.join(workdir, f"out-{rate}")
    checkpoint = os.path.join(workdir, f"checkpoint-{rate}")
    metrics = os.path.join(workdir, f"metrics-{rate}.csv")
    for d in (ledger_in, switch_in):
        os.makedirs(d, exist_ok=True)
    proc = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "src", "stream_replay.py"),
         "--ledger-input", ledger_in, "--switch-input", switch_in,
         "--output", out, "--checkpoint", checkpoint,
         "--metrics-output", metrics, "--trigger-seconds", "2"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    ledger_parts = sorted(glob.glob(os.path.join(raw, "ledger", "*.csv")))
    switch_parts = sorted(glob.glob(os.path.join(raw, "switch", "*.json")))
    emitted = 0
    max_backlog = 0
    t_start = time.time()
    try:
        for i, (lp, sp) in enumerate(zip(ledger_parts, switch_parts)):
            target = t_start + i * chunk / rate
            delay = target - time.time()
            if delay > 0:
                time.sleep(delay)
            shutil.copy(lp, ledger_in)
            shutil.copy(sp, switch_in)
            emitted += chunk
            max_backlog = max(max_backlog, emitted - snapshot_rows(metrics))
        emit_seconds = time.time() - t_start
        deadline = time.time() + 600
        while snapshot_rows(metrics) < n and time.time() < deadline:
            max_backlog = max(max_backlog, emitted - snapshot_rows(metrics))
            time.sleep(1)
        total_seconds = time.time() - t_start
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
    with open(metrics, encoding="utf-8") as f:
        metric_rows = list(csv.DictReader(f))
    # Batch 0 gồm khởi tạo Spark/JVM nên tách riêng làm warmup, không tính p95.
    warmup_ms = float(metric_rows[0]["processing_ms"]) if metric_rows else 0
    processing = sorted(float(r["processing_ms"]) for r in metric_rows[1:])
    late_total = sum(int(r.get("late_beyond_watermark") or 0)
                     for r in metric_rows)
    dropped_total = sum(int(r.get("dropped_window") or 0)
                        for r in metric_rows)
    affected_total = sum(int(r.get("affected_txn") or 0)
                         for r in metric_rows)
    # Throughput ổn định: bỏ batch warmup, tính từ timestamp batch 1 tới
    # batch cuối theo số giao dịch snapshot tăng thêm trong khoảng đó.
    steady_tps = 0.0
    if len(metric_rows) > 2 and "timestamp_epoch" in metric_rows[0]:
        t1 = float(metric_rows[1]["timestamp_epoch"])
        t2 = float(metric_rows[-1]["timestamp_epoch"])
        done = (int(metric_rows[-1]["snapshot_rows"])
                - int(metric_rows[1]["snapshot_rows"]))
        steady_tps = round(done / (t2 - t1), 1) if t2 > t1 else 0.0
    p95 = (processing[min(len(processing) - 1,
                          int(0.95 * len(processing)))]
           if processing else 0.0)
    return {
        "rate_target_txn_per_sec": rate,
        "transactions": n,
        "chunk": chunk,
        "emit_seconds": round(emit_seconds, 2),
        "emit_throughput_txn_per_sec": round(n / emit_seconds, 1),
        "end_to_end_seconds": round(total_seconds, 2),
        "end_to_end_throughput_txn_per_sec": round(n / total_seconds, 1),
        "micro_batches": len(metric_rows),
        "warmup_batch_ms_excluded": round(warmup_ms, 1),
        "p50_processing_ms": round(statistics.median(processing), 1)
        if processing else 0,
        "p95_processing_ms": round(p95, 1),
        "max_backlog_txn": max_backlog,
        "final_backlog_txn": max(0, n - snapshot_rows(metrics)),
        "snapshot_rows_final": snapshot_rows(metrics),
        "late_beyond_watermark_total": late_total,
        "dropped_window_total": dropped_total,
        "affected_txn_total": affected_total,
        "steady_state_throughput_txn_per_sec": steady_tps,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rates", default="100,1000")
    ap.add_argument("--n", type=int, default=3000)
    ap.add_argument("--chunk", type=int, default=100)
    ap.add_argument("--workdir", default="data/stream-benchmark")
    ap.add_argument("--output", default="results/stream_benchmark.csv")
    args = ap.parse_args()
    os.makedirs(args.workdir, exist_ok=True)
    rows = []
    for rate in [int(r) for r in args.rates.split(",")]:
        row = run_rate(rate, args.n, args.chunk, args.workdir)
        print(row, flush=True)
        rows.append(row)
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    with open(args.output, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
