#!/usr/bin/env python3
"""Generator dữ liệu mô phỏng Project 23 - Đối soát giao dịch thanh toán số.

Sinh 2 nguồn độc lập về định dạng:
  - ledger : CSV  (hệ ghi sổ nội bộ, có unit_id)
  - switch : JSON Lines (hệ chuyển mạch, không có unit_id)
kèm ground truth expected_issue.csv (để đối chứng, KHÔNG đưa vào pipeline).

Nhóm lỗi không giao nhau (mỗi giao dịch thuộc tối đa 1 nhóm):
  MISSING_LEDGER 0,3% | MISSING_SWITCH 0,3% | AMOUNT_MISMATCH 0,2%
  STATUS_MISMATCH 0,2% | DUPLICATE_CONFLICT 0,5% | còn lại MATCH.
Ngoài ra tiêm bản ghi hỏng (invalid) và bản tin đến muộn (late) theo cấu hình.
Sinh theo lô (batch) để không giữ toàn bộ dữ liệu trong RAM.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np

CHANNELS = ["MOBILE_BANKING", "INTERNET_BANKING", "ATM", "QR_PAY"]
CHANNEL_P = [0.42, 0.23, 0.15, 0.20]
ISSUES = ["MATCH", "MISSING_LEDGER", "MISSING_SWITCH",
          "AMOUNT_MISMATCH", "STATUS_MISMATCH", "DUPLICATE_CONFLICT"]
HOUR_W = np.array([2, 1, 1, 1, 2, 4, 7, 10, 11, 10, 9, 9,
                   8, 8, 9, 9, 10, 11, 10, 9, 8, 6, 4, 3], dtype=float)
HOUR_W = HOUR_W / HOUR_W.sum()


def fmt(ts: np.ndarray) -> list[str]:
    """Epoch giây (UTC) -> chuỗi ISO-8601 UTC."""
    return [datetime.fromtimestamp(int(t), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for t in ts]


def generate_batch(rng: np.random.Generator, start_idx: int, n: int,
                   start_epoch: int, days: int, cfg: dict):
    idx = np.arange(start_idx, start_idx + n)
    txn_id = np.array([f"TXN{i:010d}" for i in idx])

    # Thời gian sự kiện: ngày cuối tháng mật độ gấp đôi, giờ cao điểm nặng hơn.
    day_w = np.ones(days); day_w[-1] = 2.0; day_w = day_w / day_w.sum()
    day = rng.choice(days, size=n, p=day_w)
    hour = rng.choice(24, size=n, p=HOUR_W)
    sec = rng.integers(0, 3600, size=n)
    event_epoch = start_epoch + day * 86400 + hour * 3600 + sec

    channel = rng.choice(len(CHANNELS), size=n, p=CHANNEL_P)
    unit = rng.integers(1, 41, size=n)
    # Số tiền VND nguyên dương, phân phối lognormal, làm tròn 1.000.
    amount = np.exp(rng.normal(np.log(450_000), 1.05, size=n))
    amount = np.clip(np.round(amount / 1000) * 1000, 10_000, 500_000_000).astype(np.int64)
    status_ok = rng.random(n) < 0.92

    # Nhóm lỗi không giao nhau theo một lần rút thăm duy nhất.
    r = rng.random(n)
    cuts = np.cumsum([cfg["missing_ledger"], cfg["missing_switch"],
                      cfg["amount_mismatch"], cfg["status_mismatch"],
                      cfg["duplicate_conflict"]])
    issue = np.zeros(n, dtype=int)  # 0 = MATCH
    for k, c in enumerate(cuts, start=1):
        issue[(r >= (cuts[k - 2] if k > 1 else 0)) & (r < c)] = k

    # Độ trễ thu nhận: 2% đến muộn tới 30 phút, còn lại 0-60 giây.
    late = rng.random(n) < cfg["late_rate"]
    delay_l = np.where(late, rng.integers(61, 1801, size=n), rng.integers(0, 61, size=n))
    late2 = rng.random(n) < cfg["late_rate"]
    delay_s = np.where(late2, rng.integers(61, 1801, size=n), rng.integers(0, 61, size=n))

    ledger_rows, switch_rows = [], []
    ev = fmt(event_epoch)
    ing_l = fmt(event_epoch + delay_l)
    ing_s = fmt(event_epoch + delay_s + rng.integers(0, 5, size=n))
    for i in range(n):
        ch = CHANNELS[channel[i]]
        st = "SUCCESS" if status_ok[i] else "FAILED"
        amt = int(amount[i])
        iss = ISSUES[issue[i]]
        if iss != "MISSING_LEDGER":
            ledger_rows.append([txn_id[i], ev[i], ing_l[i], amt, ch,
                                f"UNIT_{unit[i]:02d}", st])
            if iss == "DUPLICATE_CONFLICT":
                # Bản sao xung đột: cùng txn_id, số tiền khác -> giữ riêng, không gộp.
                delta = int(max(1000, round(amt * rng.uniform(0.01, 0.2) / 1000) * 1000))
                ledger_rows.append([txn_id[i], ev[i], ing_l[i], amt + delta, ch,
                                    f"UNIT_{unit[i]:02d}", st])
        if iss != "MISSING_SWITCH":
            s_amt, s_st = amt, st
            if iss == "AMOUNT_MISMATCH":
                delta = int(max(1000, round(amt * rng.uniform(0.005, 0.1) / 1000) * 1000))
                s_amt = amt + delta if rng.random() < 0.5 else max(1000, amt - delta)
            if iss == "STATUS_MISMATCH":
                s_st = "FAILED" if st == "SUCCESS" else "SUCCESS"
            switch_rows.append({"txn_id": txn_id[i], "event_time": ev[i],
                                "ingest_time": ing_s[i], "amount_vnd": s_amt,
                                "channel": ch, "status": s_st})

    # Bản ghi hỏng tiêm thêm (không thuộc ground truth): pipeline phải cách ly.
    n_bad = int(round(n * cfg["invalid_rate"]))
    for j in range(n_bad):
        bad_id = f"BAD{start_idx + j:010d}"
        kind = j % 3
        if kind == 0:      # số tiền âm ở ledger
            ledger_rows.append([bad_id, ev[j % n], ing_l[j % n], -50000,
                                CHANNELS[0], "UNIT_01", "SUCCESS"])
        elif kind == 1:    # trạng thái ngoài miền ở switch
            switch_rows.append({"txn_id": bad_id, "event_time": ev[j % n],
                                "ingest_time": ing_s[j % n], "amount_vnd": 100000,
                                "channel": CHANNELS[1], "status": "UNKNOWN"})
        else:              # kênh ngoài miền ở ledger
            ledger_rows.append([bad_id, ev[j % n], ing_l[j % n], 200000,
                                "CASH", "UNIT_02", "SUCCESS"])

    n_null = int(round(n * cfg.get("null_rate", 0)))
    for j in range(n_null):
        null_id = f"NUL{start_idx + j:010d}"
        if j % 2 == 0:  # ledger thiếu status (CSV trường rỗng -> NULL)
            ledger_rows.append([null_id, ev[j % n], ing_l[j % n], 100000,
                                CHANNELS[0], "UNIT_01", ""])
        else:           # switch thiếu channel (JSON null)
            switch_rows.append({"txn_id": null_id, "event_time": ev[j % n],
                                "ingest_time": ing_s[j % n], "amount_vnd": 100000,
                                "channel": None, "status": "SUCCESS"})

    expected = [(txn_id[i], ISSUES[issue[i]]) for i in range(n)]
    counts = {ISSUES[k]: int((issue == k).sum()) for k in range(len(ISSUES))}
    return ledger_rows, switch_rows, expected, counts


def sha256_of(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--n", type=int, required=True, help="Số giao dịch gốc")
    ap.add_argument("--start", default="2026-11-01", help="Ngày bắt đầu YYYY-MM-DD (UTC)")
    ap.add_argument("--end", default="2026-11-30", help="Ngày kết thúc YYYY-MM-DD (UTC)")
    ap.add_argument("--output", required=True, help="Thư mục raw đầu ra")
    ap.add_argument("--batch-size", type=int, default=100_000)
    ap.add_argument("--rate", type=float, default=0,
                    help="events/s khi phát lại stream (0 = ghi batch nhanh nhất)")
    ap.add_argument("--missing-ledger", type=float, default=0.003)
    ap.add_argument("--missing-switch", type=float, default=0.003)
    ap.add_argument("--amount-mismatch", type=float, default=0.002)
    ap.add_argument("--status-mismatch", type=float, default=0.002)
    ap.add_argument("--duplicate-conflict", type=float, default=0.005)
    ap.add_argument("--late-rate", type=float, default=0.02)
    ap.add_argument("--invalid-rate", type=float, default=0.001)
    ap.add_argument("--null-rate", type=float, default=0.0,
                    help="Tỷ lệ dòng tiêm thêm status/channel NULL để kiểm thử")
    args = ap.parse_args()

    start = datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    end = datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    days = (end - start).days + 1
    if days <= 0 or args.n <= 0:
        print("Khoảng ngày hoặc n không hợp lệ", file=sys.stderr); return 2
    if args.batch_size <= 0 or args.rate < 0:
        print("batch-size phải > 0 và rate >= 0", file=sys.stderr); return 2
    issue_rates = [args.missing_ledger, args.missing_switch, args.amount_mismatch,
                   args.status_mismatch, args.duplicate_conflict]
    if any(not 0 <= r <= 1 for r in issue_rates + [args.late_rate,
                                                   args.invalid_rate,
                                                   args.null_rate]):
        print("Mọi tỷ lệ phải nằm trong [0, 1]", file=sys.stderr); return 2
    if sum(issue_rates) >= 1:
        print("Tổng tỷ lệ 5 nhóm lỗi phải < 1", file=sys.stderr); return 2
    cfg = {k: getattr(args, k) for k in
           ["missing_ledger", "missing_switch", "amount_mismatch", "status_mismatch",
            "duplicate_conflict", "late_rate", "invalid_rate", "null_rate"]}

    ledger_dir = os.path.join(args.output, "ledger")
    switch_dir = os.path.join(args.output, "switch")
    gt_dir = os.path.join(args.output, "ground_truth")
    for d in (ledger_dir, switch_dir, gt_dir):
        os.makedirs(d, exist_ok=True)

    rng = np.random.default_rng(args.seed)
    totals = {k: 0 for k in ISSUES}
    n_ledger = n_switch = 0
    t0 = time.time()
    gt_path = os.path.join(gt_dir, "expected_issue.csv")
    with open(gt_path, "w", newline="", encoding="utf-8") as gf:
        gw = csv.writer(gf); gw.writerow(["txn_id", "expected_issue"])
        done, part = 0, 0
        while done < args.n:
            m = min(args.batch_size, args.n - done)
            ledger, switch, expected, counts = generate_batch(
                rng, done, m, int(start.timestamp()), days, cfg)
            for k in totals: totals[k] += counts[k]
            with open(os.path.join(ledger_dir, f"part-{part:05d}.csv"),
                      "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["txn_id", "posting_time", "ingest_time", "amount_vnd",
                            "channel", "unit_id", "status"])
                w.writerows(ledger)
            with open(os.path.join(switch_dir, f"part-{part:05d}.json"),
                      "w", encoding="utf-8") as f:
                for row in switch:
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
            gw.writerows(expected)
            n_ledger += len(ledger); n_switch += len(switch)
            done += m; part += 1
            if args.rate > 0:  # phát lại có kiểm soát tốc độ cho demo stream
                expected_t = done / args.rate
                if time.time() - t0 < expected_t:
                    time.sleep(expected_t - (time.time() - t0))
            elapsed = time.time() - t0
            print(f"[{done:,}/{args.n:,}] ledger={n_ledger:,} switch={n_switch:,} "
                  f"elapsed={elapsed:.2f}s "
                  f"throughput={done / elapsed if elapsed else 0:.1f} txn/s",
                  flush=True)

    def dir_bytes(d):
        return sum(os.path.getsize(os.path.join(d, f)) for f in os.listdir(d))
    manifest = {
        "project": "CS330 Project 23 - Doi soat giao dich thanh toan so",
        "seed": args.seed, "n_transactions": args.n, "days": days,
        "start": args.start, "end": args.end, "batch_size": args.batch_size,
        "rate_events_per_sec": args.rate, "rates": cfg,
        "rows": {"ledger": n_ledger, "switch": n_switch, "ground_truth": args.n},
        "issue_counts_ground_truth": totals,
        "bytes": {"ledger": dir_bytes(ledger_dir), "switch": dir_bytes(switch_dir),
                  "ground_truth": os.path.getsize(gt_path)},
        "sha256_expected_issue": sha256_of(gt_path),
         "generated_seconds": round(time.time() - t0, 2),
        "actual_throughput_txn_per_sec": round(
            args.n / (time.time() - t0), 1) if time.time() > t0 else None,
        "emitted_rows_total": n_ledger + n_switch,
        "note": "Du lieu mo phong, khong chua thong tin ca nhan hay tai khoan that.",
    }
    with open(os.path.join(args.output, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
