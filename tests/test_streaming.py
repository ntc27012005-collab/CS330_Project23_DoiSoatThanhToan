"""Kiểm thử tích hợp streaming hai nguồn theo hai giai đoạn file tới.

Giai đoạn 1 chỉ có ledger -> MISSING_SWITCH/PENDING.
Giai đoạn 2 switch tới muộn (cùng checkpoint) -> cập nhật MATCH và
AMOUNT_MISMATCH, không xử lý lại file ledger cũ.
"""
import glob
import os
import subprocess
import sys

import pandas as pd


def _run_stream(root, ledger_in, switch_in, out, checkpoint):
    subprocess.run(
        [sys.executable, os.path.join(root, "src", "stream_replay.py"),
         "--ledger-input", str(ledger_in), "--switch-input", str(switch_in),
         "--output", str(out), "--checkpoint", str(checkpoint),
         "--available-now"],
        check=True, capture_output=True, text=True, timeout=600)


def _snapshot(out):
    files = glob.glob(os.path.join(
        str(out), "dashboard_data", "stream_reconciliation", "**", "*.csv"),
        recursive=True)
    assert files, "stream chưa xuất snapshot"
    df = pd.concat([pd.read_csv(f) for f in files], ignore_index=True)
    return {r.txn_id: (r.issue_type, r.recon_state) for r in df.itertuples()}


def test_streaming_pending_then_late_switch_updates(tmp_path):
    root = os.path.join(os.path.dirname(__file__), "..")
    ledger_in, switch_in = tmp_path / "ledger-in", tmp_path / "switch-in"
    ledger_in.mkdir(); switch_in.mkdir()
    out, checkpoint = tmp_path / "out", tmp_path / "checkpoint"
    (ledger_in / "part-00000.csv").write_text(
        "txn_id,posting_time,ingest_time,amount_vnd,channel,unit_id,status\n"
        "TXN1,2026-11-01T10:00:00Z,2026-11-01T10:00:10Z,100000,ATM,UNIT_01,SUCCESS\n"
        "TXN2,2026-11-01T10:01:00Z,2026-11-01T10:01:10Z,200000,ATM,UNIT_01,SUCCESS\n",
        encoding="utf-8")
    _run_stream(root, ledger_in, switch_in, out, checkpoint)
    assert _snapshot(out) == {
        "TXN1": ("MISSING_SWITCH", "PENDING"),
        "TXN2": ("MISSING_SWITCH", "PENDING"),
    }
    (switch_in / "part-00000.json").write_text(
        '{"txn_id":"TXN1","event_time":"2026-11-01T10:00:05Z",'
        '"ingest_time":"2026-11-01T10:20:00Z","amount_vnd":100000,'
        '"channel":"ATM","status":"SUCCESS"}\n'
        '{"txn_id":"TXN2","event_time":"2026-11-01T10:01:05Z",'
        '"ingest_time":"2026-11-01T10:21:00Z","amount_vnd":250000,'
        '"channel":"ATM","status":"SUCCESS"}\n', encoding="utf-8")
    _run_stream(root, ledger_in, switch_in, out, checkpoint)
    assert _snapshot(out) == {
        "TXN1": ("MATCH", "CONFIRMED"),
        "TXN2": ("AMOUNT_MISMATCH", "CONFIRMED"),
    }


def test_watermark_drops_late_event_from_closed_window(tmp_path):
    """Watermark thật: bản tin vượt watermark bị loại khỏi cửa sổ đã đóng,
    nhưng vẫn vào kho trạng thái đối soát (không tạo thiếu giả)."""
    root = os.path.join(os.path.dirname(__file__), "..")
    ledger_in, switch_in = tmp_path / "ledger-in", tmp_path / "switch-in"
    ledger_in.mkdir(); switch_in.mkdir()
    out, checkpoint = tmp_path / "out", tmp_path / "checkpoint"
    header = "txn_id,posting_time,ingest_time,amount_vnd,channel,unit_id,status\n"
    # 10:00 và 11:00 -> watermark = 11:00 - 30 phut = 10:30, dong cua so 10:00.
    (ledger_in / "part-00000.csv").write_text(
        header
        + "TXN1,2026-11-01T10:00:00Z,2026-11-01T10:00:10Z,100000,ATM,UNIT_01,SUCCESS\n"
        + "TXN2,2026-11-01T11:00:00Z,2026-11-01T11:00:10Z,200000,ATM,UNIT_01,SUCCESS\n",
        encoding="utf-8")
    _run_stream(root, ledger_in, switch_in, out, checkpoint)
    # Ban tin muon event_time 10:02 < watermark 10:30.
    (ledger_in / "part-00001.csv").write_text(
        header
        + "TXN3,2026-11-01T10:02:00Z,2026-11-01T11:05:00Z,300000,ATM,UNIT_01,SUCCESS\n",
        encoding="utf-8")
    _run_stream(root, ledger_in, switch_in, out, checkpoint)

    window_files = glob.glob(os.path.join(
        str(out), "dashboard_data", "window_counts", "*.csv"))
    assert window_files, "chua xuat window_counts"
    windows = pd.concat([pd.read_csv(f) for f in window_files],
                        ignore_index=True)
    # Cua so 10:00 chi co TXN1; TXN3 muon bi watermark loai, TXN2 o cua so
    # 11:00 chua dong nen chua phat append. Tong = 1.
    assert int(windows["txn_count"].sum()) == 1
    # Doi soat van thay ca 3 giao dich (khong loai ban tin muon).
    assert set(_snapshot(out)) == {"TXN1", "TXN2", "TXN3"}


def test_replay_same_checkpoint_no_duplicates(tmp_path):
    """Replay cùng inbox + checkpoint: không xử lý lại, snapshot không nhân đôi."""
    root = os.path.join(os.path.dirname(__file__), "..")
    ledger_in, switch_in = tmp_path / "ledger-in", tmp_path / "switch-in"
    ledger_in.mkdir(); switch_in.mkdir()
    out, checkpoint = tmp_path / "out", tmp_path / "checkpoint"
    (ledger_in / "part-00000.csv").write_text(
        "txn_id,posting_time,ingest_time,amount_vnd,channel,unit_id,status\n"
        "TXN1,2026-11-01T10:00:00Z,2026-11-01T10:00:10Z,100000,ATM,UNIT_01,SUCCESS\n",
        encoding="utf-8")
    _run_stream(root, ledger_in, switch_in, out, checkpoint)
    first = _snapshot(out)
    _run_stream(root, ledger_in, switch_in, out, checkpoint)
    assert _snapshot(out) == first == {"TXN1": ("MISSING_SWITCH", "PENDING")}


def test_pending_confirms_after_clock_advances_without_new_data(tmp_path):
    """Không có dữ liệu mới: micro-batch rỗng tiến đồng hồ, PENDING quá
    30 phút chuyển CONFIRMED thay vì treo mãi."""
    import time as _time
    root = os.path.join(os.path.dirname(__file__), "..")
    ledger_in, switch_in = tmp_path / "ledger-in", tmp_path / "switch-in"
    ledger_in.mkdir(); switch_in.mkdir()
    out, checkpoint = tmp_path / "out", tmp_path / "checkpoint"
    (ledger_in / "part-00000.csv").write_text(
        "txn_id,posting_time,ingest_time,amount_vnd,channel,unit_id,status\n"
        "TXN1,2026-11-01T10:00:00Z,2026-11-01T10:00:10Z,100000,ATM,UNIT_01,SUCCESS\n",
        encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, os.path.join(root, "src", "stream_replay.py"),
         "--ledger-input", str(ledger_in), "--switch-input", str(switch_in),
         "--output", str(out), "--checkpoint", str(checkpoint),
         "--trigger-seconds", "2", "--clock-mode", "simulated",
         "--clock-step-minutes", "10"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        deadline = _time.time() + 300
        result = {}
        while _time.time() < deadline:
            _time.sleep(5)
            try:
                result = _snapshot(out)
            except AssertionError:
                continue
            if result.get("TXN1") == ("MISSING_SWITCH", "CONFIRMED"):
                break
        assert result.get("TXN1") == ("MISSING_SWITCH", "CONFIRMED"), result
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
