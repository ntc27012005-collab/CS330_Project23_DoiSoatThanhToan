"""Dashboard đối soát (F05) - Streamlit.

Đọc CSV serving do pipeline Spark xuất ra và snapshot đối soát streaming,
không đọc/sửa dữ liệu gốc. Một bộ lọc ngày/kênh/đơn vị/loại ngoại lệ áp
dụng đồng bộ cho KPI, biểu đồ và drill-down; bảng ngoại lệ dùng toàn bộ
exceptions_all (phân trang) thay vì chỉ mẫu 5.000.
Chạy: streamlit run dashboard/app.py -- --data data/serving/dashboard_data
"""
import argparse
import glob
import os
import sys

import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from filters import (filter_daily, filter_exceptions, issue_counts, paginate,
                     search_txn, stream_summary)


def read_one(data_dir: str, name: str) -> pd.DataFrame:
    files = glob.glob(os.path.join(data_dir, name, "**", "*.csv"),
                      recursive=True)
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data/serving/dashboard_data")
    parser.add_argument("--stream-data", default="",
                        help="Thư mục dashboard_data của stream (chứa "
                             "stream_reconciliation); mặc định cùng --data")
    args, _ = parser.parse_known_args()
    stream_dir = args.stream_data or args.data

    st.set_page_config(page_title="Đối soát thanh toán - CS330 Project 23",
                       layout="wide")
    st.title("Đối soát giao dịch thanh toán số")
    st.caption("Dữ liệu mô phỏng VND - ledger so với switch. "
               "Trạng thái NEW/REVIEWED chỉ là mô phỏng xử lý ngoại lệ.")

    daily = read_one(args.data, "by_day_channel_unit")
    exceptions = read_one(args.data, "exceptions_all")
    using_sample = False
    if exceptions.empty:  # tương thích serving cũ chưa có exceptions_all
        exceptions = read_one(args.data, "exceptions_sample")
        using_sample = not exceptions.empty
    conflicts = read_one(args.data, "duplicate_conflicts")
    if daily.empty:
        st.error("Chưa có dữ liệu serving. Hãy chạy pipeline reconcile trước.")
        return
    if using_sample:
        st.warning("Serving cũ chỉ có exceptions_sample (tối đa 5.000 dòng). "
                   "Chạy lại reconcile để có exceptions_all đầy đủ.")

    daily["recon_date"] = pd.to_datetime(daily["recon_date"])
    if not exceptions.empty:
        exceptions["recon_date"] = pd.to_datetime(exceptions["recon_date"])
    with st.sidebar:
        st.header("Bộ lọc (áp dụng đồng bộ)")
        channels = st.multiselect("Kênh", sorted(daily["channel"].unique()),
                                  default=sorted(daily["channel"].unique()))
        units = st.multiselect("Đơn vị", sorted(daily["unit_id"].unique()),
                               default=sorted(daily["unit_id"].unique()))
        dmin, dmax = daily["recon_date"].min(), daily["recon_date"].max()
        date_range = st.date_input("Khoảng ngày", (dmin, dmax),
                                   min_value=dmin, max_value=dmax)
        kinds_all = (sorted(exceptions["issue_type"].unique())
                     if not exceptions.empty else [])
        kinds = st.multiselect("Loại ngoại lệ", kinds_all, default=kinds_all)
        st.header("Tự động cập nhật")
        auto_refresh = st.toggle("Tự làm mới streaming", value=True)
        refresh_seconds = st.selectbox("Chu kỳ làm mới (giây)",
                                       [5, 10, 30, 60], index=1)
    view = filter_daily(daily, channels, units, date_range)
    ex = filter_exceptions(exceptions, channels, units, date_range, kinds)

    total = int(view["txn_count"].sum())
    matched = int(view["match_count"].sum())
    exc = int(view["exception_count"].sum())
    diff = int(view["success_diff_vnd"].sum())
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Tổng giao dịch", f"{total:,}")
    c2.metric("Khớp (MATCH)", f"{matched:,}",
              f"{matched / total:.2%}" if total else "-")
    c3.metric("Ngoại lệ", f"{exc:,}", f"{exc / total:.2%}" if total else "-")
    c4.metric("Chênh lệch SUCCESS (VND)", f"{diff:,}")

    left, right = st.columns(2)
    with left:
        st.subheader("Ngoại lệ theo loại (theo bộ lọc)")
        counts = issue_counts(ex)
        if counts.empty:
            st.info("Không có ngoại lệ trong bộ lọc hiện tại.")
        else:
            st.bar_chart(counts.set_index("issue_type")["txn_count"])
    with right:
        st.subheader("Ngoại lệ theo ngày (theo bộ lọc)")
        st.line_chart(view.groupby("recon_date")["exception_count"].sum())

    st.subheader("Tổng hợp ngày / kênh / đơn vị")
    st.dataframe(view.sort_values(["recon_date", "channel", "unit_id"]),
                 use_container_width=True)

    st.subheader(f"Drill-down ngoại lệ ({len(ex):,} dòng theo bộ lọc)")
    if not ex.empty:
        ex = ex.sort_values("amount_diff_vnd", key=lambda s: s.abs(),
                            ascending=False).copy()
        if "reviewed" not in st.session_state:
            st.session_state["reviewed"] = set()
        picked = st.multiselect("Đánh dấu đã kiểm tra (mô phỏng)",
                                ex["txn_id"].head(200).tolist())
        st.session_state["reviewed"].update(picked)
        ex["review_status"] = ex["txn_id"].apply(
            lambda x: "REVIEWED" if x in st.session_state["reviewed"] else "NEW")
        page_size = st.selectbox("Số dòng mỗi trang", [50, 100, 500], index=1)
        pages = max(1, (len(ex) + page_size - 1) // page_size)
        page = st.number_input("Trang", min_value=1, max_value=pages, value=1)
        cols = [c for c in ["txn_id", "issue_type", "recon_state", "recon_date",
                            "channel", "unit_id", "ledger_amount",
                            "switch_amount", "amount_diff_vnd", "ledger_status",
                            "switch_status", "review_status"] if c in ex.columns]
        st.dataframe(paginate(ex[cols], int(page), int(page_size)),
                     use_container_width=True)
        st.caption(f"Trang {int(page)}/{pages} - tổng {len(ex):,} ngoại lệ "
                   "theo bộ lọc (toàn bộ exceptions_all, không cắt mẫu).")

    if not conflicts.empty:
        st.subheader("Chi tiết bản ghi trùng xung đột")
        txn_query = st.text_input("Tìm theo txn_id xung đột", "")
        conf_view = (conflicts[conflicts["txn_id"].str.contains(
            txn_query, case=False, na=False)] if txn_query else conflicts)
        st.caption(f"{len(conf_view):,} bản ghi xung đột (mọi phiên bản của "
                   "cả hai nguồn, không chỉ bản đại diện).")
        st.dataframe(conf_view.head(500), use_container_width=True)

    st.subheader("Theo dõi giao dịch theo txn_id")
    txn_track = st.text_input("Nhập txn_id (một phần cũng được)", "")
    stream_df = read_one(stream_dir, "stream_reconciliation")
    if txn_track:
        found = search_txn(txn_track, exceptions, conflicts, stream_df)
        for label, key in [("Ngoại lệ batch", "exceptions"),
                           ("Bản ghi xung đột", "conflicts"),
                           ("Snapshot streaming", "stream")]:
            st.caption(f"{label}: {len(found[key]):,} dòng")
            if not found[key].empty:
                st.dataframe(found[key].head(100), use_container_width=True)

    st.subheader("Đối soát streaming gần thời gian thực")

    def render_stream() -> None:
        df = read_one(stream_dir, "stream_reconciliation")
        summary = stream_summary(df)
        if summary["total"] == 0:
            st.info("Chưa có snapshot streaming. Chạy src/stream_replay.py "
                    "rồi chờ tự làm mới.")
            return
        s1, s2 = st.columns(2)
        s1.metric("Giao dịch đã thấy (stream)", f"{summary['total']:,}")
        s2.metric("Đang PENDING chờ phía còn lại", f"{summary['pending']:,}")
        st.bar_chart(pd.Series(summary["by_issue"], name="txn_count"))
        st.dataframe(df.head(500), use_container_width=True)

    if auto_refresh:
        # Fragment tự chạy lại theo chu kỳ, không reload toàn trang/bộ lọc.
        st.fragment(run_every=f"{refresh_seconds}s")(render_stream)()
    else:
        if st.button("Làm mới dữ liệu streaming"):
            st.rerun()
        render_stream()


if __name__ == "__main__":
    main()
