"""Dashboard đối soát (F05) - Streamlit.

Đọc CSV tổng hợp do pipeline Spark xuất ra (serving/dashboard_data),
không đọc dữ liệu gốc và không tự sửa dữ liệu nguồn.
Chạy: streamlit run dashboard/app.py -- --data ../data/serving/dashboard_data
"""
import argparse
import glob
import os

import pandas as pd
import streamlit as st


def read_one(data_dir: str, name: str) -> pd.DataFrame:
    files = glob.glob(os.path.join(data_dir, name, "*.csv"))
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data/serving/dashboard_data")
    args, _ = parser.parse_known_args()

    st.set_page_config(page_title="Đối soát thanh toán - CS330 Project 23",
                       layout="wide")
    st.title("Đối soát giao dịch thanh toán số")
    st.caption("Dữ liệu mô phỏng VND - ledger so với switch. "
               "Trạng thái NEW/REVIEWED chỉ là mô phỏng xử lý ngoại lệ.")

    by_issue = read_one(args.data, "by_issue")
    daily = read_one(args.data, "by_day_channel_unit")
    exceptions = read_one(args.data, "exceptions_sample")
    if by_issue.empty or daily.empty:
        st.error("Chưa có dữ liệu serving. Hãy chạy pipeline reconcile trước.")
        return

    daily["recon_date"] = pd.to_datetime(daily["recon_date"])
    with st.sidebar:
        st.header("Bộ lọc")
        channels = st.multiselect("Kênh", sorted(daily["channel"].unique()),
                                  default=sorted(daily["channel"].unique()))
        units = st.multiselect("Đơn vị", sorted(daily["unit_id"].unique()),
                               default=sorted(daily["unit_id"].unique()))
        dmin, dmax = daily["recon_date"].min(), daily["recon_date"].max()
        date_range = st.date_input("Khoảng ngày", (dmin, dmax),
                                   min_value=dmin, max_value=dmax)
    mask = daily["channel"].isin(channels) & daily["unit_id"].isin(units)
    if len(date_range) == 2:
        mask &= daily["recon_date"].between(pd.Timestamp(date_range[0]),
                                            pd.Timestamp(date_range[1]))
    view = daily[mask]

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
        st.subheader("Ngoại lệ theo loại")
        st.bar_chart(by_issue.set_index("issue_type")["txn_count"])
    with right:
        st.subheader("Ngoại lệ theo ngày")
        per_day = view.groupby("recon_date")["exception_count"].sum()
        st.line_chart(per_day)

    st.subheader("Tổng hợp ngày / kênh / đơn vị")
    st.dataframe(view.sort_values(["recon_date", "channel", "unit_id"]),
                 use_container_width=True)

    st.subheader("Drill-down ngoại lệ (mẫu chênh lệch lớn nhất)")
    if not exceptions.empty:
        kinds = st.multiselect("Loại ngoại lệ",
                               sorted(exceptions["issue_type"].unique()),
                               default=sorted(exceptions["issue_type"].unique()))
        ex = exceptions[exceptions["issue_type"].isin(kinds)].copy()
        if "reviewed" not in st.session_state:
            st.session_state["reviewed"] = set()
        picked = st.multiselect("Đánh dấu đã kiểm tra (mô phỏng)",
                                ex["txn_id"].head(200).tolist())
        st.session_state["reviewed"].update(picked)
        ex["review_status"] = ex["txn_id"].apply(
            lambda x: "REVIEWED" if x in st.session_state["reviewed"] else "NEW")
        cols = [c for c in ["txn_id", "issue_type", "recon_state", "channel",
                            "unit_id", "ledger_amount", "switch_amount",
                            "amount_diff_vnd", "ledger_status", "switch_status",
                            "review_status"] if c in ex.columns]
        st.dataframe(ex[cols], use_container_width=True)


if __name__ == "__main__":
    main()
