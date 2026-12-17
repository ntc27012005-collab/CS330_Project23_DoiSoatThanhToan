"""Logic lọc dashboard dùng chung cho app Streamlit và kiểm thử.

Một bộ lọc (ngày/kênh/đơn vị/loại ngoại lệ) áp dụng đồng bộ cho KPI,
biểu đồ ngoại lệ theo loại và bảng drill-down, tránh tình trạng mỗi
thành phần hiển thị một tập dữ liệu khác nhau.
"""
from __future__ import annotations

import pandas as pd


def _date_mask(series: pd.Series, date_range) -> pd.Series:
    dates = pd.to_datetime(series)
    if not date_range or len(date_range) != 2:
        return pd.Series(True, index=series.index)
    return dates.between(pd.Timestamp(date_range[0]),
                         pd.Timestamp(date_range[1]))


def filter_daily(daily: pd.DataFrame, channels, units, date_range) -> pd.DataFrame:
    mask = (daily["channel"].isin(channels) & daily["unit_id"].isin(units)
            & _date_mask(daily["recon_date"], date_range))
    return daily[mask]


def filter_exceptions(exceptions: pd.DataFrame, channels, units,
                      date_range, kinds) -> pd.DataFrame:
    if exceptions.empty:
        return exceptions
    mask = (exceptions["channel"].isin(channels)
            & exceptions["unit_id"].isin(units)
            & exceptions["issue_type"].isin(kinds)
            & _date_mask(exceptions["recon_date"], date_range))
    return exceptions[mask]


def issue_counts(exceptions: pd.DataFrame) -> pd.DataFrame:
    """Số ngoại lệ theo loại từ chính tập đã lọc (đồng bộ với drill-down)."""
    if exceptions.empty:
        return pd.DataFrame(columns=["issue_type", "txn_count"])
    return (exceptions.groupby("issue_type").size()
            .rename("txn_count").reset_index()
            .sort_values("txn_count", ascending=False))


def paginate(df: pd.DataFrame, page: int, page_size: int) -> pd.DataFrame:
    page = max(page, 1)
    start = (page - 1) * page_size
    return df.iloc[start:start + page_size]


def stream_summary(stream_df: pd.DataFrame) -> dict:
    """Tóm tắt snapshot đối soát streaming cho dashboard F05."""
    if stream_df.empty:
        return {"total": 0, "pending": 0, "by_issue": {}}
    return {
        "total": int(len(stream_df)),
        "pending": int((stream_df.get("recon_state") == "PENDING").sum()),
        "by_issue": {str(k): int(v) for k, v in
                     stream_df["issue_type"].value_counts().items()},
    }


def search_txn(query: str, exceptions: pd.DataFrame,
               conflicts: pd.DataFrame, stream_df: pd.DataFrame) -> dict:
    """Theo dõi một giao dịch qua batch, xung đột và snapshot streaming."""
    q = (query or "").strip().lower()
    out = {}
    for name, df in [("exceptions", exceptions), ("conflicts", conflicts),
                     ("stream", stream_df)]:
        if df is None or df.empty or "txn_id" not in df.columns or not q:
            out[name] = df.iloc[0:0] if df is not None else pd.DataFrame()
        else:
            out[name] = df[df["txn_id"].astype(str).str.lower()
                           .str.contains(q, regex=False)]
    return out
