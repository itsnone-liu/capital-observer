"""同花顺行业资金流（互补源，不是东财的替代）。

背景（2026-12-21）：东财 push2delay/push2his 对多个出口持续 502，`em_flow` 只能
靠 r.jina.ai 兜底且时间不稳。同花顺「行业资金流」页（data.10jqka.com.cn）从
米线**直连 200**，akshare `stock_fund_flow_industry` 能取到 90 个行业当日
净额/流入/流出/涨跌幅/公司家数（单位：亿元）。

定位：**fill-only 的第二视角**，落在独立 source_id（`ths.fund_flow_industry`），
`subject_key = ths:{行业名}`，不与东财 BK 板块混用/相加；只在东财缺数时给
「板块资金方向」一个交叉确认。**同花顺的行业分类与东财 BK 不同**，不做映射
（映射错误比缺数更糟）。
"""
from __future__ import annotations

import datetime as dt
import io
from typing import Iterable

import akshare as ak
import pandas as pd

from ingestion.base import CollectionAdapter

SOURCE = "ths.fund_flow_industry"
METRICS = {
    "净额": ("ths_net_inflow", "yi"),
    "流入资金": ("ths_inflow", "yi"),
    "流出资金": ("ths_outflow", "yi"),
    "行业-涨跌幅": ("ths_change_pct", "pct"),
    "公司家数": ("ths_member_count", "count"),
}


class THSIndustryFlowAdapter(CollectionAdapter):
    """同花顺行业资金流（即时快照，单位亿元）。"""

    source_id = SOURCE
    upstream_id = "10jqka.com.cn"
    parser_version = "v1"
    min_interval = 1.0
    fill_only = True

    def discover(self) -> Iterable[str]:
        return ["today"]

    def fetch(self, item: str) -> dict:
        # 「即时」是盘中实时值；盘中写库会把半天数据标成当日事实（2026-12-21
        # 已踩过：em snapshot 10:20 写 12-21，删了 2970 行）。收盘后才允许取。
        from datetime import datetime
        now = datetime.now()
        if now.weekday() < 5 and (now.hour, now.minute) < (15, 5):
            raise RuntimeError("THS '即时' 是盘中值，收盘后(15:05+)才写库")
        df = ak.stock_fund_flow_industry(symbol="即时")
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        return {"payload": buf.getvalue(), "url": "ths:stock_fund_flow_industry/即时",
                "content_type": "text/csv"}

    def parse(self, item: str, raw: dict) -> list[dict]:
        if not raw.get("payload", "").strip():
            return []
        df = pd.read_csv(io.StringIO(raw["payload"]))
        today = dt.date.today().isoformat()
        recs = []
        for _, row in df.iterrows():
            name = str(row.get("行业", "")).strip()
            if not name:
                continue
            for col, (metric, unit) in METRICS.items():
                v = row.get(col)
                if v is None or pd.isna(v):
                    continue
                try:
                    val = float(str(v).replace("%", ""))
                except ValueError:
                    continue
                recs.append(dict(
                    kind="fact", table="fact_observation",
                    subject_key=f"ths:{name}", asset_key=f"ths:{name}",
                    metric=metric, value=val, unit=unit, currency="CNY",
                    effective_at=today, published_at=today,
                    quality_status="valid",
                ))
        return recs
