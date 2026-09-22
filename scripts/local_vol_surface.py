"""Phase 2 本地派生管线: vol_surface + iv_rank 重建 (ares DEBTS #30, 2026-09-22).

算法真源: vps:/opt/Crypto_FreeAPIs_v2/processors/{vol_surface,iv_rank}.py (r16 前版本)
验收真源: 湖 raw/deribit/vol_surface/ 08-15→09-19 (36 天历史输出)
输入:     湖 raw/deribit/options_greeks/ 日文件

用法:
  # 验证模式(旧 schema 输入 vs 湖上真源):
  python vol_surface_derived.py --date 2026-09-10 --symbol BTC_USDC --schema old --validate
  # 生产模式(新 schema):
  python vol_surface_derived.py --date 2026-09-21 --symbol BTC_USDC --schema new

口径(与旧实现逐条对齐):
  atm_iv      = 距 underlying 最近 strike 的 iv (ATM 带内 iv>0 过滤, 渐进 5%→15%→50%)
  skew_25d    = delta 最接近 +0.25 的 iv − 最接近 −0.25 的 iv (全链, 不滤 iv=0)
  butterfly   = (call25 iv + put25 iv)/2 − atm_iv
  term_structure = 每 expiry 最近 strike 的 iv
  iv_rank     = (历史日收盘 atm_iv 序列中 ≤ 当前值的比例)×100, 当日不入窗(无前视)
  历史窗      = 此前各 UTC 日"当日最后有效 atm_iv", 最多 252 日
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import ast

LAKE = os.environ.get("DATALAKE", os.path.expanduser("~/datalake"))
GREEKS_DIR = f"{LAKE}/raw/deribit/options_greeks"
TRUTH_DIR = f"{LAKE}/raw/deribit/vol_surface"
LOOKBACK_DAYS = 252

# 旧/新 schema 列映射 (新 raw: 自算 BS 列退役, deribit_* 为官方值 corr≈0.9997)
COLMAP = {
    "old": {"iv": "iv", "delta": "delta"},
    "new": {"iv": "mark_iv", "delta": "deribit_delta"},
}


# ── 核心算法(与旧实现对齐) ──

def filter_near_atm(df: pd.DataFrame, px: float, iv_col: str) -> pd.DataFrame:
    for threshold in (0.05, 0.15, 0.50):
        moneyness = (df["strike"] - px).abs() / px
        near = df[moneyness <= threshold]
        valid = near[near[iv_col] > 0]
        if not valid.empty:
            return valid
    return df


def build_atm_iv(df: pd.DataFrame, iv_col: str) -> float:
    if df.empty:
        return 0.0
    idx = (df["strike"] - df["underlying_price"]).abs().idxmin()
    return float(df.loc[idx, iv_col])


def build_skew(df: pd.DataFrame, iv_col: str, delta_col: str) -> float:
    if df.empty or delta_col not in df.columns:
        return 0.0
    c_idx = (df[delta_col] - 0.25).abs().idxmin()
    p_idx = (df[delta_col] - (-0.25)).abs().idxmin()
    return float(df.loc[c_idx, iv_col]) - float(df.loc[p_idx, iv_col])


def build_butterfly(df: pd.DataFrame, iv_col: str, delta_col: str, atm_iv: float) -> float:
    if df.empty or delta_col not in df.columns:
        return 0.0
    c_idx = (df[delta_col] - 0.25).abs().idxmin()
    p_idx = (df[delta_col] - (-0.25)).abs().idxmin()
    return (float(df.loc[c_idx, iv_col]) + float(df.loc[p_idx, iv_col])) / 2.0 - atm_iv


def build_term_structure(df: pd.DataFrame, iv_col: str) -> Dict[str, float]:
    out: Dict[str, float] = {}
    for expiry, g in df.groupby("expiry"):
        idx = (g["strike"] - g["underlying_price"]).abs().idxmin()
        out[str(expiry)] = float(g.loc[idx, iv_col])
    return out


def compute_rank(current_iv: float, hist: List[float]) -> float:
    if not hist or current_iv is None or not (current_iv > 0):
        return 50.0
    return sum(1 for h in hist if h <= current_iv) / len(hist) * 100.0


# ── 历史窗口(湖上 vol_surface 日收盘重建) ──

def daily_closes_from_truth(symbol: str, before_date: str) -> List[float]:
    """此前各 UTC 日的当日最后有效 atm_iv(升序), 模拟 IVRankTracker 窗口。

    双源合并(旧 bootstrap 语义): 湖真源 parquet + VPS state JSON(state 覆盖同日期)。"""
    import json as _json
    closes: Dict[str, float] = {}
    import re
    for f in sorted(glob.glob(f"{TRUTH_DIR}/{symbol}_*.parquet")):
        m = re.search(r'(2026-\d{2}-\d{2})', os.path.basename(f))
        if not m: continue
        d = m.group(1)
        if d >= before_date:
            continue
        try:
            df = pd.read_parquet(f, columns=["timestamp", "atm_iv"])
        except Exception:
            continue
        valid = df[df["atm_iv"] > 0].sort_values("timestamp")
        if not valid.empty:
            closes[d] = float(valid["atm_iv"].iloc[-1])
    state_f = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "deribit-options-data-collector", "state", f"iv_rank_{symbol}.json")
    if os.path.exists(state_f):
        try:
            st = _json.load(open(state_f))
            for item in st.get("history", []):
                d, iv = item["date"], item["iv"]
                if d < before_date and iv and iv > 0:
                    closes[d] = float(iv)  # state 覆盖(旧合并语义)
        except Exception as e:
            print(f"  state 读取失败: {e}")
    seq = sorted(closes.items())
    return [iv for _, iv in seq[-LOOKBACK_DAYS:]]


def run_day(date: str, symbol: str, schema: str, validate: bool) -> Optional[pd.DataFrame]:
    src = f"{GREEKS_DIR}/{symbol}_{date}.parquet"
    if not os.path.exists(src):
        print(f"✗ 输入不存在: {src}")
        return None
    cm = COLMAP[schema]
    iv_col, delta_col = cm["iv"], cm["delta"]
    day = pd.read_parquet(src)
    needed = {"strike", "underlying_price", "expiry", "timestamp", iv_col}
    missing = needed - set(day.columns)
    if missing:
        print(f"✗ 缺列 {missing} (schema={schema})")
        return None
    if delta_col not in day.columns:
        delta_col = None

    hist = daily_closes_from_truth(symbol, date)
    print(f"历史窗: {len(hist)} 日 ({min(hist):.2f}~{max(hist):.2f})" if hist else "历史窗: 空")

    rows = []
    for ts, tick in day.groupby("timestamp"):
        px = float(tick["underlying_price"].iloc[0])
        # 旧口径: build_surface 用单一 px 覆盖整列 underlying_price(各到期日行的
        # 自带 underlying 有微差, 不覆盖会扰动 ATM 距离排序 → 选行漂移)
        tick = tick.copy()
        tick["underlying_price"] = px
        atm_subset = filter_near_atm(tick, px, iv_col)
        if atm_subset.empty:
            atm_subset = tick
        atm_iv = build_atm_iv(atm_subset, iv_col)
        skew = build_skew(tick, iv_col, delta_col) if delta_col else 0.0
        bf = build_butterfly(tick, iv_col, delta_col, atm_iv) if delta_col else 0.0
        term = build_term_structure(tick, iv_col)
        quality = "good"
        if atm_subset.empty or (atm_iv == 0.0 and skew == 0.0 and bf == 0.0):
            quality = "estimated"
        rows.append(dict(timestamp=int(ts), symbol=symbol, atm_iv=atm_iv,
                         skew_25d=skew, butterfly_25d=bf,
                         iv_rank=compute_rank(atm_iv, hist),
                         term_structure=term, quality=quality))
    out = pd.DataFrame(rows)
    print(f"重算: {len(out)} ticks")
    if validate:
        truth_f = f"{TRUTH_DIR}/{symbol}_{date}.parquet"
        if not os.path.exists(truth_f):
            print("✗ 真源不存在, 无法对照")
            return out
        truth = pd.read_parquet(truth_f)
        m = truth.merge(out, on="timestamp", suffixes=("_t", "_r"))
        print(f"对照: 真源 {len(truth)} ticks, 重算 {len(out)}, 时间戳命中 {len(m)} ({len(m)/max(len(truth),1)*100:.1f}%)")
        for col in ["atm_iv", "skew_25d", "butterfly_25d", "iv_rank"]:
            if col + "_t" not in m.columns:
                continue
            d = (m[col + "_t"] - m[col + "_r"]).abs()
            match = (d < 0.01).mean() * 100
            corr = m[col + "_t"].corr(m[col + "_r"])
            print(f"  {col:14s} max|Δ|={d.max():9.4f}  |Δ|<0.01 占比={match:6.2f}%  corr={corr:.6f}")
        # term_structure 抽样对照(首个命中 tick)
        if len(m):
            i = m.index[0]
            ts_t, ts_r = m.loc[i, "term_structure_t"], m.loc[i, "term_structure_r"]
            if isinstance(ts_t, str): ts_t = ast.literal_eval(ts_t)
            if isinstance(ts_r, str): ts_r = ast.literal_eval(ts_r)
            keys = sorted(set(ts_t) | set(ts_r))
            diffs = [abs(ts_t.get(k, 0) - ts_r.get(k, 0)) for k in keys]
            print(f"  term_structure 样本: {len(keys)} expiry, max|Δ|={max(diffs):.4f}")
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--symbol", default="BTC_USDC")
    ap.add_argument("--schema", choices=["old", "new"], default="old")
    ap.add_argument("--validate", action="store_true")
    ap.add_argument("--out", default=None, help="重算结果输出 parquet(可选)")
    a = ap.parse_args()
    res = run_day(a.date, a.symbol, a.schema, a.validate)
    if a.out and res is not None:
        os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
        res.to_parquet(a.out, index=False)
        print(f"已写: {a.out}")
