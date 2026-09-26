"""Phase 2 本地补算阶段 1: greeks(自算 BS 7 列) — 采集替代计算 (ares DEBTS #30).

r16 RAW_CHAIN_MODE 停掉的计算在本地的延迟执行: 为新 schema(24 列)日文件
补回旧 31 列 schema 的自算列 — iv, iv_source, delta, gamma, vega, theta, rho。

算法真源: vps processors/greeks_processor.py compute_batch (逐条对齐):
  iv        = mark_iv(>0) 优先, 次 mid_iv=(bid_iv+ask_iv)/2, 否则 fallback 50
  iv_source = rest_api / fallback
  TTE       = 文件存储的 time_to_expiry_years(采集时刻值, 精确复现)
  T clamp   = max(T, 1h/8760h) 防 gamma→∞
  zombie    = (bid>0 | ask>0) & TTE>5min & |K-S|/S < 50%
  BS        = 标准公式, sigma=iv/100, r=年化连续利率(默认 0.05, 可 --rfr)
  vega per 1% / theta per day / rho per 1%

用法:
  # 自验证(旧日期文件自带真值列):
  python local_greeks.py --date 2026-09-10 --symbol BTC_USDC --schema old --validate
  # 生产(新 schema 补列, 输出 31 列):
  python local_greeks.py --date 2026-09-21 --symbol BTC_USDC --schema new --out PATH
"""
from __future__ import annotations

import argparse
import glob
import os
import sys

import numpy as np
import pandas as pd
from scipy.special import ndtr

LAKE = os.environ.get("DATALAKE", os.path.expanduser("~/datalake"))
GREEKS_DIR = f"{LAKE}/raw/deribit/options_greeks"
FRED_DIR = f"{LAKE}/raw/deribit/risk_free_rate"

DAYS_PER_YEAR = 365.25
MIN_TTE_YEARS = 5.0 / (365.25 * 24 * 60)   # 距到期 <5min 剔除
MAX_OTM_PCT = 0.50                          # >50% OTM 剔除
FALLBACK_IV = 50.0                          # 无任何 IV 源时的回退值(%)
MIN_T_CLAMP = 1.0 / 8760.0                  # T 下限=1h
NEW_COLS = ["iv", "iv_source", "delta", "gamma", "vega", "theta", "rho"]


DEFAULT_RFR = 0.038  # 旧管线实测口径: FRED DGS1MO 插值连续复利(2026-09 反推 r=0.038,
                     # theta/vega 残差降至 float32 量化级; 30y 点 0.0512 非旧管线所用)

def load_rfr(date: str, default: float = DEFAULT_RFR) -> float:
    """取 date 当日(或之前最近)的 FRED 连续复利利率。"""
    best = None
    for f in sorted(glob.glob(f"{FRED_DIR}/USD_*.parquet")):
        import re
        m = re.search(r"(2026-\d{2}-\d{2})", os.path.basename(f))
        if not m or m.group(1) > date:
            continue
        try:
            df = pd.read_parquet(f)
        except Exception:
            continue
        if len(df):
            best = float(df.iloc[-1].get("rate_continuous", default))
    return best if best is not None else default


def compute(df: pd.DataFrame, r: float, schema: str) -> pd.DataFrame:
    iv_col = "iv" if schema == "old" else "mark_iv"
    # ── Step 1: IV 解析(优先级 mark > mid > fallback) ──
    if schema == "old":
        mark_iv = pd.to_numeric(df.get("mark_iv"), errors="coerce").fillna(0).values
    else:
        mark_iv = pd.to_numeric(df.get("mark_iv"), errors="coerce").fillna(0).values
    bid_iv = pd.to_numeric(df.get("bid_iv"), errors="coerce").fillna(0).values
    ask_iv = pd.to_numeric(df.get("ask_iv"), errors="coerce").fillna(0).values
    mid_iv = (bid_iv + ask_iv) / 2.0

    iv = np.where(mark_iv > 0, mark_iv, np.where(mid_iv > 0, mid_iv, FALLBACK_IV))
    iv = np.maximum(iv, 0.001)
    iv_source = np.where(mark_iv > 0, "rest_api",
                         np.where(mid_iv > 0, "rest_api", "fallback"))

    # ── Step 2: TTE(存储值精确复现; 缺失时由 expiry 回退计算) ──
    if "time_to_expiry_years" in df.columns and df["time_to_expiry_years"].notna().all():
        tte = df["time_to_expiry_years"].values.astype(np.float64)
    else:
        exp = pd.to_datetime(df["expiry"], format="%d%b%y", errors="coerce")
        tte = ((exp.astype("int64") // 10**6 - df["timestamp"]) /
               (86400 * 1000 * DAYS_PER_YEAR)).values

    # ── Step 3: zombie 过滤 ──
    bid = pd.to_numeric(df.get("bid_price"), errors="coerce").fillna(0).values
    ask = pd.to_numeric(df.get("ask_price"), errors="coerce").fillna(0).values
    S = pd.to_numeric(df["underlying_price"], errors="coerce").fillna(0).values
    K = pd.to_numeric(df["strike"], errors="coerce").fillna(0).values
    mask = ((bid > 0) | (ask > 0)) & (tte > MIN_TTE_YEARS) & \
           (np.abs(K - S) / np.maximum(S, 1.0) < MAX_OTM_PCT)
    d = df[mask].copy()
    S, K, tte, iv, iv_source = S[mask], K[mask], tte[mask], iv[mask], iv_source[mask]
    bid, ask = bid[mask], ask[mask]

    # ── Step 4: BS(向量化, 与旧实现同公式) ──
    T = np.maximum(tte, MIN_T_CLAMP)
    sigma = iv.astype(np.float64) / 100.0
    is_call = (d["option_type"] == "C").values

    sqrt_T = np.sqrt(T)
    d1 = (np.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * sqrt_T)
    d2 = d1 - sigma * sqrt_T
    pdf_d1 = np.exp(-d1 * d1 / 2.0) / np.sqrt(2 * np.pi)
    cdf_d1 = ndtr(d1)
    cdf_d2 = ndtr(d2)

    delta = np.where(is_call, cdf_d1, cdf_d1 - 1.0)
    gamma = pdf_d1 / (S * sigma * sqrt_T)
    vega = S * pdf_d1 * sqrt_T / 100.0
    theta_common = -S * pdf_d1 * sigma / (2.0 * sqrt_T)
    theta = np.where(is_call,
                     theta_common - r * K * np.exp(-r * T) * cdf_d2,
                     theta_common + r * K * np.exp(-r * T) * ndtr(-d2)) / DAYS_PER_YEAR
    rho = np.where(is_call,
                   K * T * np.exp(-r * T) * cdf_d2 / 100.0,
                   -K * T * np.exp(-r * T) * ndtr(-d2) / 100.0)

    out = d.copy()
    out["iv"] = iv
    out["iv_source"] = iv_source
    out["delta"] = delta.astype(np.float32)
    out["gamma"] = gamma.astype(np.float32)
    out["vega"] = vega.astype(np.float32)
    out["theta"] = theta.astype(np.float32)
    out["rho"] = rho.astype(np.float32)
    return out


def run(date: str, symbol: str, schema: str, validate: bool, out: Optional[str], rfr: Optional[float], src_override: Optional[str] = None):
    src = src_override or f"{GREEKS_DIR}/{symbol}_{date}.parquet"
    if not os.path.exists(src):
        print(f"✗ 输入不存在: {src}")
        return
    # 幂等保护(2026-09-26): 输入已含 BS 补列(31 列)则跳过——防滚动窗口重跑/重复补算产生列污染
    import pyarrow.parquet as _pq
    _names = list(_pq.ParquetFile(src).schema_arrow.names)
    if "iv" in _names and "iv_source" in _names:
        print(f"已是 {len(_names)} 列(含 BS 补列), 跳过: {src}")
        return
    df = pd.read_parquet(src)
    r = rfr if rfr is not None else load_rfr(date)
    print(f"输入 {len(df)} 行 × {len(df.columns)} 列, r={r}")
    res = compute(df, r, schema)

    if validate:
        ok = True
        for col in NEW_COLS:
            if col not in df.columns:
                print(f"  {col}: 真值列不存在, 跳过")
                continue
            a = df.loc[res.index, col]
            b = res[col]
            if col == "iv_source":
                match = (a.astype(str) == b.astype(str)).mean() * 100
                print(f"  {col:10s} 一致率={match:6.2f}%")
                continue
            a, b = a.astype(float), b.astype(float)
            d = (a - b).abs()
            # 门槛 = max(0.01, 真值尾幅 0.1%)——float32 存储量化噪声地板按列自适应
            tail = a.abs().quantile(0.999)
            tol = max(0.01, 1e-3 * tail)
            passed = d <= tol
            corr = a.corr(b) if a.nunique() > 1 else float("nan")
            print(f"  {col:10s} max|Δ|={d.max():9.4f}  tol={tol:.4f}  通过率={passed.mean()*100:6.2f}%  corr={corr:.6f}")
            ok = ok and (passed.mean() > 0.999)
        print(f"\n{'✓ 验证通过' if ok else '⚠ 存在超差'}")

    if out:
        os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
        res.to_parquet(out, index=False)
        print(f"已写: {out} ({len(res)} 行 × {len(res.columns)} 列)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--symbol", default="BTC_USDC")
    ap.add_argument("--schema", choices=["old", "new"], default="old")
    ap.add_argument("--validate", action="store_true")
    ap.add_argument("--rfr", type=float, default=None)
    ap.add_argument("--out", default=None)
    ap.add_argument("--src", default=None, help="输入文件覆盖(默认 lake raw 路径)")
    a = ap.parse_args()
    run(a.date, a.symbol, a.schema, a.validate, a.out, a.rfr, a.src)
