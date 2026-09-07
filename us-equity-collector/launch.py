#!/usr/bin/env python3
"""
us-equity-collector — 美股全池日频采集器（yfinance 单源 + 双源池清单，$0 零注册）
（2026-09-05 立项，骨架克隆 panel-collector；可行性探查=quant-system receipts/20260905-us-equity-data-probe.md）

三模式：
  daily     日频防过期：池清单刷新（NASDAQ Trader SymDir + Wikipedia S&P500 双源合并去重）
            → 全池日线增量（yf.download 线程批采）→ earnings_dates 增量
            → info 基本面快照 → news 近端条目 → 按日 parquet 落盘
  backfill  全池全史日K 一次性回补（period=max）+ 全量 fundamentals/earnings
  verify    水位/新鲜度自检（当日文件存在性 + 行数下限 + 池数量核对），JSON 摘要输出
            退出码非 0 = 不健康（可接 cron 告警）

测试参数：daily/verify 均支持 --symbols（显式列表）与 --limit（池截断前 N 只）小规模验证；
  带 --symbols 时跳过池刷新与内嵌 verify（测试模式语义）。

落盘（对齐 nc 的 BINANCE_ohlcv_YYYYMMDD.parquet 每日快照惯例）：
  data/US_EQUITY_{pool,ohlcv,fundamentals,earnings,news}_YYYYMMDD.parquet
  每文件=当日快照（daily ohlcv=近 lookback 窗全池行；backfill=全史单文件逐批 row-group 追加）；
  湖侧入湖按 (symbol, trade_date) 去重 keep=last 合并。重跑幂等（当日文件先读后并去重）。

数据边界（README 详）：日频 only（1m 受 Yahoo 30 天硬顶不做日内）；auto_adjust=True 复权口径；
  ET 交易日历；news 无历史；Yahoo ToS 不授再分发 → 内部研究用。

修复记录：
  2026-09-05  fundamentals 落盘崩溃修复——yfinance get_info() 对无盈利/无数据公司返回字符串
              'Infinity'/'N/A'/'-' 混入数值列（object dtype），pyarrow 写盘拒收（ArrowInvalid，
              backfill 实测崩在 trailingPE）；collect_fundamentals 收尾对数值候选列统一
              to_numeric(coerce)+±inf 显式置 NaN，字符串白名单字段保持原样。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from io import StringIO
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pandas as pd
import requests
import yaml

_SUBDIR = os.path.dirname(os.path.abspath(__file__))
if _SUBDIR not in sys.path:
    sys.path.insert(0, _SUBDIR)

from symbol_translate import from_yahoo_symbol, is_plain_common_symbol, normalize_symbol, to_yahoo_symbol  # noqa: E402

SLOTS = ("pool", "ohlcv", "fundamentals", "earnings", "news")
ET = ZoneInfo("America/New_York")

# info 白名单（config fundamentals.fields）中本就为字符串的字段——fundamentals 收尾清洗时
# 跳过 coerce 保持原样；其余字段一律按数值候选处理（yfinance 版本漂移新增字段默认安全）。
_STRING_INFO_FIELDS = frozenset(
    {"longName", "sector", "industry", "country", "currency", "exchange", "quoteType"})


def _to_naive_dtindex(idx) -> pd.DatetimeIndex:
    """yfinance index → naive DatetimeIndex（download=naive，Ticker.history=tz-aware，宽容二态）。"""
    idx = pd.to_datetime(idx)
    return idx.tz_convert(None) if idx.tz is not None else idx


def _to_naive_series(s: pd.Series) -> pd.Series:
    s = pd.to_datetime(s, errors="coerce")
    try:
        return s.dt.tz_convert(None).dt.normalize()
    except TypeError:  # naive
        return s.dt.normalize()


_LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40}
_log_level = 20  # 由 config global.log_level 覆写（__init__ 中）


def _log(level: str, msg: str):
    if _LEVELS.get(level, 20) >= _log_level:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        print(f"[{ts}][{level}] {msg}", flush=True)


def log_info(msg: str):
    _log("INFO", msg)


def log_warn(msg: str):
    _log("WARNING", msg)


def log_error(msg: str):
    _log("ERROR", msg)


class UsEquityCollector:
    def __init__(self, config_path: str):
        with open(config_path) as f:
            self.config = yaml.safe_load(f)
        self.cfg_dir = os.path.dirname(os.path.abspath(config_path))
        g = self.config.get("global", {})
        self.data_dir = os.path.normpath(os.path.join(self.cfg_dir, g.get("data_dir", "data")))
        os.makedirs(self.data_dir, exist_ok=True)
        self.max_retries = int(g.get("max_retries", 3))
        self.retry_delay = float(g.get("retry_delay_seconds", 5))
        global _log_level
        _log_level = _LEVELS.get(str(g.get("log_level", "INFO")).upper(), 20)

        self.http = requests.Session()
        # 池源（SymDir 裸文本 + Wikipedia）会被 UA 墙误伤，一律带浏览器级 UA（panel 同款教训）
        self.http.headers["User-Agent"] = self.config.get("pool", {}).get(
            "browser_ua",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        )
        self.http_timeout = int(self.config.get("pool", {}).get("http_timeout_sec", 30))

        # yfinance 延迟导入（--help 也不触发网络栈初始化）
        import yfinance as yf
        self.yf = yf

    # ── 路径/日历辅助 ──

    def _today_et(self) -> datetime:
        return datetime.now(ET)

    def _today_str(self) -> str:
        return self._today_et().strftime("%Y%m%d")

    def _slot_path(self, slot: str, day: Optional[str] = None) -> str:
        return os.path.join(self.data_dir, f"US_EQUITY_{slot}_{day or self._today_str()}.parquet")

    def _atomic_write(self, df: pd.DataFrame, path: str):
        tmp = path + ".tmp"
        df.to_parquet(tmp, index=False)
        os.replace(tmp, path)

    # ── 池清单刷新 ──

    def _fetch_symdir(self, url: str) -> pd.DataFrame:
        """NASDAQ Trader SymDir 管道分隔文本 → DataFrame（去文件尾 File Creation Time 行）。"""
        for attempt in range(self.max_retries):
            try:
                r = self.http.get(url, timeout=self.http_timeout)
                r.raise_for_status()
                df = pd.read_csv(StringIO(r.text), sep="|")
                df.columns = [c.strip() for c in df.columns]
                # 末行是 "File Creation Time: ..." 脚注行，符号列必为空——直接丢弃
                df = df.dropna(subset=[df.columns[0]])
                return df
            except Exception as e:
                if attempt == self.max_retries - 1:
                    raise
                log_warn(f"SymDir {url} 第{attempt + 1}次失败({e})，{self.retry_delay}s 后重试")
                time.sleep(self.retry_delay)
        return pd.DataFrame()

    def _fetch_sp500(self) -> List[Tuple[str, str]]:
        """Wikipedia S&P500 成分表 → [(symbol(点号制), security_name)]。"""
        url = self.config["pool"]["sources"]["sp500_wiki"]
        for attempt in range(self.max_retries):
            try:
                r = self.http.get(url, timeout=self.http_timeout)
                r.raise_for_status()
                tables = pd.read_html(StringIO(r.text))
                t = tables[0]
                sym_col = next(c for c in t.columns if str(c).strip() == "Symbol")
                name_col = next((c for c in t.columns if str(c).strip() in ("Security", "Security name")), t.columns[1])
                out = [(normalize_symbol(s), str(n)) for s, n in zip(t[sym_col], t[name_col])]
                return [(s, n) for s, n in out if is_plain_common_symbol(s)]
            except Exception as e:
                if attempt == self.max_retries - 1:
                    log_warn(f"Wikipedia S&P500 拉取失败（池降级为 SymDir 单源）: {e}")
                    return []
                time.sleep(self.retry_delay)
        return []

    def refresh_pool(self) -> pd.DataFrame:
        """SymDir(nasdaqlisted+otherlisted) + Wikipedia S&P500 双源合并 → 池 DataFrame。

        列: symbol(canonical 点号制) / yahoo_symbol / name / exchange / source / is_sp500
        """
        pcfg = self.config["pool"]
        rows: Dict[str, dict] = {}

        nas = self._fetch_symdir(pcfg["sources"]["symdir_nasdaq"])
        # nasdaqlisted: Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares
        for _, r in nas.iterrows():
            sym = normalize_symbol(r.get("Symbol"))
            if not sym or (pcfg.get("filter_test_issue", True) and str(r.get("Test Issue", "N")).strip() == "Y"):
                continue
            if pcfg.get("filter_etf", True) and str(r.get("ETF", "N")).strip() == "Y":
                continue
            if not is_plain_common_symbol(sym):
                continue
            rows[sym] = {"symbol": sym, "name": r.get("Security Name"), "exchange": "NASDAQ", "source": "symdir"}

        oth = self._fetch_symdir(pcfg["sources"]["symdir_other"])
        # otherlisted: ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol
        ex_map = {"A": "NYSEMKT", "N": "NYSE", "P": "NYSEARCA", "Z": "BATS", "V": "IEXG"}
        for _, r in oth.iterrows():
            sym = normalize_symbol(r.get("ACT Symbol"))
            if not sym or (pcfg.get("filter_test_issue", True) and str(r.get("Test Issue", "N")).strip() == "Y"):
                continue
            if pcfg.get("filter_etf", True) and str(r.get("ETF", "N")).strip() == "Y":
                continue
            if not is_plain_common_symbol(sym):
                continue
            ex = ex_map.get(str(r.get("Exchange", "")).strip(), str(r.get("Exchange", "")).strip())
            if sym in rows:
                continue  # 双表重复（罕见）以先到的 nasdaqlisted 为准
            rows[sym] = {"symbol": sym, "name": r.get("Security Name"), "exchange": ex, "source": "symdir"}
        n_symdir = len(rows)

        sp500_syms = {s for s, _ in self._fetch_sp500()}
        for sym in rows:
            rows[sym]["is_sp500"] = sym in sp500_syms
            rows[sym]["source"] = "symdir+sp500" if sym in sp500_syms else "symdir"
            rows[sym]["yahoo_symbol"] = to_yahoo_symbol(sym)
        for s, name in self._fetch_sp500():  # 理论上 sp500 ⊆ symdir；防 wiki 新增未入 SymDir 的漏网
            if s not in rows:
                rows[s] = {"symbol": s, "name": name, "exchange": "?", "source": "sp500",
                           "is_sp500": True, "yahoo_symbol": to_yahoo_symbol(s)}
        n_sp500_in_pool = sum(1 for v in rows.values() if v.get("is_sp500"))

        pool = pd.DataFrame(rows.values())
        pool = pool.sort_values("symbol").reset_index(drop=True)
        log_info(f"池刷新完成: SymDir 净普通股 {n_symdir} + S&P500 成分 {len(sp500_syms)}(入池 {n_sp500_in_pool}) → 合计 {len(pool)} 只")
        if len(pool) < int(pcfg.get("min_pool_symbols", 6000)):
            log_warn(f"池数量 {len(pool)} 低于下限 {pcfg.get('min_pool_symbols')}——SymDir/Wikipedia 疑似变更，人工复核后再采")
        return pool

    def _resolve_universe(self, pool: Optional[pd.DataFrame], symbols: Optional[List[str]],
                          limit: Optional[int]) -> pd.DataFrame:
        """--symbols 显式列表（canonical/yahoo 输入皆宽容）→ 单源池；否则全池（--limit 截断）。"""
        if symbols:
            want = {normalize_symbol(s) for s in symbols}
            # 输入宽容归一：canonical/yahoo 两种写法统一折叠到 canonical（BRK-B 与 BRK.B 同一只）
            want_canon = {from_yahoo_symbol(s) for s in want}
            if pool is not None and not pool.empty:
                sub = pool[pool["symbol"].isin(want_canon)].copy()
            else:  # 测试模式无池：手工构造
                sub = pd.DataFrame([
                    {"symbol": s, "name": None, "exchange": "?", "source": "explicit",
                     "is_sp500": False, "yahoo_symbol": to_yahoo_symbol(s)} for s in sorted(want_canon)
                ])
            missing = want_canon - set(sub["symbol"])
            if missing:
                log_warn(f"--symbols 中 {sorted(missing)} 不在池内（可能被 ETF/普通股过滤规则剔除），仍按显式列表采集")
                extra = pd.DataFrame([
                    {"symbol": s, "name": None, "exchange": "?", "source": "explicit",
                     "is_sp500": False, "yahoo_symbol": to_yahoo_symbol(s)} for s in sorted(missing)
                ])
                sub = pd.concat([sub, extra], ignore_index=True)
            return sub
        if pool is None or pool.empty:
            raise SystemExit("池为空：先跑 daily（--symbols 除外会自动刷池）或检查网络")
        return pool.head(limit) if limit else pool

    # ── OHLCV 批采 ──

    def _download_batch(self, yahoo_syms: List[str], start: Optional[str] = None,
                        period: Optional[str] = None) -> pd.DataFrame:
        """yf.download 批采（线程池+失败退避重试）。返回 group_by='ticker' 原始宽表。"""
        ocfg = self.config["ohlcv"]
        last_err = None
        for attempt in range(self.max_retries):
            try:
                return self.yf.download(
                    tickers=yahoo_syms, start=start, period=period,
                    auto_adjust=bool(ocfg.get("auto_adjust", True)),
                    group_by="ticker", threads=int(ocfg.get("threads", 8)),
                    progress=False,
                )
            except Exception as e:
                last_err = e
                wait = self.retry_delay * (attempt + 1)
                log_warn(f"yf.download 批失败({e})，{wait}s 后重试 {attempt + 1}/{self.max_retries}")
                time.sleep(wait)
        log_error(f"yf.download 批最终失败: {last_err}")
        return pd.DataFrame()

    @staticmethod
    def _frame_one_ticker(raw: pd.DataFrame, yahoo_sym: str) -> pd.DataFrame:
        """单 ticker 宽表 → 规范长表（列名统一小写；schema 稳定优先，只留白名单列）。"""
        if raw is None or raw.empty:
            return pd.DataFrame()
        try:
            sub = raw[yahoo_sym] if isinstance(raw.columns, pd.MultiIndex) else raw
        except KeyError:
            return pd.DataFrame()
        if sub is None or sub.empty:
            return pd.DataFrame()
        sub = sub.copy()
        sub.columns = [str(c).lower() for c in sub.columns]
        if "close" not in sub.columns:  # 空返回（退市/无数据）防护
            return pd.DataFrame()
        sub = sub.dropna(subset=["close"])
        if sub.empty:
            return pd.DataFrame()
        # auto_adjust=True 口径下 download 不返回 dividends/splits 事件列（价格已含分红再投资），
        # 故 v1 schema 纯 OHLCV；事件级分红可后继以 Ticker.dividends 独立槽补（README 限制节）
        out = pd.DataFrame({
            "trade_date": _to_naive_dtindex(sub.index),
            "open": pd.to_numeric(sub.get("open"), errors="coerce"),
            "high": pd.to_numeric(sub.get("high"), errors="coerce"),
            "low": pd.to_numeric(sub.get("low"), errors="coerce"),
            "close": pd.to_numeric(sub.get("close"), errors="coerce"),
            "volume": pd.to_numeric(sub.get("volume"), errors="coerce"),
        })
        return out.dropna(subset=["open", "high", "low", "close"])

    def collect_ohlcv(self, universe: pd.DataFrame, start: Optional[str],
                      period: Optional[str], incremental: bool) -> pd.DataFrame:
        """全池批采 → 规范长表 [symbol, trade_date, ohlcv]。
        incremental=True 时丢弃 ET 当日未收盘行（include_today=false 语义）。"""
        ocfg = self.config["ohlcv"]
        batch_size = int(ocfg.get("batch_size", 50))
        sleep_sec = float(ocfg.get("batch_sleep_sec", 2.0))
        include_today = bool(ocfg.get("include_today", False))
        today = self._today_et().date()

        frames, n_fail = [], 0
        pairs = list(zip(universe["symbol"], universe["yahoo_symbol"]))
        for i in range(0, len(pairs), batch_size):
            chunk = pairs[i:i + batch_size]
            raw = self._download_batch([y for _, y in chunk], start=start, period=period)
            got = 0
            for canon, ys in chunk:
                one = self._frame_one_ticker(raw, ys)
                if one.empty:
                    n_fail += 1
                    continue
                one.insert(0, "symbol", canon)
                frames.append(one)
                got += 1
            log_info(f"ohlcv 批 {i // batch_size + 1}/{(len(pairs) - 1) // batch_size + 1}: {got}/{len(chunk)} 只有数据")
            if i + batch_size < len(pairs):
                time.sleep(sleep_sec)

        if not frames:
            log_error("ohlcv 全池零返回")
            return pd.DataFrame()
        df = pd.concat(frames, ignore_index=True)

        if incremental and not include_today:
            df = df[df["trade_date"].dt.date < today]
        df = df.drop_duplicates(subset=["symbol", "trade_date"], keep="last")
        df = df.sort_values(["symbol", "trade_date"]).reset_index(drop=True)
        if n_fail:
            log_warn(f"ohlcv 汇总: {len(df)} 行, {n_fail} 只零数据（退市/停牌/翻译层漏网，湖侧合并时自然暴露）")
        else:
            log_info(f"ohlcv 汇总: {len(df)} 行")
        return df

    # ── earnings / fundamentals / news（逐只批处理） ──

    def _with_retry(self, fn, label: str):
        for attempt in range(self.max_retries):
            try:
                return fn()
            except Exception as e:
                if attempt == self.max_retries - 1:
                    raise
                time.sleep(self.retry_delay * (attempt + 1))
        raise RuntimeError(f"{label} 重试耗尽")

    def collect_earnings(self, universe: pd.DataFrame) -> pd.DataFrame:
        ecfg = self.config["earnings"]
        limit_periods = int(ecfg.get("limit_periods", 8))
        sleep_sec = float(ecfg.get("per_symbol_sleep_sec", 0.15))
        frames, n_fail = [], 0
        for i, (canon, ys) in enumerate(zip(universe["symbol"], universe["yahoo_symbol"])):
            try:
                edf = self._with_retry(
                    lambda: self.yf.Ticker(ys).get_earnings_dates(limit=limit_periods), f"earnings {ys}")
                if edf is None or edf.empty:
                    n_fail += 1
                    continue
                e = edf.reset_index()
                e.columns = [str(c).strip() for c in e.columns]
                date_col = e.columns[0]
                out = pd.DataFrame({
                    "symbol": canon,
                    "earnings_date": _to_naive_series(e[date_col]),
                    "eps_estimate": pd.to_numeric(e.get("EPS Estimate"), errors="coerce"),
                    "eps_reported": pd.to_numeric(e.get("Reported EPS"), errors="coerce"),
                    "eps_surprise_pct": pd.to_numeric(e.get("Surprise(%)"), errors="coerce"),
                })
                out = out.dropna(subset=["earnings_date"]).drop_duplicates(
                    subset=["symbol", "earnings_date"], keep="first")
                if not out.empty:
                    frames.append(out)
            except Exception as e:
                n_fail += 1
                if i < 5:
                    log_warn(f"earnings {ys} 失败: {e}")
            time.sleep(sleep_sec)
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        log_info(f"earnings 汇总: {len(df)} 行, 失败/无数据 {n_fail} 只")
        return df

    def collect_fundamentals(self, universe: pd.DataFrame) -> pd.DataFrame:
        fcfg = self.config["fundamentals"]
        fields = list(fcfg.get("fields", []))
        sleep_sec = float(fcfg.get("per_symbol_sleep_sec", 0.15))
        rows, n_fail = [], 0
        for i, (canon, ys) in enumerate(zip(universe["symbol"], universe["yahoo_symbol"])):
            try:
                info = self._with_retry(lambda: self.yf.Ticker(ys).get_info(), f"info {ys}")
                if not info:
                    n_fail += 1
                    continue
                row = {"symbol": canon}
                for f in fields:
                    v = info.get(f)
                    row[f] = v if isinstance(v, (int, float, str, bool)) or v is None else str(v)
                rows.append(row)
            except Exception as e:
                n_fail += 1
                if i < 5:
                    log_warn(f"info {ys} 失败: {e}")
            time.sleep(sleep_sec)
        df = pd.DataFrame(rows) if rows else pd.DataFrame()
        if not df.empty:
            # 数值候选列统一清洗（2026-09-05 修复）：'Infinity' 经 to_numeric 解析为 float inf、
            # 'N/A'/'-' coerce 为 NaN；±inf 显式置 NaN 防下游数学污染。字符串白名单字段原样。
            for c in df.columns:
                if c == "symbol" or c in _STRING_INFO_FIELDS:
                    continue
                s = pd.to_numeric(df[c], errors="coerce")
                df[c] = s.replace([float("inf"), float("-inf")], float("nan"))
        log_info(f"fundamentals 汇总: {len(df)} 行, 失败 {n_fail} 只")
        return df

    def collect_news(self, universe: pd.DataFrame) -> pd.DataFrame:
        ncfg = self.config["news"]
        count = int(ncfg.get("count_per_symbol", 5))
        sleep_sec = float(ncfg.get("per_symbol_sleep_sec", 0.15))
        rows, n_fail = [], 0
        for i, (canon, ys) in enumerate(zip(universe["symbol"], universe["yahoo_symbol"])):
            try:
                items = self._with_retry(lambda: self.yf.Ticker(ys).get_news(count=count), f"news {ys}") or []
                for it in items:
                    c = it.get("content", it) if isinstance(it, dict) else {}
                    provider = c.get("provider")
                    rows.append({
                        "symbol": canon,
                        "published_utc": pd.to_datetime(
                            c.get("pubDate") or c.get("providerPublishTime"), errors="coerce", utc=True),
                        "title": c.get("title"),
                        "publisher": (provider.get("displayName") if isinstance(provider, dict) else provider),
                        "link": ((c.get("canonicalUrl") or {}).get("url")
                                 if isinstance(c.get("canonicalUrl"), dict) else c.get("link")),
                    })
            except Exception as e:
                n_fail += 1
                if i < 5:
                    log_warn(f"news {ys} 失败: {e}")
            time.sleep(sleep_sec)
        df = pd.DataFrame(rows) if rows else pd.DataFrame()
        log_info(f"news 汇总: {len(df)} 条, 失败/无新闻 {n_fail} 只")
        return df

    # ── 模式入口 ──

    def run_daily(self, symbols: Optional[List[str]] = None, limit: Optional[int] = None,
                  types: Optional[List[str]] = None) -> int:
        t0 = time.time()
        test_mode = bool(symbols or limit)
        log_info(f"=== DAILY test_mode={test_mode} symbols={symbols or '全池'} limit={limit} types={types or '全'} ===")
        types = types or SLOTS

        pool = None
        if test_mode:
            log_info("测试模式：跳过池刷新")
        elif self.config["pool"].get("refresh_on_daily", True):
            pool = self.refresh_pool()
        else:
            p = self._slot_path("pool")
            if os.path.exists(p):
                pool = pd.read_parquet(p)
                log_info(f"池刷新关：读入当日已有池文件 {p} ({len(pool)} 只)")
            else:
                pool = self.refresh_pool()  # 无存量兑底刷一次
        universe = self._resolve_universe(pool, symbols, limit)

        # ① 池清单落盘（显式 symbols 模式不落 pool 文件——池文件语义=全池快照）
        if pool is not None and "pool" in types:
            self._atomic_write(pool, self._slot_path("pool"))
            log_info(f"pool 落盘: {self._slot_path('pool')} ({len(pool)} 只)")

        # ② 全池日线增量（近 lookback 窗）
        if "ohlcv" in types:
            lookback = int(self.config["ohlcv"].get("daily_lookback_days", 10))
            start = (self._today_et() - timedelta(days=lookback)).strftime("%Y-%m-%d")
            df = self.collect_ohlcv(universe, start=start, period=None, incremental=True)
            if not df.empty:
                path = self._slot_path("ohlcv")
                if os.path.exists(path):  # 重跑幂等：旧当日文件并入去重 keep=last
                    old = pd.read_parquet(path)
                    df = pd.concat([old, df], ignore_index=True).drop_duplicates(
                        subset=["symbol", "trade_date"], keep="last")
                self._atomic_write(df, path)
                log_info(f"ohlcv 落盘: {path} ({len(df)} 行)")

        # ③ earnings_dates 增量
        if "earnings" in types:
            df = self.collect_earnings(universe)
            if not df.empty:
                path = self._slot_path("earnings")
                if os.path.exists(path):
                    old = pd.read_parquet(path)
                    df = pd.concat([old, df], ignore_index=True).drop_duplicates(
                        subset=["symbol", "earnings_date"], keep="last")
                self._atomic_write(df, path)
                log_info(f"earnings 落盘: {path} ({len(df)} 行)")

        # ④ info 基本面快照
        if "fundamentals" in types:
            df = self.collect_fundamentals(universe)
            if not df.empty:
                self._atomic_write(df, self._slot_path("fundamentals"))
                log_info(f"fundamentals 落盘: {self._slot_path('fundamentals')} ({len(df)} 行)")

        # ⑤ news 近端条目
        if "news" in types:
            df = self.collect_news(universe)
            if not df.empty:
                self._atomic_write(df, self._slot_path("news"))
                log_info(f"news 落盘: {self._slot_path('news')} ({len(df)} 条)")

        log_info(f"=== DAILY 完成, 耗时 {time.time() - t0:.0f}s ===")
        if test_mode:
            log_info("测试模式：跳过内嵌 verify（独立跑 verify --symbols 同参可验产物）")
            return 0
        return self.run_verify()

    def run_backfill(self, symbols: Optional[List[str]] = None, limit: Optional[int] = None,
                     types: Optional[List[str]] = None) -> int:
        t0 = time.time()
        log_info(f"=== BACKFILL symbols={symbols or '全池'} limit={limit} types={types or '默认 ohlcv,fundamentals,earnings'} ===")
        if types and "news" in types:
            log_warn("news 无历史档案（Yahoo 不提供），backfill 忽略 news 槽")
            types = [t for t in types if t != "news"]
        types = types or ["ohlcv", "fundamentals", "earnings"]

        pool = None if (symbols or limit) else self.refresh_pool()
        universe = self._resolve_universe(pool, symbols, limit)

        if pool is not None and "pool" in types:
            self._atomic_write(pool, self._slot_path("pool"))

        if "ohlcv" in types:
            # 全史回补：单文件逐批 row-group 追加（内存友好；~7500只×全史≈8500万行不可一次 concat）
            path = self._slot_path("ohlcv")
            tmp = path + ".tmp"
            writer = None
            total = 0
            pairs = list(zip(universe["symbol"], universe["yahoo_symbol"]))
            batch_size = int(self.config["ohlcv"].get("batch_size", 50))
            sleep_sec = float(self.config["ohlcv"].get("batch_sleep_sec", 2.0))
            for i in range(0, len(pairs), batch_size):
                chunk = pairs[i:i + batch_size]
                raw = self._download_batch([y for _, y in chunk], start=None, period="max")
                frames = []
                for canon, ys in chunk:
                    one = self._frame_one_ticker(raw, ys)
                    if not one.empty:
                        one.insert(0, "symbol", canon)
                        frames.append(one)
                if frames:
                    batch_df = pd.concat(frames, ignore_index=True)
                    batch_df = batch_df.drop_duplicates(subset=["symbol", "trade_date"], keep="last")
                    import pyarrow as pa
                    import pyarrow.parquet as pq
                    if writer is None:  # 首批建 writer（schema 锚定自首批，后续批按此 schema 写）
                        writer = pq.ParquetWriter(tmp, pa.Schema.from_pandas(batch_df, preserve_index=False))
                    writer.write_table(pa.Table.from_pandas(batch_df, schema=writer.schema, preserve_index=False))
                    total += len(batch_df)
                log_info(f"backfill 批 {i // batch_size + 1}/{(len(pairs) - 1) // batch_size + 1}: 累计 {total} 行")
                if i + batch_size < len(pairs):
                    time.sleep(sleep_sec)
            if writer is not None:
                writer.close()
                os.replace(tmp, path)
                log_info(f"backfill ohlcv 落盘: {path} ({total} 行全史)")

        if "earnings" in types:
            df = self.collect_earnings(universe)
            if not df.empty:
                self._atomic_write(df, self._slot_path("earnings"))
                log_info(f"backfill earnings 落盘: {self._slot_path('earnings')} ({len(df)} 行)")

        if "fundamentals" in types:
            df = self.collect_fundamentals(universe)
            if not df.empty:
                self._atomic_write(df, self._slot_path("fundamentals"))
                log_info(f"backfill fundamentals 落盘: {self._slot_path('fundamentals')} ({len(df)} 行)")

        log_info(f"=== BACKFILL 完成, 耗时 {time.time() - t0:.0f}s ===")
        return 0

    # ── verify ──

    def run_verify(self, symbols: Optional[List[str]] = None, limit: Optional[int] = None) -> int:
        """水位/新鲜度自检 → JSON 摘要；退出码 0/1（cron 告警接此）。"""
        vcfg = self.config["verify"]
        test_mode = bool(symbols or limit)
        today = self._today_str()
        now = datetime.now(timezone.utc)
        checks = []
        min_rows_key = "symbol_mode_min_rows" if test_mode else None

        for slot in SLOTS:
            if test_mode and slot == "pool":
                continue  # 测试模式无池文件语义
            path = self._slot_path(slot, today)
            check: dict = {"slot": slot, "file": os.path.basename(path), "exists": os.path.exists(path)}
            rows = 0
            if check["exists"]:
                try:
                    rows = len(pd.read_parquet(path))
                except Exception as e:
                    check["read_error"] = str(e)
            check["rows"] = rows
            if min_rows_key:
                floor = int(vcfg.get(min_rows_key, 1))
            else:
                floor = int(vcfg.get(f"min_{slot}_rows", 1))
            check["min_rows"] = floor
            check["rows_ok"] = rows >= floor
            check["status"] = "OK" if (check["exists"] and check["rows_ok"]) else ("MISSING" if not check["exists"] else "THIN")
            checks.append(check)

        pool_check = None
        if not test_mode:
            pool_path = self._slot_path("pool", today)
            n_pool = 0
            if os.path.exists(pool_path):
                try:
                    n_pool = len(pd.read_parquet(pool_path, columns=["symbol"]))
                except Exception:
                    n_pool = 0
            floor = int(self.config["pool"].get("min_pool_symbols", 6000))
            pool_check = {"slot": "pool_count", "symbols": n_pool, "min": floor,
                          "status": "OK" if n_pool >= floor else "THIN"}
            checks.append(pool_check)

        ok = all(c["status"] == "OK" for c in checks)
        summary = {
            "collector": "us-equity-collector",
            "mode": "symbol-test" if test_mode else "full",
            "date_et": f"{today} (ET)",
            "checked_at_utc": now.strftime("%Y-%m-%d %H:%M:%S"),
            "data_dir": self.data_dir,
            "checks": checks,
            "ok": ok,
        }
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        print(f"\n结果: {'✅ 全部通过' if ok else '⚠ 存在 MISSING/THIN（退出码 1）'}")
        return 0 if ok else 1


def _csv_list(v: Optional[str]) -> Optional[List[str]]:
    if not v:
        return None
    return [x.strip() for x in v.split(",") if x.strip()]


def main() -> int:
    ap = argparse.ArgumentParser(description="us-equity-collector 美股全池日频采集器")
    sub = ap.add_subparsers(dest="mode", required=True)

    d = sub.add_parser("daily", help="日频防过期采集（池刷新→ohlcv→earnings→fundamentals→news）")
    d.add_argument("--symbols", help="逗号分隔测试符号（canonical 点号制/yahoo 横线制皆可）：AAPL,MSFT,BRK.B")
    d.add_argument("--limit", type=int, help="池截断前 N 只（测试用）")
    d.add_argument("--types", help="逗号分隔：pool,ohlcv,fundamentals,earnings,news（默认全）")

    b = sub.add_parser("backfill", help="全池全史日K + 全量 fundamentals/earnings 一次性回补")
    b.add_argument("--symbols"); b.add_argument("--limit", type=int)
    b.add_argument("--types", help="逗号分隔：ohlcv,fundamentals,earnings（news 无历史，忽略）")

    v = sub.add_parser("verify", help="自校验（JSON 摘要；退出码=健康）")
    v.add_argument("--symbols"); v.add_argument("--limit", type=int)

    ap.add_argument("--config", default=os.path.join(_SUBDIR, "config.yaml"))
    args = ap.parse_args()
    uc = UsEquityCollector(args.config)

    if args.mode == "daily":
        return uc.run_daily(_csv_list(args.symbols), args.limit, _csv_list(args.types))
    if args.mode == "backfill":
        return uc.run_backfill(_csv_list(args.symbols), args.limit, _csv_list(args.types))
    if args.mode == "verify":
        return uc.run_verify(_csv_list(args.symbols), args.limit)
    return 2


if __name__ == "__main__":
    sys.exit(main())
