import os
import fcntl
import glob as _glob
import pandas as pd
from typing import List, Optional
from models import OHLCV
from utils import get_logger


logger = get_logger("ParquetStore")


class ParquetStore:
    # Windows/macOS 文件系统大小写不敏感: "1M" 与 "1m" 会指向同一文件,
    # 月线在文件名中使用独立后缀规避冲突
    _FILENAME_TIMEFRAME_MAP = {"1M": "1mon"}

    # ── 日分片(2026-09-06 用户拍板: 文件每日独立, 不再全史单文件无限追加) ──
    # 仅日内档日分片(日档 = 当日全部 bar, 独立文件); 1d/1w/1mon 等粗粒度档每日仅增
    # 1~数行, 保持全史单文件(拆成"一日一 bar"文件是病态)。funding/oi/sentiment/
    # mark_price 等非 OHLCV 槽同样保持单文件。读取端恒并集(legacy+日档)去重。
    DAY_SHARDED_TFS = {"1m", "5m", "15m", "30m", "1h", "4h"}

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)

    def _suffix(self, timeframe: str) -> str:
        return self._FILENAME_TIMEFRAME_MAP.get(timeframe, timeframe)

    def _sym_dir(self, exchange: str, symbol: str) -> str:
        # v3 嵌套布局(2026-09-06): {data}/{exchange}/{SYM}/{slot}[_{YYYYMMDD}].parquet
        # 单目录文件数从 ~18万 降至 每符号每槽 ≤~2400
        return os.path.join(self.data_dir, exchange, symbol)

    def _get_file_path(self, exchange: str, symbol: str, timeframe: str) -> str:
        """全史 legacy 文件路径(冻结; 仍被读取端合并, 但 save 不再写入)。"""
        return os.path.join(self._sym_dir(exchange, symbol), f"{self._suffix(timeframe)}.parquet")

    def _day_files(self, exchange: str, symbol: str, timeframe: str) -> List[str]:
        sfx = self._suffix(timeframe)
        return sorted(_glob.glob(os.path.join(self._sym_dir(exchange, symbol), f"{sfx}_????????.parquet")))

    def _iter_files(self, exchange: str, symbol: str, timeframe: str) -> List[str]:
        """读取顺序: legacy(旧) 在前, 日档(新) 在后。"""
        files = self._day_files(exchange, symbol, timeframe)
        legacy = self._get_file_path(exchange, symbol, timeframe)
        if os.path.exists(legacy):
            files.insert(0, legacy)
        return files

    def _is_sharded(self, timeframe: str) -> bool:
        return self._FILENAME_TIMEFRAME_MAP.get(timeframe, timeframe) in self.DAY_SHARDED_TFS

    def save(self, exchange: str, symbol: str, timeframe: str, records: List[OHLCV]) -> int:
        if not records:
            return 0
        df_new = pd.DataFrame([r.to_dict() for r in records])
        if not self._is_sharded(timeframe):
            added = self._save_single(os.path.join(self._sym_dir(exchange, symbol), f"{self._suffix(timeframe)}.parquet"), df_new)
            logger.info(f"[{exchange}] {symbol}: 写入 {len(df_new)} 条，去重后新增 {added} 条")
            return added
        added = 0
        df_new = df_new.copy()
        df_new["_day"] = pd.to_datetime(df_new["timestamp"], unit="ms", utc=True).dt.strftime("%Y%m%d")
        for day, g in df_new.groupby("_day"):
            p = os.path.join(self._sym_dir(exchange, symbol), f"{self._suffix(timeframe)}_{day}.parquet")
            added += self._save_single(p, g.drop(columns="_day"))
        logger.info(f"[{exchange}] {symbol}: 写入 {len(df_new)} 条(日档)，去重后新增 {added} 条")
        return added

    def _save_single(self, file_path: str, df_new: pd.DataFrame) -> int:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        # 写入端 ts 范围守卫(2026-09-06): 单位/时钟错误数据当场拒绝
        if "timestamp" in df_new.columns and len(df_new):
            import time as _t
            ts = df_new["timestamp"]
            lo, hi = 1577836800_000, (_t.time() + 2 * 86400) * 1000
            bad = (ts < lo) | (ts > hi)
            if bad.any():
                logger.error(f"[schema-guard] {file_path}: 拒绝 {int(bad.sum())} 条 ts 越界记录 "
                             f"(样本 {int(ts[bad].min())}~{int(ts[bad].max())})")
                df_new = df_new[~bad]
                if df_new.empty:
                    return 0
        # 进程间文件锁(fcntl): 读-合并-写串行化 + keep='last' 收敛(无缝部署期双写安全)
        lock_path = file_path + ".lock"
        lock_fd = None
        try:
            try:
                lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR)
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
            except (AttributeError, ImportError):
                lock_fd = None
            if os.path.exists(file_path):
                df_existing = pd.read_parquet(file_path)
                combined = pd.concat([df_existing, df_new], ignore_index=True)
                combined.drop_duplicates(subset=["timestamp", "exchange", "symbol"], keep="last", inplace=True)
                combined.sort_values("timestamp", inplace=True)
                combined.reset_index(drop=True, inplace=True)
                added = len(combined) - len(df_existing)
            else:
                combined = df_new.copy()
                combined.sort_values("timestamp", inplace=True)
                combined.reset_index(drop=True, inplace=True)
                added = len(combined)
            tmp_path = file_path + ".tmp"
            combined.to_parquet(tmp_path, index=False)
            os.replace(tmp_path, file_path)
        finally:
            if lock_fd is not None:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)
        return added

    def get_last_timestamp(self, exchange: str, symbol: str, timeframe: str) -> Optional[int]:
        # 日档按名排序即时间序: 最新日档的 max 即全局 max(日档数据 ≥ DAY_SHARD_FROM > legacy)
        day_files = self._day_files(exchange, symbol, timeframe)
        if day_files:
            df = pd.read_parquet(day_files[-1], columns=["timestamp"])
            if not df.empty:
                return int(df["timestamp"].max())
        legacy = self._get_file_path(exchange, symbol, timeframe)
        if not os.path.exists(legacy):
            return None
        df = pd.read_parquet(legacy, columns=["timestamp"])
        if df.empty:
            return None
        return int(df["timestamp"].max())

    def get_first_timestamp(self, exchange: str, symbol: str, timeframe: str) -> Optional[int]:
        files = self._iter_files(exchange, symbol, timeframe)
        if not files:
            return None
        vals = []
        for f in files:
            df = pd.read_parquet(f, columns=["timestamp"])
            if not df.empty:
                vals.append(int(df["timestamp"].min()))
        return min(vals) if vals else None

    def get_timestamps(self, exchange: str, symbol: str, timeframe: str) -> List[int]:
        """返回全部时间戳(升序), 用于内部空洞检测。"""
        ts = []
        for f in self._iter_files(exchange, symbol, timeframe):
            df = pd.read_parquet(f, columns=["timestamp"])
            ts.extend(int(x) for x in df["timestamp"].tolist())
        return sorted(set(ts))

    def load_all(self, exchange: str, symbol: str, timeframe: str) -> List[OHLCV]:
        from models.ohlcv import OHLCV as OHLCVModel
        df = self.load_df(exchange, symbol, timeframe)
        return [OHLCVModel.from_dict(row) for row in df.to_dict("records")]

    def load_df(self, exchange: str, symbol: str, timeframe: str, columns: Optional[List[str]] = None) -> pd.DataFrame:
        """legacy + 全部日档合并去重(按 timestamp), 升序。供重采样/覆盖集等内部读取。"""
        files = self._iter_files(exchange, symbol, timeframe)
        if not files:
            return pd.DataFrame()
        dfs = [pd.read_parquet(f, columns=columns) for f in files]
        df = pd.concat(dfs, ignore_index=True)
        if "timestamp" in df.columns:
            df = df.drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp")
        return df.reset_index(drop=True)

    def get_stats(self, exchange: str, symbol: str, timeframe: str) -> dict:
        files = self._iter_files(exchange, symbol, timeframe)
        if not files:
            return {"exists": False, "count": 0}
        n, lo, hi = 0, None, None
        for f in files:
            df = pd.read_parquet(f, columns=["timestamp"])
            if df.empty:
                continue
            n += len(df)
            lo = int(df["timestamp"].min()) if lo is None else min(lo, int(df["timestamp"].min()))
            hi = int(df["timestamp"].max()) if hi is None else max(hi, int(df["timestamp"].max()))
        return {"exists": True, "count": n, "start_time": lo, "end_time": hi}
