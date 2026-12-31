"""
Parquet 写入器

将 NautilusTrader 数据写入 Parquet 格式，支持多时间窗口聚合
"""
from pathlib import Path
from datetime import datetime, timezone
from typing import Optional, Dict, List, Any
import logging
import os
import pickle
import queue
import threading
import time
import math
import fcntl
import pyarrow as pa
import pyarrow.parquet as pq
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

# ── 写入端校验(2026-09-06 立): 违规数据当场拒绝+ERROR 可见, 不让坏数据静默进湖 ──
# 背景: 09-05 d 试验容器曾写入 side=BUY/SELL(主流=BUYER/SELLER)与 trade_id int64 混型,
# T+1 才被 daily_verify 发现。教训: 校验前移到写入时。
TRADE_SIDE_ENUM = {"BUYER", "SELLER"}
_TS_MIN = 1577836800_000  # 2020-01-01 UTC ms
_TS_MAX_pad = 2 * 86400_000  # 允许未来 2 天(时钟偏移裕度)


def validate_trade_record(record: dict) -> tuple:
    """trade 记录写入前校验。返回 (ok, reason)。违规=ERROR 日志可见, 调用方拒写该条。

    2026-12-08 属性测试加固（需求 #5）: 校验器自身对任意输入必须无崩溃且判定确定 —
    ①side 不可 hash 类型(list/dict)时 `not in set` 会 TypeError 先崩 → 先 isinstance(str) 判;
    ②NaN 满足 isinstance(float) 但 NaN<=0 为 False → 会被误放行 → math.isfinite 封死;
    ③bool 是 int 子类, price=True 会被误放行 → 显式排除 bool。"""
    ts = record.get("timestamp")
    if (not isinstance(ts, int) or isinstance(ts, bool)
            or not (_TS_MIN <= ts <= _t.time() * 1000 + _TS_MAX_pad)):
        return False, f"timestamp 非法: {ts!r}"
    side = record.get("side")
    if not isinstance(side, str) or side not in TRADE_SIDE_ENUM:
        return False, f"side 枚举外: {side!r} (允许 {sorted(TRADE_SIDE_ENUM)})"
    tid = record.get("trade_id")
    if not isinstance(tid, str) or not tid:
        return False, f"trade_id 非法: {tid!r} (须非空字符串)"
    for k in ("price", "size"):
        v = record.get(k)
        if (isinstance(v, bool) or not isinstance(v, (int, float))
                or not math.isfinite(v) or v <= 0):
            return False, f"{k} 非法: {v!r} (须 >0 有限数)"
    return True, ""


import time as _t



@dataclass
class WindowConfig:
    """时间窗口配置"""
    name: str
    seconds: int
    buffer_size: int = 1000  # 触发刷新的缓冲区大小


class ParquetWriter:
    """
    Parquet 写入器

    将 NautilusTrader 数据写入分区 Parquet 文件，支持文件大小控制和滚动

    Attributes:
        exchange: 交易所名称
        base_path: 基础路径
        window_sizes: 时间窗口配置
        buffers: 数据缓冲区
        max_file_size: 单文件最大大小（字节，默认10MB）
    """

    # 支持的交易所
    SUPPORTED_EXCHANGES = ("binance", "hyperliquid")

    # 文件大小限制（默认 10MB，确保不超过 Telegram 50MB 限制）
    DEFAULT_MAX_FILE_SIZE = 10 * 1024 * 1024

    # 时间窗口配置（秒）
    WINDOW_CONFIGS = {
        "1s": WindowConfig("1s", 1),
        "1m": WindowConfig("1m", 60),
        "5m": WindowConfig("5m", 300),
        "1h": WindowConfig("1h", 3600),
        "1d": WindowConfig("1d", 86400),
    }

    # 数据类型配置
    DATA_TYPES = {
        "ohlcv": pa.schema([
            ("timestamp", pa.int64()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("volume", pa.float64()),
            ("symbol", pa.string()),
        ]),
        "trades": pa.schema([
            ("timestamp", pa.int64()),
            ("price", pa.float64()),
            ("size", pa.float64()),
            ("side", pa.string()),
            ("trade_id", pa.string()),
            ("symbol", pa.string()),
        ]),
        "l2_book": pa.schema([
            ("timestamp", pa.int64()),
            ("price", pa.float64()),
            ("size", pa.float64()),
            ("side", pa.string()),
            ("level", pa.int32()),
            ("symbol", pa.string()),
        ]),
        # Binance USDT-M 合约 mark price（源自 BinanceFuturesMarkPriceUpdate，时间均为毫秒）
        "mark_price": pa.schema([
            ("timestamp", pa.int64()),
            ("symbol", pa.string()),
            ("mark_price", pa.float64()),
            ("index_price", pa.float64()),
            ("funding_rate", pa.float64()),
            ("next_funding_time", pa.int64()),
        ]),
    }

    def __init__(
        self,
        exchange: str,
        base_path: Optional[Path] = None,
        buffer_size: int = 50000,  # 增大到50000，减少刷新频率
        max_file_size: Optional[int] = None,
    ):
        """
        初始化写入器

        Args:
            exchange: 交易所名称 (binance, hyperliquid)
            base_path: 基础路径，默认为 ~/nautilus_ares/data/parquet
            buffer_size: 缓冲区大小（默认50000，确保文件有足够数据）
            max_file_size: 单文件最大大小（字节），默认为 10MB

        Raises:
            ValueError: 不支持的交易所
        """
        exchange_lower = exchange.lower()
        if exchange_lower not in self.SUPPORTED_EXCHANGES:
            raise ValueError(
                f"Unsupported exchange: {exchange}. "
                f"Supported exchanges: {', '.join(self.SUPPORTED_EXCHANGES)}"
            )

        self.exchange = exchange_lower

        if base_path is None:
            base_path = Path.home() / "nautilus_ares" / "data" / "parquet"

        self.base_path = base_path

        # 时间窗口配置
        self.window_sizes = {
            name: config.seconds
            for name, config in self.WINDOW_CONFIGS.items()
        }

        # 初始化缓冲区
        self.buffers: Dict[str, List[Dict[str, Any]]] = {}
        self._init_buffers()

        # ── 后台落盘基础设施（根修丢棒：actor 线程零 IO）──────────────
        # 换出操作锁：保护「读 buffer 引用→换新空表」的原子性（微秒级临界区）
        self._swap_lock = threading.Lock()
        # 待写队列：元素为 (buffer_key, data_type, window_name, records)
        # r11 2026-09-11 采纳专业采集架构（Logstash 持久队列/市场数据捕获最佳实践，
        # 用户拍板）：短内存队列（快路径）+ 磁盘 spill 溢出区（append-only 可恢复）
        # + 容量水位告警。历史：r9 满即丢废弃（零丢弃拍板）、r10 纯阻塞废弃
        # （actor 阻塞会把背压传导到 Rust 通道/TCP，不可见丢帧风险）。
        # 现语义：主队列满 → spill 落盘（薄顺序写，零丢弃零阻塞），
        # worker 队列空闲期按最旧优先回放——数据一律先落盘后释放内存。
        self._flush_queue: "queue.Queue[tuple]" = queue.Queue(
            maxsize=int(os.getenv("FLUSH_QUEUE_MAX", "24"))
        )
        # spill 区：base_path/spill/，磁盘上限（超出仅 CRITICAL 降频告警不丢弃，
        # 磁盘余量 32G；水位由 memwatch/nightwatch 在触顶前暴露）
        self._spill_dir = self.base_path / "spill"
        self._spill_dir.mkdir(parents=True, exist_ok=True)
        self._spill_max_bytes = int(os.getenv("SPILL_MAX_BYTES", str(4 * 1024**3)))
        self._spill_cap_last_log = 0.0
        # r11 内存可观测：定期记录 RSS/队列深度/spill 水位（nightwatch 抓取告警）
        self._memwatch_stop = threading.Event()
        self._last_memdump = 0.0  # r12 软阈采证冷却
        self._memwatch = threading.Thread(
            target=self._memwatch_loop,
            name=f"memwatch-{self.exchange}",
            daemon=True,
        )
        self._memwatch.start()
        # 单 worker daemon 线程：串行执行 parquet 落盘，避免并发写同一文件
        self._flush_worker = threading.Thread(
            target=self._flush_worker_loop,
            name=f"parquet-flush-{self.exchange}",
            daemon=True,
        )
        self._flush_worker.start()

        # 从环境变量读取缓冲区大小（用于 t3.micro 优化）
        env_buffer_size = os.getenv("BUFFER_SIZE")
        if env_buffer_size:
            try:
                buffer_size = int(env_buffer_size)
                logger.info(f"Using BUFFER_SIZE from environment: {buffer_size}")
            except ValueError:
                logger.warning(f"Invalid BUFFER_SIZE '{env_buffer_size}', using default: {buffer_size}")

        # 缓冲区大小配置
        self._buffer_size = buffer_size

        # 文件大小控制配置
        if max_file_size is None:
            # 从环境变量读取，或使用默认值
            env_max_file_size = os.getenv("MAX_FILE_SIZE")
            if env_max_file_size:
                try:
                    max_file_size = int(env_max_file_size)
                except ValueError:
                    logger.warning(f"Invalid MAX_FILE_SIZE '{env_max_file_size}', using default")
                    max_file_size = self.DEFAULT_MAX_FILE_SIZE
            else:
                max_file_size = self.DEFAULT_MAX_FILE_SIZE

        self._max_file_size = max_file_size

        # 文件序列号跟踪（用于滚动文件命名）
        self._file_sequences: Dict[str, int] = {}

        logger.info(
            f"Initialized ParquetWriter for {exchange}: "
            f"max_file_size={max_file_size / 1024 / 1024:.2f}MB"
        )

        # 创建基础目录
        self.base_path.mkdir(parents=True, exist_ok=True)

    def _init_buffers(self):
        """初始化所有缓冲区"""
        # OHLCV 数据：多个时间窗口
        for window_name in self.WINDOW_CONFIGS.keys():
            self.buffers[f"ohlcv_{window_name}"] = []

        # Trades 数据：1s 和 1m 窗口
        self.buffers["trades_1s"] = []
        self.buffers["trades_1m"] = []

        # L2 Book 数据：1s 和 1m 窗口
        self.buffers["l2_book_1s"] = []
        self.buffers["l2_book_1m"] = []

        # Mark Price 数据（Binance USDT-M 合约）：1s 和 1m 窗口
        self.buffers["mark_price_1s"] = []
        self.buffers["mark_price_1m"] = []

    def append_record(self, buffer_key: str, record: Dict[str, Any]) -> bool:
        """
        线程安全地向活跃 buffer 追加一条记录（actor 线程调用，零 IO）。

        Args:
            buffer_key: 缓冲区键
            record: 数据记录

        Returns:
            是否达到刷新阈值（达到则调用方应触发 _flush_buffer）
        """
        with self._swap_lock:
            buf = self.buffers[buffer_key]
            buf.append(record)
            return len(buf) >= self._buffer_size

    def write_bar(self, bar):
        """
        写入 OHLCV Bar

        Args:
            bar: NautilusTrader Bar 对象
        """
        try:
            # 提取 symbol
            symbol = bar.instrument_id.symbol.value

            # 转换为毫秒时间戳
            timestamp = bar.ts_init

            # 构建数据记录
            record = {
                "timestamp": timestamp,
                "open": float(bar.open),
                "high": float(bar.high),
                "low": float(bar.low),
                "close": float(bar.close),
                "volume": float(bar.volume),
                "symbol": symbol,
            }

            # 写入所有时间窗口
            for window_name in self.WINDOW_CONFIGS.keys():
                buffer_key = f"ohlcv_{window_name}"
                if self.append_record(buffer_key, record):
                    self._flush_buffer(buffer_key, "ohlcv", window_name)

        except (AttributeError, TypeError) as e:
            logger.error(f"Failed to write bar: {e}")
            raise

    def write_trade(self, trade):
        """
        写入 Trade

        Args:
            trade: NautilusTrader TradeTick 对象
        """
        try:
            # 提取 symbol
            symbol = trade.instrument_id.symbol.value

            # 转换时间戳
            timestamp = trade.ts_event

            # 提取 side
            side = trade.side.value

            # 构建数据记录
            record = {
                "timestamp": timestamp,
                "price": float(trade.price),
                "size": float(trade.size),
                "side": side,
                "trade_id": str(trade.id),
                "symbol": symbol,
            }

            # 写入端校验(2026-09-06): 违规记录拒绝写入, ERROR 当场可见
            ok, reason = validate_trade_record(record)
            if not ok:
                logger.error(f"[写入校验] 拒绝 trade 记录: {reason} | {record}")
                return False

            # 写入 1s 和 1m 窗口
            for window_name in ["1s", "1m"]:
                buffer_key = f"trades_{window_name}"
                if self.append_record(buffer_key, record):
                    self._flush_buffer(buffer_key, "trades", window_name)

        except (AttributeError, TypeError) as e:
            logger.error(f"Failed to write trade: {e}")
            raise

    def write_order_book_deltas(self, order_book_deltas, top_n: int = 5):
        """
        写入订单簿增量

        Args:
            order_book_deltas: NautilusTrader OrderBookDeltas 对象
            top_n: 保留 Top-N 档位
        """
        try:
            symbol = order_book_deltas.instrument_id.symbol.value
            timestamp = order_book_deltas.ts_event

            # 处理 bids
            if order_book_deltas.bids:
                top_bids = self._extract_top_levels(order_book_deltas.bids, top_n)
                for idx, level in enumerate(top_bids):
                    record = {
                        "timestamp": timestamp,
                        "price": float(level["price"]),
                        "size": float(level["size"]),
                        "side": "BID",
                        "level": idx + 1,
                        "symbol": symbol,
                    }
                    for window_name in ["1s", "1m"]:
                        self.buffers[f"l2_book_{window_name}"].append(record)

            # 处理 asks
            if order_book_deltas.asks:
                top_asks = self._extract_top_levels(order_book_deltas.asks, top_n)
                for idx, level in enumerate(top_asks):
                    record = {
                        "timestamp": timestamp,
                        "price": float(level["price"]),
                        "size": float(level["size"]),
                        "side": "ASK",
                        "level": idx + 1,
                        "symbol": symbol,
                    }
                    for window_name in ["1s", "1m"]:
                        self.buffers[f"l2_book_{window_name}"].append(record)

            # 检查是否需要刷新
            for window_name in ["1s", "1m"]:
                buffer_key = f"l2_book_{window_name}"
                if len(self.buffers[buffer_key]) >= self._buffer_size:
                    self._flush_buffer(buffer_key, "l2_book", window_name)

        except (AttributeError, TypeError) as e:
            logger.error(f"Failed to write order book deltas: {e}")
            raise

    def write_mark_price(
        self,
        symbol: str,
        mark_price: float,
        index_price: float,
        funding_rate: float,
        next_funding_time: int,
        timestamp: int,
    ):
        """
        写入 Mark Price 更新（Binance USDT-M 合约；时间戳均为毫秒）

        Args:
            symbol: nautilus 原生符号值（如 BTCUSDT-PERP）
            mark_price: 标记价格
            index_price: 指数价格
            funding_rate: 资金费率
            next_funding_time: 下次资金时间（毫秒）
            timestamp: 事件时间（毫秒）
        """
        try:
            record = {
                "timestamp": timestamp,
                "symbol": symbol,
                "mark_price": float(mark_price),
                "index_price": float(index_price),
                "funding_rate": float(funding_rate),
                "next_funding_time": int(next_funding_time),
            }
            for window_name in ["1s", "1m"]:
                buffer_key = f"mark_price_{window_name}"
                if self.append_record(buffer_key, record):
                    self._flush_buffer(buffer_key, "mark_price", window_name)
        except (AttributeError, TypeError) as e:
            logger.error(f"Failed to write mark price: {e}")
            raise

    def _extract_top_levels(self, levels, n: int) -> List[Dict[str, Any]]:
        """
        提取 Top-N 档位

        Args:
            levels: NautilusTrader OrderBookLevel 列表
            n: 提取档位数

        Returns:
            Top-N 档位列表
        """
        try:
            top_levels = []
            for i, level in enumerate(levels):
                if i >= n:
                    break
                top_levels.append({
                    "price": float(level.price),
                    "size": float(level.size),
                })
            return top_levels
        except (AttributeError, TypeError) as e:
            logger.error(f"Failed to extract top levels: {e}")
            raise

    def _add_partition_columns(
        self,
        table: pa.Table,
        data_type: str
    ) -> pa.Table:
        """
        添加分区列

        Args:
            table: PyArrow Table
            data_type: 数据类型 (ohlcv, trades, l2_book)

        Returns:
            添加分区列后的 Table
        """
        timestamps = table.column("timestamp").to_pylist()

        years = []
        months = []
        days = []

        for ts in timestamps:
            # 转换为 datetime
            if ts >= 1_000_000_000_000:  # 毫秒时间戳
                dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
            else:  # 秒时间戳
                dt = datetime.fromtimestamp(ts, tz=timezone.utc)

            years.append(dt.year)
            months.append(f"{dt.month:02d}")
            days.append(f"{dt.day:02d}")

        # 添加分区列
        table = table.add_column(
            table.num_columns,
            "year",
            pa.array(years, type=pa.int32())
        )
        table = table.add_column(
            table.num_columns,
            "month",
            pa.array(months, type=pa.string())
        )
        table = table.add_column(
            table.num_columns,
            "day",
            pa.array(days, type=pa.string())
        )

        return table

    def _get_output_file_path(
        self,
        data_type: str,
        window_name: str,
        records: list,
    ) -> Path:
        """
        获取输出文件路径（基于数据时间范围命名）

        文件名格式（兼容 data-sync skill）：
        - trades:  {EXCHANGE}_trades_raw_{start}_{end}.parquet
        - ohlcv:   {EXCHANGE}_ohlcv_{window}_{start}_{end}.parquet
        - l2_book: {EXCHANGE}_l2_book_raw_{start}_{end}.parquet

        Args:
            data_type: 数据类型 (ohlcv, trades, l2_book)
            window_name: 时间窗口名称 (1m, 1s 等)
            records: 数据记录列表（用于提取时间范围）

        Returns:
            输出文件路径
        """
        # 提取时间范围
        timestamps = [r["timestamp"] for r in records]
        min_ts = min(timestamps)
        max_ts = max(timestamps)

        # 毫秒时间戳 → UTC datetime 字符串
        start_dt = datetime.fromtimestamp(min_ts / 1000, tz=timezone.utc)
        end_dt = datetime.fromtimestamp(max_ts / 1000, tz=timezone.utc)
        start_str = start_dt.strftime("%Y%m%d-%H%M")
        end_str = end_dt.strftime("%Y%m%d-%H%M")

        # 构建目录: base_path/data_type/
        output_dir = self.base_path / data_type
        output_dir.mkdir(parents=True, exist_ok=True)

        # 构建文件名
        exchange_upper = self.exchange.upper()
        if data_type == "ohlcv":
            filename = f"{exchange_upper}_ohlcv_{window_name}_{start_str}_{end_str}.parquet"
        elif data_type == "trades":
            filename = f"{exchange_upper}_trades_raw_{start_str}_{end_str}.parquet"
        elif data_type == "l2_book":
            filename = f"{exchange_upper}_l2_book_raw_{start_str}_{end_str}.parquet"
        elif data_type == "mark_price":
            filename = f"{exchange_upper}_mark_price_raw_{start_str}_{end_str}.parquet"
        else:
            filename = f"{exchange_upper}_{data_type}_{start_str}_{end_str}.parquet"

        return output_dir / filename

    def _flush_buffer(self, buffer_key: str, data_type: str, window_name: str):
        """
        刷新缓冲区（兼容入口，语义变更：非阻塞「换出+入队」）。

        原实现（1.230 采集器丢棒根因）：在调用线程内联同步执行 parquet 落盘，
        50k 行大写阻塞 actor 消息泵导致丢棒。现改为：
          1. 原子换出待写缓冲（self.buffers[key]=[] 换新引用，O(1)）
          2. (buffer_key, data_type, window_name, records) 入后台队列
        实际落盘由后台 daemon 线程串行执行（见 _flush_worker_loop）。

        供两类调用方使用（签名不变）：
          - write_* 内部阈值触发（actor 线程）
          - collector 主循环直调（production_collector_disk.py 周期 flush）

        Args:
            buffer_key: 缓冲区键
            data_type: 数据类型
            window_name: 时间窗口名称
        """
        with self._swap_lock:
            records = self.buffers.get(buffer_key)
            if not records:
                return
            self.buffers[buffer_key] = []

        # r11：主队列满 → spill 落盘（备用队列，零丢弃零阻塞）；未满正常入队
        item = (buffer_key, data_type, window_name, records)
        try:
            self._flush_queue.put_nowait(item)
        except queue.Full:
            self._spill_batch(item)

    def _spill_batch(self, item: tuple):
        """r11: 主队列满时的溢出路径——批 pickle 落盘（备用队列），worker 空闲期回放。

        零丢弃零长阻塞：单批顺序写 ~25MB（页缓存吸收），tmp+rename 原子可见。
        容量超限仅 CRITICAL 降频告警不丢弃（用户拍板零丢弃；磁盘 32G 冗余）。
        """
        buffer_key, data_type, window_name, records = item
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%f")
        final = self._spill_dir / f"{self.exchange}_{buffer_key}_{ts}.spill"
        tmp = final.with_suffix(".tmp")
        with open(tmp, "wb") as f:
            pickle.dump(item, f, protocol=4)
        os.replace(tmp, final)
        spill_bytes = self._spill_total_bytes()
        if spill_bytes > self._spill_max_bytes and (
            time.time() - self._spill_cap_last_log > 600
        ):
            self._spill_cap_last_log = time.time()
            logger.critical(
                f"[spill] 超容量上限: {spill_bytes / 1e9:.2f}GB > "
                f"{self._spill_max_bytes / 1e9:.1f}GB（继续落盘不丢弃；"
                f"IO 竞争病理化，排查 merge 窗/磁盘健康）"
            )
        logger.warning(
            f"[spill] 主队列满: {len(records)} 行溢出落盘 "
            f"({final.name}, spill_total={spill_bytes / 1e6:.0f}MB)"
        )

    def _spill_total_bytes(self) -> int:
        return sum(
            f.stat().st_size for f in self._spill_dir.glob("*.spill")
        )

    def _spill_pop_oldest(self):
        """取最旧 spill 批（pickle 载入）；损坏件隔离 .failed 不堵循环。None=无欠账。"""
        files = sorted(self._spill_dir.glob("*.spill"))
        if not files:
            return None
        sp = files[0]
        try:
            with open(sp, "rb") as f:
                payload = pickle.load(f)
            return sp, payload
        except Exception as e:
            failed = sp.with_suffix(".spill.failed")
            sp.rename(failed)
            logger.critical(
                f"[spill] 损坏件隔离 {failed.name}（不重试不堵回放）: {e}"
            )
            return None

    def _release_allocator(self):
        """r9 棘轮对治：归还 pyarrow(jemalloc) 脏页。r12: 兼 glibc malloc_trim。"""
        try:
            pa.default_memory_pool().release_unused()
        except Exception:
            pass
        try:
            import ctypes
            ctypes.CDLL("libc.so.6").malloc_trim(0)  # r12: 高吞吐 arena 水位归还(09-16 OOM: RSS 5.16G kill)
        except Exception:
            pass

    def _flush_worker_loop(self):
        """
        后台落盘 worker：优先消费主队列；队列空闲期按最旧优先回放 spill 欠账。

        - 单 worker 串行：避免并发写同一窗口文件（同名 concat 合并语义依赖串行）
        - 异常不死线程：try/except + log，task_done 在 finally 中保证队列计数正确
        - get(timeout=2) 轮询化：空闲期获得回放 spill 的时机（含崩溃重启恢复）
        """
        while True:
            item = None
            try:
                item = self._flush_queue.get(timeout=2)
            except queue.Empty:
                pass
            if item is not None:
                buffer_key, data_type, window_name, records = item
                try:
                    self._write_records(data_type, window_name, records)
                except Exception as e:
                    logger.error(
                        f"Background flush failed for {buffer_key} "
                        f"({len(records)} records dropped): {e}",
                        exc_info=True,
                    )
                finally:
                    # r9 棘轮对治：先归还再 task_done，保证 join 语义可测
                    self._release_allocator()
                    self._flush_queue.task_done()
            # 队列空闲期回放 spill 欠账（新到队列任务优先，每件让位复核）
            while (
                self._flush_queue.unfinished_tasks == 0
                and self._flush_queue.qsize() == 0
            ):
                got = self._spill_pop_oldest()
                if got is None:
                    break
                sp_path, payload = got
                try:
                    self._write_records(payload[1], payload[2], payload[3])
                    sp_path.unlink()
                except Exception as e:
                    failed = sp_path.with_suffix(".spill.failed")
                    sp_path.rename(failed)
                    logger.critical(
                        f"[spill] 回放失败，已隔离 {failed.name}（不重试毒批）: {e}",
                        exc_info=True,
                    )
                self._release_allocator()

    def _memwatch_loop(self):
        """r9 2026-09-11: 内存可观测——每 10min 记录 RSS/队列深度/丢弃计数。

        产物供 VPS nightwatch 抓取做阈值告警（RSS>4.5G 预警）。
        """
        interval = float(os.getenv("MEMWATCH_INTERVAL_SEC", "600"))
        while not self._memwatch_stop.wait(interval):
            try:
                rss_kb = 0
                with open("/proc/self/status") as f:
                    for line in f:
                        if line.startswith("VmRSS:"):
                            rss_kb = int(line.split()[1])
                            break
                buf_str = ", ".join(
                    f"{k}:{len(v)}" for k, v in self.buffers.items()
                )
                spill_n = len(list(self._spill_dir.glob("*.spill")))
                spill_mb = self._spill_total_bytes() / 1e6
                try:
                    pool = pa.default_memory_pool()
                    pa_mb = f"{pool.bytes_allocated/1e6:.0f}/{pool.max_memory/1e6:.0f}MB"
                except Exception:
                    pa_mb = "?"
                logger.info(
                    f"[memwatch] rss_mb={rss_kb / 1024:.0f} "
                    f"pa_pool={pa_mb} "
                    f"queue={self._flush_queue.qsize()} "
                    f"spill={spill_n}f/{spill_mb:.0f}MB "
                    f"buffers=[{buf_str}]"
                )
                self._release_allocator()  # r12: 每轮主动归还(pa+glibc trim)
                soft = float(os.getenv("MEMWATCH_SOFT_MB", "3800"))
                now = time.time()
                if rss_kb / 1024 >= soft and now - self._last_memdump >= 1800:
                    self._last_memdump = now
                    self._dump_memory_evidence(rss_kb)
            except Exception:
                pass  # 可观测失败不影响采集主链路

    def _dump_memory_evidence(self, rss_kb: int):
        """r12 2026-09-16: 软阈内存解剖——09-16 OOM(吞吐峰 3080万行/时→RSS 5.16G kill)
        时 writers 结构全健康(queue=0/spill=0/buffers有界)、pa 归还每批已做仍涨，
        去向未定(pymalloc arena/glibc/Rust)。本钩子在软阈时一次性留证，防第三次盲打。
        冷却 30min；tracemalloc 动态启停(采样 60s,无常开开销)。"""
        import io
        logger.warning(f"[memdump] 触发 rss={rss_kb/1024:.0f}MB — 采证开始")
        try:
            with open("/proc/self/smaps_rollup") as f:
                keep = [l for l in f if l.split(":")[0] in
                        ("Rss", "Pss_Anon", "Anonymous", "Private_Clean", "Private_Dirty",
                         "Shared_Clean", "Shared_Dirty", "AnonHugePages", "Swap")]
            for l in keep:
                logger.warning(f"[memdump] smaps {l.strip()}")
        except Exception as e:
            logger.warning(f"[memdump] smaps 失败: {e}")
        try:
            import gc, tracemalloc
            gc.collect()
            logger.warning(f"[memdump] gc objects={len(gc.get_objects())} (collect 后)")
            tracemalloc.start(10)
            time.sleep(60)
            snap = tracemalloc.take_snapshot()
            tracemalloc.stop()
            for st in snap.statistics("lineno")[:20]:
                logger.warning(f"[memdump] tmalloc {st}")
        except Exception as e:
            logger.warning(f"[memdump] tracemalloc 失败: {e}")

    def _write_records(self, data_type: str, window_name: str, records: list):
        """
        落盘体（仅后台 worker 调用；语义与原 _flush_buffer 的磁盘部分完全一致）。

        文件名基于数据时间范围，直接写入 flat 目录结构。
        如果目标文件已存在（相同时间范围），追加合并（重叠交接期两容器同名文件收敛）。

        Args:
            data_type: 数据类型
            window_name: 时间窗口名称
            records: 待写记录列表
        """
        # 创建 Arrow Table（使用严格 schema 校验）
        table = pa.Table.from_pylist(
            records,
            schema=self.DATA_TYPES[data_type],
        )

        # 获取输出文件路径
        output_file = self._get_output_file_path(
            data_type, window_name, records,
        )

        # r3 2026-09-04：跨进程文件锁（fcntl）——重叠交接期新旧两容器会写同名窗口文件，
        # read-concat-write 序列必须串行化，否则丢失更新/撕裂。锁文件伴生 *.lock。
        lock_path = str(output_file) + ".lock"
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)

            # 追加到已有文件（相同时间范围）
            if output_file.exists():
                try:
                    existing_table = pq.read_table(output_file)
                    table = pa.concat_tables([existing_table, table])
                except Exception as e:
                    logger.warning(f"Failed to read existing file {output_file}: {e}")

            tmp_path = str(output_file) + ".tmp"
            pq.write_table(table, tmp_path, compression="snappy")
            os.replace(tmp_path, output_file)
        finally:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)

        logger.info(
            f"Flushed {len(records)} records to {output_file.name}"
        )

    def flush_all(self, timeout: float = 45.0):
        """
        刷新所有缓冲区（善后停机语义）。

        1. 全部活跃 buffer 换出入队（非阻塞）
        2. 等待后台队列清空（默认 45s 超时保护：超时强返 + warning，
           避免停机时无限等待阻塞 docker stop）
        """
        for buffer_key in list(self.buffers.keys()):
            # 从 buffer_key 提取数据类型和窗口名称
            if buffer_key.startswith("mark_price_"):
                data_type = "mark_price"
                window_name = buffer_key[len("mark_price_"):]
            else:
                parts = buffer_key.split("_")
                if parts[0] == "ohlcv":
                    data_type = "ohlcv"
                    window_name = parts[1]
                elif parts[0] == "trades":
                    data_type = "trades"
                    window_name = parts[1]
                elif parts[0] == "l2":
                    data_type = "l2_book"
                    window_name = parts[2]
                else:
                    continue

            self._flush_buffer(buffer_key, data_type, window_name)

        # 等待队列清空（轮询 unfinished_tasks，带超时）
        deadline = time.monotonic() + timeout
        while True:
            with self._flush_queue.all_tasks_done:
                if self._flush_queue.unfinished_tasks == 0:
                    return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                logger.warning(
                    f"flush_all timeout after {timeout}s: "
                    f"{self._flush_queue.unfinished_tasks} flush task(s) still pending"
                )
                return
            time.sleep(min(0.05, remaining))

    def get_statistics(self) -> Dict[str, Any]:
        """
        获取写入统计信息

        Returns:
            统计信息字典
        """
        total_records = sum(len(buffer) for buffer in self.buffers.values())

        # 统计文件数量和总大小
        file_count = 0
        total_size = 0
        for data_type in ["ohlcv", "trades", "l2_book", "mark_price"]:
            data_type_path = self.base_path / data_type
            if data_type_path.exists():
                for parquet_file in data_type_path.rglob("*.parquet"):
                    file_count += 1
                    total_size += parquet_file.stat().st_size

        return {
            "exchange": self.exchange,
            "base_path": str(self.base_path),
            "total_buffered_records": total_records,
            "total_files": file_count,
            "total_size_bytes": total_size,
            "total_size_mb": total_size / 1024 / 1024,
            "max_file_size_mb": self._max_file_size / 1024 / 1024,
            "flush_queue_depth": self._flush_queue.qsize(),
            "spill_files": len(list(self._spill_dir.glob("*.spill"))),
            "spill_bytes": self._spill_total_bytes(),
            "buffers": {
                key: len(records)
                for key, records in self.buffers.items()
            }
        }
