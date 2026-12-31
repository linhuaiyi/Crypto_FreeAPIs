#!/usr/bin/env python3
"""
生产环境数据采集服务（落盘版 disk edition）

Telegram 通道已退役（2026-08-20）：数据只落盘 /app/data/production/<exch>/<type>/，
按日合并归档由独立脚本 merge_daily.py（cron）完成，湖侧 lake_pull 定期拉取归档。

架构：每个交易所独立容器（避免 NautilusTrader 多 DataClient 互斥）。
     本文件 = 原版去掉 Telegram 发送链路的最小改动版。
"""
import signal
import logging
import os
import sys
from pathlib import Path
import threading
import time
from datetime import datetime, timezone
from typing import Dict, List

# 添加项目路径
sys.path.insert(0, str(Path(__file__).parent.parent))

# 加载环境变量
from dotenv import load_dotenv
load_dotenv()

from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.config import LoggingConfig
from nautilus_trader.config import TradingNodeConfig
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import CustomData
from nautilus_trader.model.data import DataType
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.enums import BookType
from nautilus_trader.test_kit.strategies.tester_data import DataTester
from nautilus_trader.test_kit.strategies.tester_data import DataTesterConfig

from ares.data.writers import ParquetWriter

# Binance USDT-M mark price 自定义数据类型（不可用时 mark price 采集降级关闭）
try:
    from nautilus_trader.adapters.binance.futures.types import \
        BinanceFuturesMarkPriceUpdate as _BinanceFuturesMarkPriceUpdate
except Exception:  # pragma: no cover - 仅当适配器结构变化时触发
    _BinanceFuturesMarkPriceUpdate = None

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
)
logger = logging.getLogger(__name__)

# r2 2026-09-04：确定性优雅退出双保险——
# ① 停止文件：nautilus Rust 运行时会抢注进程级 C 信号处理器（实测 SIGTERM 定向主线程也被吞），
#    部署脚本 touch 本文件 → 主循环 ≤30s 检测到 → 完整 stop() 善后（flush_all+dispose）；
# ② 主循环每轮重注册信号处理器夺回（若 Rust 未再抢则 docker stop 信号也能走通）。
_STOP_FILE = os.getenv("STOP_FILE", "/tmp/nc_collector.stop")
_sig_handler_ref = None  # 由 __main__ 块赋值为 signal_handler；非直跑场景保持 None（重注册自动降级）


# ─── Exchange-specific Actor subclasses ──────────────────────────
# NautilusTrader 基于**类名**生成 Actor ID，所以每个角色需要独立子类。

class BinanceDataActor(DataTester):
    """Binance 数据采集 Actor（基类）"""
    pass


class HyperliquidDataActor(DataTester):
    """Hyperliquid 数据采集 Actor（基类）"""
    pass


# ─── 共享的数据处理 mixin ────────────────────────────────────────

class ProductionDataActorMixin:
    """
    数据处理混入类 — Actor 数据回调的共用逻辑。
    子类需设置 self.writer 和 self.exchange_name。

    snapshot_mode (2026-12-31 B-lite, ares SPOOL_INCIDENT_20261218.md): True 时
    on_order_book_deltas 走「partial-depth 快照 → 节流 → top-N」路径（level=真实盘口档位），
    配合 Actor.on_start 以 depth=N 订阅 Binance 服务端 partial 流。默认 False = 原逐笔 deltas
    行为（hyperliquid 不变）。动机: 原 binance l2_book 全深度逐笔 5 symbol 1.85GB/天 = VPS
    缓冲区 89%, 零消费方, 是 12-18~24 数据丢失的放大器。
    """
    writer: ParquetWriter
    exchange_name: str
    _stats: dict
    _start_time: float
    log: logging.Logger

    snapshot_mode: bool = False
    book_depth: int = 20
    book_interval_s: float = 1.0

    def _init_stats(self):
        self._last_book_write: dict = {}
        self._stats = {
            "total_trades": 0,
            "total_bars": 0,
            "total_quotes": 0,
            "total_order_book_updates": 0,
            "total_mark_price_updates": 0,
        }
        self._start_time = time.time()
        logger.info(f"[{self.exchange_name}] Buffer size: {self.writer._buffer_size}")

    def on_trade_tick(self, tick):
        try:
            symbol = tick.instrument_id.symbol.value
            timestamp_ms = tick.ts_event // 1_000_000

            # TradeTick 用 aggressor_side（BUYER/SELLER）
            # NautilusTrader Cython 枚举用 .name 获取字符串，str() 返回整数
            try:
                side = tick.aggressor_side.name
            except AttributeError:
                side = str(tick.aggressor_side)
            trade_id = str(tick.trade_id) if hasattr(tick, 'trade_id') else ""

            record = {
                "timestamp": timestamp_ms,
                "price": float(tick.price),
                "size": float(tick.size),
                "side": side,
                "trade_id": trade_id,
                "symbol": symbol,
            }

            buffer_key = "trades_1m"
            if self.writer.append_record(buffer_key, record):
                self.writer._flush_buffer(buffer_key, "trades", "1m")

            self._stats["total_trades"] += 1

        except Exception as e:
            self.log.error(f"[{self.exchange_name}] 处理 trade tick 失败: {e}")

    def on_bar(self, bar):
        try:
            if hasattr(bar, 'bar_type'):
                symbol = bar.bar_type.instrument_id.symbol.value
            else:
                return

            timestamp_ms = bar.ts_event // 1_000_000

            record = {
                "timestamp": timestamp_ms,
                "open": float(bar.open),
                "high": float(bar.high),
                "low": float(bar.low),
                "close": float(bar.close),
                "volume": float(bar.volume),
                "symbol": symbol,
            }

            # 只存 1m 窗口（NautilusTrader 订阅的就是 1-MINUTE bar）
            buffer_key = "ohlcv_1m"
            if self.writer.append_record(buffer_key, record):
                self.writer._flush_buffer(buffer_key, "ohlcv", "1m")

            self._stats["total_bars"] += 1

        except Exception as e:
            self.log.error(f"[{self.exchange_name}] 处理 bar 失败: {e}")

    def on_quote_tick(self, tick):
        pass

    def _on_book_snapshot(self, obd) -> None:
        """B-lite: partial-depth 快照（OrderBookDeltas snapshot=True, bid/ask 各自最优优先）
        → 按 instrument 节流 book_interval_s → 写 top-N 行, level=1..N 真实档位。"""
        iid = obd.instrument_id
        now = time.monotonic()
        if now - self._last_book_write.get(iid, 0.0) < self.book_interval_s:
            return
        self._last_book_write[iid] = now
        ts_ms = obd.ts_event // 1_000_000
        symbol = iid.symbol.value
        seen = {"BUY": 0, "SELL": 0}
        for d in (obd.deltas or []):
            order = getattr(d, "order", None)
            if order is None:
                continue
            try:
                side = order.side.name
            except AttributeError:
                side = str(order.side)
            if side not in seen:
                continue
            seen[side] += 1
            if seen[side] > self.book_depth:
                continue
            record = {
                "timestamp": ts_ms,
                "price": float(order.price) if order.price else 0.0,
                "size": float(order.size) if order.size else 0.0,
                "side": side,
                "level": seen[side],
                "symbol": symbol,
            }
            if self.writer.append_record("l2_book_1m", record):
                self.writer._flush_buffer("l2_book_1m", "l2_book", "1m")
        self._stats["total_order_book_updates"] += 1

    def on_order_book_deltas(self, order_book_deltas):
        if self.snapshot_mode:
            try:
                self._on_book_snapshot(order_book_deltas)
            except Exception as e:
                self.log.error(f"[{self.exchange_name}] 处理 order book snapshot 失败: {e}")
            return
        try:
            symbol = order_book_deltas.instrument_id.symbol.value
            timestamp_ms = order_book_deltas.ts_event // 1_000_000

            # 遍历所有 delta（每个 delta 对应一档变更）
            deltas = order_book_deltas.deltas if order_book_deltas.deltas else []
            for idx, delta in enumerate(deltas):
                if not hasattr(delta, 'order') or delta.order is None:
                    continue

                order = delta.order
                # NautilusTrader 枚举用 .name 获取字符串
                try:
                    side = order.side.name
                except AttributeError:
                    side = str(order.side)
                price = float(order.price) if hasattr(order, 'price') and order.price else 0.0
                size = float(order.size) if hasattr(order, 'size') and order.size else 0.0

                record = {
                    "timestamp": timestamp_ms,
                    "price": price,
                    "size": size,
                    "side": side,
                    "level": idx + 1,
                    "symbol": symbol,
                }

                buffer_key = "l2_book_1m"
                if self.writer.append_record(buffer_key, record):
                    self.writer._flush_buffer(buffer_key, "l2_book", "1m")

            self._stats["total_order_book_updates"] += 1

        except Exception as e:
            self.log.error(f"[{self.exchange_name}] 处理 order book deltas 失败: {e}")

    def on_data(self, data):
        """自定义数据回调：Binance USDT-M mark price（mark/index/funding/next_funding）"""
        try:
            if _BinanceFuturesMarkPriceUpdate is None:
                return
            if not isinstance(data, CustomData):
                return
            if data.data_type.type is not _BinanceFuturesMarkPriceUpdate:
                return

            upd = data.data
            record = {
                "timestamp": upd.ts_event // 1_000_000,
                "symbol": upd.instrument_id.symbol.value,
                "mark_price": float(upd.mark),
                "index_price": float(upd.index),
                "funding_rate": float(upd.funding_rate),
                "next_funding_time": upd.next_funding_ns // 1_000_000,
            }

            buffer_key = "mark_price_1m"
            if self.writer.append_record(buffer_key, record):
                self.writer._flush_buffer(buffer_key, "mark_price", "1m")

            self._stats["total_mark_price_updates"] += 1

        except Exception as e:
            self.log.error(f"[{self.exchange_name}] 处理 mark price data 失败: {e}")

    def get_statistics(self) -> dict:
        uptime = time.time() - self._start_time
        stats = self._stats.copy()
        stats['uptime_hours'] = uptime / 3600
        return stats


# ─── 具体 Actor（Mixin + 子类 多重继承）─────────────────────────

class BinanceSpotActor(ProductionDataActorMixin, BinanceDataActor):
    """Binance 现货采集 Actor（trades + 1m bar + l2 deltas）"""

    def __init__(self, config, writer, exchange_name):
        super().__init__(config)
        self.writer = writer
        self.exchange_name = exchange_name
        self._init_stats()


class BinanceFuturesActor(ProductionDataActorMixin, BinanceDataActor):
    """
    Binance USDT-M 合约采集 Actor（trades + 1m bar + l2 deltas + mark price）。

    mark price 走 nautilus 原生能力：WS `@markPrice@1s` 流 →
    BinanceFuturesMarkPriceUpdate 自定义数据（mark/index/funding_rate/next_funding_ns
    全字段），经 subscribe_data + on_data 接收（1.230 实证：Actor.subscribe_data 带
    instrument_id 路由到 BINANCE_FUTURES client，消息总线 topic 含
    metadata.instrument_id，与 client 发布侧一致）。
    """

    def __init__(self, config, writer, exchange_name):
        super().__init__(config)
        self.writer = writer
        self.exchange_name = exchange_name
        self._init_stats()

    def _mark_price_data_type(self, instrument_id):
        return DataType(
            _BinanceFuturesMarkPriceUpdate,
            metadata={"instrument_id": instrument_id},
        )

    def on_start(self):
        super().on_start()
        if _BinanceFuturesMarkPriceUpdate is None:
            self.log.warning(
                "BinanceFuturesMarkPriceUpdate 不可用，mark price 采集降级关闭"
            )
            return
        for instrument_id in self.config.instrument_ids:
            self.subscribe_data(
                self._mark_price_data_type(instrument_id),
                instrument_id=instrument_id,
            )
        self.log.info(
            f"[{self.exchange_name}] mark price 已订阅: "
            f"{len(self.config.instrument_ids)} 个合约"
        )

    def on_stop(self):
        if _BinanceFuturesMarkPriceUpdate is not None:
            for instrument_id in self.config.instrument_ids:
                try:
                    self.unsubscribe_data(
                        self._mark_price_data_type(instrument_id),
                        instrument_id=instrument_id,
                    )
                except Exception as e:
                    self.log.warning(f"mark price 退订失败: {e}")
        super().on_stop()


class BinanceBookActor(ProductionDataActorMixin, BinanceDataActor):
    """
    Binance USDT-M 永续 l2_book 快照 Actor（B-lite, 2026-12-31）。
    config.subscribe_book_deltas=False（跳过 DataTester 无 depth 的全量订阅），
    on_start 自行以 depth=N 订阅 → 适配器走 partial book depth 服务端流。
    """

    snapshot_mode = True

    def __init__(self, config, writer, exchange_name, depth=20, interval_s=1.0):
        super().__init__(config)
        self.writer = writer
        self.exchange_name = exchange_name
        self.book_depth = depth
        self.book_interval_s = interval_s
        self._init_stats()

    def on_start(self):
        super().on_start()
        for instrument_id in self.config.instrument_ids:
            self.subscribe_order_book_deltas(
                instrument_id=instrument_id,
                book_type=BookType.L2_MBP,
                depth=self.book_depth,
            )
        self.log.info(
            f"[{self.exchange_name}] l2_book partial-depth{self.book_depth} 快照 "
            f"@{self.book_interval_s}s 已订阅: {len(self.config.instrument_ids)} 个合约"
        )


class HyperliquidPerpActor(ProductionDataActorMixin, HyperliquidDataActor):
    """Hyperliquid 永续采集 Actor（trades + 1m bar + l2 deltas）"""

    def __init__(self, config, writer, exchange_name):
        super().__init__(config)
        self.writer = writer
        self.exchange_name = exchange_name
        self._init_stats()


class HyperliquidSpotActor(ProductionDataActorMixin, HyperliquidDataActor):
    """
    Hyperliquid 现货采集 Actor（仅 trades + 1m bar，不采 l2）。

    取舍：HL 现货增量簿需要逐对 book 维护且流量/价值比低于永续，
    首期不采（回执已注明，后续可加）。
    """

    def __init__(self, config, writer, exchange_name):
        super().__init__(config)
        self.writer = writer
        self.exchange_name = exchange_name
        self._init_stats()


# ─── 单交易所采集服务 ────────────────────────────────────────────

class SingleExchangeCollector:
    """
    单交易所数据采集器。

    每个实例连接一个交易所，运行在独立进程中（Docker 容器）。
    通过 EXCHANGE 环境变量选择交易所。
    """

    MAX_FILE_SIZE = 50 * 1024 * 1024
    # 发送间隔（分钟）：默认 240（4小时），可通过 SEND_INTERVAL_MINUTES 环境变量覆盖
    SEND_INTERVAL_MINUTES = float(os.getenv("SEND_INTERVAL_MINUTES", "240"))

    # --exchange/EXCHANGE 语义不变（binance | hyperliquid 两容器）；
    # 容器内自动扩展双流：binance=SPOT+FUTURES(USDT-M)，hyperliquid=PERP+SPOT。
    # 符号落盘用 nautilus 原生 symbol 值（futures 如 BTCUSDT-PERP，hl spot 如 BTC-USDC-SPOT）。
    EXCHANGE_CONFIGS = {
        "binance": {
            # 现货（现状不变）
            "spot_symbols": ["BTCUSDT", "ETHUSDT"],
            "spot_instrument_id_fmt": "{}.BINANCE",
            # USDT-M 永续（新增）：nautilus 符号 = {RAW}-PERP，venue = BINANCE_FUTURES
            "futures_symbols": ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
            "futures_instrument_id_fmt": "{}-PERP.BINANCE_FUTURES",
            # 2026-12-31 B-lite（用户拍板, SPOOL_INCIDENT_20261218.md）: l2_book 只采期权
            # delta 对冲所在的两个永续, 服务端 partial depth20 流 1s 节流快照（~25MB/天,
            # 原 1.85GB/天）。trades / mark price 的 symbol 范围不变。depth ∈ {5,10,20}。
            "book_symbols": ["BTCUSDT", "ETHUSDT"],
            "book_depth": 20,
            "book_interval_s": 1.0,
            "trader_id": "PROD-BINANCE-001",
        },
        "hyperliquid": {
            # 永续（现状不变，原生符号已含 -PERP 后缀）
            "perp_symbols": ["BTC-USD-PERP", "ETH-USD-PERP"],
            "perp_instrument_id_fmt": "{}.HYPERLIQUID",
            # 现货（2026-09-05 修正）：HL 无 BTC/ETH/SOL 原生现货，前端 spot 的
            # "BTC/USDC" 实为 Unit 包装代币市场（spotMeta: UBTC=@142/UETH=@151/USOL=@156，
            # 用户观察纠错+活体试验四符号全部订阅成功出数）；HYPE=@107 原生
            "spot_symbols": ["UBTC", "UETH", "USOL", "HYPE"],
            "spot_instrument_id_fmt": "{}-USDC-SPOT.HYPERLIQUID",
            "trader_id": "PROD-HYPERLIQUID-001",
        },
    }

    def __init__(self):
        self.exchange = os.getenv("EXCHANGE", "binance").lower()
        if self.exchange not in self.EXCHANGE_CONFIGS:
            raise ValueError(f"Unknown exchange: {self.exchange}. Use 'binance' or 'hyperliquid'.")

        data_path = os.getenv("DATA_PATH", "./data/production")
        data_path = os.path.expandvars(data_path)
        data_path = os.path.expanduser(data_path)
        self.base_dir = Path(data_path)
        self.base_dir.mkdir(parents=True, exist_ok=True)

        # disk edition: Telegram 已退役
        self.node = None
        self.actors = []
        self.writer = None
        self.running = False
        self.last_send_time = None

    def setup(self):
        cfg = self.EXCHANGE_CONFIGS[self.exchange]
        logger.info(f"[{self.exchange}] 初始化单交易所采集器...")

        # 输出目录
        exchange_dir = self.base_dir / self.exchange
        exchange_dir.mkdir(parents=True, exist_ok=True)

        self.writer = ParquetWriter(
            exchange=self.exchange,
            base_path=exchange_dir,
            buffer_size=50000,
        )

        def _make_ids(fmt, symbols):
            return [InstrumentId.from_str(fmt.format(s)) for s in symbols]

        def _make_actor(actor_cls, instrument_ids, *, subscribe_l2: bool,
                        subscribe_trades: bool = True, **actor_kwargs):
            # 架构宪法(2026-09-05 用户拍板): K线 100% 归 panel REST 日批采集,
            # 实时采集器只采 trades/l2(REST 拿不到的)。回滚通道: 环境变量
            # NC_SUBSCRIBE_BARS=1 可在同镜像上恢复 bar 订阅, 无需重建。
            subscribe_bars = os.environ.get("NC_SUBSCRIBE_BARS", "0") == "1"
            bar_types = [
                BarType.from_str(f"{iid}-1-MINUTE-LAST-EXTERNAL")
                for iid in instrument_ids
            ] if subscribe_bars else None
            actor_config = DataTesterConfig(
                instrument_ids=instrument_ids,
                bar_types=bar_types,
                subscribe_instrument=True,
                subscribe_book_at_interval=False,
                subscribe_book_deltas=subscribe_l2,
                book_type=BookType.L2_MBP,
                subscribe_quotes=False,
                subscribe_trades=subscribe_trades,
                subscribe_bars=subscribe_bars,
            )
            return actor_cls(
                config=actor_config,
                writer=self.writer,
                exchange_name=self.exchange.capitalize(),
                **actor_kwargs,
            )

        # TradingNode 配置（可能多 DataClient / 多 Actor）
        data_clients = {}
        data_client_factories = {}
        actors = []

        if self.exchange == "binance":
            from nautilus_trader.adapters.binance import BINANCE
            from nautilus_trader.adapters.binance import BinanceAccountType
            from nautilus_trader.adapters.binance import BinanceDataClientConfig
            from nautilus_trader.adapters.binance import BinanceLiveDataClientFactory

            # 双 client 并存（同 node）：现货 venue=BINANCE，合约 venue=BINANCE_FUTURES。
            # 路由由 InstrumentId.venue 决定（DataEngine._routing_map[Venue]），
            # 双 venue 不冲突（1.230 实证）；合约 InstrumentId = {RAW}-PERP.BINANCE_FUTURES。
            spot_ids = _make_ids(
                cfg["spot_instrument_id_fmt"], cfg["spot_symbols"])
            futures_ids = _make_ids(
                cfg["futures_instrument_id_fmt"], cfg["futures_symbols"])

            data_clients[BINANCE] = BinanceDataClientConfig(
                api_key=None,
                api_secret=None,
                account_type=BinanceAccountType.SPOT,
                instrument_provider=InstrumentProviderConfig(
                    load_ids=frozenset(spot_ids)
                ),
            )
            data_clients["BINANCE_FUTURES"] = BinanceDataClientConfig(
                api_key=None,
                api_secret=None,
                account_type=BinanceAccountType.USDT_FUTURES,
                venue=Venue("BINANCE_FUTURES"),
                # 2026-04-23 binance USDⓈ-M 期货 WS 拆分迁移：市场流(kline/aggTrade/
                # markPrice)走 /market，簿流(depth)走 /public。新代适配器工厂对
                # base_url_ws(root) 自动按路由重建双连接；合约 trades 强制 @aggTrade
                # （旧代 @trade 流已被迁移静默）。base_url_ws 给 root 让工厂规范化。
                base_url_ws="wss://fstream.binance.com",
                instrument_provider=InstrumentProviderConfig(
                    load_ids=frozenset(futures_ids)
                ),
            )
            data_client_factories[BINANCE] = BinanceLiveDataClientFactory
            data_client_factories["BINANCE_FUTURES"] = BinanceLiveDataClientFactory

            # 订阅与现货对称：trades + 1m bar + l2 deltas（合约额外加 mark price）
            # B-lite: 现货不采 l2；永续 actor 只采 trades+mark price；l2_book 由 BookActor 薄切片
            actors.append(_make_actor(BinanceSpotActor, spot_ids, subscribe_l2=False))
            actors.append(_make_actor(BinanceFuturesActor, futures_ids, subscribe_l2=False))
            book_ids = _make_ids(cfg["futures_instrument_id_fmt"], cfg["book_symbols"])
            actors.append(_make_actor(
                BinanceBookActor, book_ids, subscribe_l2=False, subscribe_trades=False,
                depth=cfg["book_depth"], interval_s=cfg["book_interval_s"],
            ))

        elif self.exchange == "hyperliquid":
            from nautilus_trader.adapters.hyperliquid import HYPERLIQUID
            from nautilus_trader.adapters.hyperliquid import HyperliquidDataClientConfig
            from nautilus_trader.adapters.hyperliquid import HyperliquidLiveDataClientFactory
            from nautilus_trader.adapters.hyperliquid.enums import HyperliquidProductType

            # 单 client 双 product：PERP（现状）+ SPOT（新增）；
            # load_ids 同时含永续与现货 InstrumentId（provider 按 product_types 拉取后过滤）
            perp_ids = _make_ids(cfg["perp_instrument_id_fmt"], cfg["perp_symbols"])
            spot_ids = _make_ids(cfg["spot_instrument_id_fmt"], cfg["spot_symbols"])

            data_clients[HYPERLIQUID] = HyperliquidDataClientConfig(
                instrument_provider=InstrumentProviderConfig(
                    load_ids=frozenset(perp_ids + spot_ids)
                ),
                product_types=(HyperliquidProductType.PERP, HyperliquidProductType.SPOT),
            )
            data_client_factories[HYPERLIQUID] = HyperliquidLiveDataClientFactory

            # 永续：trades + 1m bar + l2；现货：trades + 1m bar（l2 首期不采）
            actors.append(_make_actor(HyperliquidPerpActor, perp_ids, subscribe_l2=True))
            actors.append(_make_actor(HyperliquidSpotActor, spot_ids, subscribe_l2=False))

        config_node = TradingNodeConfig(
            trader_id=TraderId(cfg["trader_id"]),
            logging=LoggingConfig(log_level=os.environ.get("NAUTILUS_LOG_LEVEL", "INFO"), use_pyo3=True),
            data_clients=data_clients,
            timeout_connection=20.0,
            timeout_disconnection=10.0,
            timeout_post_stop=1.0,
        )

        self.node = TradingNode(config=config_node)

        # Actors（多 Actor 共享同一 writer）
        self.actors = actors
        for actor in actors:
            self.node.trader.add_actor(actor)

        # 注册 factory 并 build
        for name, factory in data_client_factories.items():
            self.node.add_data_client_factory(name, factory)
        self.node.build()

        logger.info(f"[{self.exchange}] ✅ TradingNode 构建完成")

    # 合并块大小上限（Telegram 50MB 限制，留余量）
    MAX_MERGE_CHUNK_SIZE = 45 * 1024 * 1024

    def check_disk_space(self):
        """磁盘水位检查（纯日志版，无 Telegram 告警）。"""
        try:
            import shutil
            total, used, free = shutil.disk_usage(self.base_dir)
            logger.info(f"[Disk] 剩余: {free / 1024 / 1024 / 1024:.2f}GB")
        except Exception as e:
            logger.error(f"[Disk] 检查失败: {e}")

    def run(self):
        try:
            logger.info("=" * 60)
            logger.info(f"数据采集服务启动 — {self.exchange.upper()}")
            logger.info("=" * 60)

            self.setup()
            cfg = self.EXCHANGE_CONFIGS[self.exchange]
            sym_desc = []
            for key in ("spot_symbols", "futures_symbols", "perp_symbols"):
                if key in cfg:
                    tag = {"spot_symbols": "现货", "futures_symbols": "USDT-M 合约", "perp_symbols": "永续"}[key]
                    sym_desc.append(f"{tag}: {', '.join(cfg[key])}")
            logger.info(f"📊 交易对 — {'; '.join(sym_desc)}")

            # 后台线程启动 TradingNode
            def run_node():
                self.node.run()

            node_thread = threading.Thread(target=run_node, daemon=True)
            node_thread.start()
            time.sleep(3)

            self.running = True
            self.last_flush_time = time.time()

            logger.info(f"✅ {self.exchange.upper()} 数据采集服务已启动（disk edition）")
            logger.info(f"📂 数据目录: {self.base_dir}")

            n = 0
            while self.running:
                try:
                    time.sleep(30)
                    n += 1
                    # r2 2026-09-04：nautilus Rust 运行时会抢注进程级 C 信号处理器
                    # （实测 tgkill 定向主线程发 SIGTERM 也被吞，Python 层 handler 不执行）。
                    # 每轮重注册夺回；配合停止文件双保险（见下方 STOP_FILE 检查）。
                    try:
                        signal.signal(signal.SIGINT, _sig_handler_ref)
                        signal.signal(signal.SIGTERM, _sig_handler_ref)
                    except (ValueError, TypeError):
                        pass  # 非 主线程等异常场景降级，仍有停止文件兑底
                    # r2 2026-09-04：停止文件机制（信号不可靠场景的确定性优雅退出）：
                    # 部署脚本 touch 停止文件 → 本循环检测到 → 走完整 stop() 善后。
                    try:
                        if os.path.exists(_STOP_FILE):
                            logger.info(f"[Stop] 检测到停止文件 {_STOP_FILE} → 优雅退出")
                            os.unlink(_STOP_FILE)
                            break
                    except OSError:
                        pass
                    # 周期刷盘（ohlcv 等低流量 buffer 到不了行数阈值，
                    # 必须定时 flush；否则数据滞留内存，重启即丢）
                    if time.time() - self.last_flush_time >= 1800:
                        logger.info("[Flush] 周期性 flush_all()")
                        self.writer.flush_all()
                        self.last_flush_time = time.time()
                    if n % 120 == 0:  # 每小时心跳+磁盘检查
                        logger.info("[Heartbeat] running, disk check follows")
                        self.check_disk_space()
                except KeyboardInterrupt:
                    break
                except Exception as e:
                    logger.error(f"[Main] 主循环错误: {e}")

        except Exception as e:
            logger.error(f"[Main] 服务启动失败: {e}")
        finally:
            self.stop()

    def stop(self):
        if not self.running:
            return
        logger.info("正在停止...")
        self.running = False
        if self.node:
            self.node.stop()
        for thread in threading.enumerate():
            # 跳过后台落盘 worker（daemon，由 flush_all 等待清空；
            # 它常驻 queue.get() 不会退出，join 只会白烧 5s 超时）
            if thread.name.startswith("parquet-flush-"):
                continue
            if thread.is_alive() and thread != threading.current_thread():
                thread.join(timeout=5)
        if self.writer:
            self.writer.flush_all()  # 善后：换出全部 buffer + 等待队列清空（45s 超时保护）
        if self.node:
            self.node.dispose()
        logger.info("✅ 服务已停止")


def signal_handler(sig, frame):
    logger.info("\n收到停止信号")
    if service:
        service.stop()
    sys.exit(0)


if __name__ == "__main__":
    service = None
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    _sig_handler_ref = signal_handler  # r2：主循环每轮重注册用（对抗 Rust 抢注）

    try:
        service = SingleExchangeCollector()
        service.run()
    except Exception as e:
        logger.error(f"服务异常退出: {e}")
        sys.exit(1)
