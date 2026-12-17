"""
WebSocket incremental orderbook engine for L1 quote data.

Maintains local L1 state from WS ticker subscriptions,
with application-layer heartbeat, Deribit JSON-RPC heartbeat,
automatic reconnection, memory guards, and clean lifecycle.
"""

import asyncio
import gc
import json
import time
from typing import Callable, Dict, List, Optional, Tuple
from dataclasses import dataclass

import websockets

from utils import get_logger

logger = get_logger("WSOrderbookEngine")

# r17(2026-09-20): 热路径解析换 orjson（C 实现，GIL 占用约为 stdlib 的 1/3~1/5）。
# 缺库时回退 stdlib json，保证镜像重建未带 orjson 也能跑。
try:
    import orjson as _orjson
except ImportError:
    _orjson = None


def _loads(s):
    return _orjson.loads(s) if _orjson is not None else json.loads(s)


def _dumps(obj):
    # r18d(2026-09-20) 事故根因: orjson 返回 bytes，websockets 将 bytes 作为
    # BINARY 帧发送，而 Deribit 静默丢弃 BINARY 帧(set_heartbeat/subscribe/test
    # 全部石沉大海→连接活着但零订阅零心跳)。必须 decode 回 str 走 TEXT 帧。
    # 实验实证: 同一订阅请求 json-str=ack+data 双 YES，orjson-bytes=双 NO。
    return _orjson.dumps(obj).decode() if _orjson is not None else json.dumps(obj)


def _ws_is_closed(ws) -> bool:
    """Check if a WebSocket connection is closed (compatible with websockets 14+)."""
    if hasattr(ws, "closed"):
        return ws.closed
    if hasattr(ws, "state"):
        from websockets.protocol import State
        return ws.state >= State.CLOSING
    return True


def _maybe_float(d: dict, key: str) -> Optional[float]:
    """Return float(d[key]) when present and non-null, else None."""
    v = d.get(key)
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None

HEARTBEAT_TIMEOUT_SEC = 30
RECONNECT_DELAY_SEC = 5
APP_HEARTBEAT_CHECK_SEC = 15
APP_HEARTBEAT_PONG_TIMEOUT_SEC = 10
# r17: GC_INTERVAL_SEC 已删——每引擎心跳循环各自 gc.collect()，11 引擎错峰后
# 全量 GC 平均每 ~27s 冻结全进程一次，是 4000 churn 的主要 GIL 冻结源；
# 深度 GC 收敛到 ChunkedBuffer 限频执行（≤1次/900s，见 storage/chunked_buffer.py）。
# r15(2026-09-19): ticker池静默停摆对策(阶段1=官方服务端心跳,诊断+自愈)。
# 启用 public/set_heartbeat 后: 服务端每10s发 heartbeat/test_request; 客户端无法
# 回应 test_request 时服务端立即关闭连接 → 走既有重连+重订阅, 把"假活停摆"变为
# 可见断连事件。DATA_SILENCE_WARN_SEC 仅告警不动作(行情流独立于心跳流的观测)。
DATA_SILENCE_WARN_SEC = 600


@dataclass
class L1Quote:
    """Best bid/ask snapshot for a single instrument.

    IV fields (``mark_iv``/``bid_iv``/``ask_iv``) are populated only when the
    instrument is subscribed via the ``ticker.{instrument}`` channel (which
    carries them). ``quote.{instrument}`` subscriptions leave them ``None`` —
    quote carries only prices/amounts, no IV.
    """
    timestamp: int  # ms
    instrument_name: str
    bid_price: float
    ask_price: float
    bid_size: float
    ask_size: float
    last_price: float = 0.0
    mark_iv: Optional[float] = None
    bid_iv: Optional[float] = None
    ask_iv: Optional[float] = None
    # Deribit-published greeks (ticker payload only); None for quote-only subs.
    deribit_delta: Optional[float] = None
    deribit_gamma: Optional[float] = None
    deribit_vega: Optional[float] = None
    deribit_theta: Optional[float] = None
    deribit_rho: Optional[float] = None


class WSOrderbookEngine:
    """
    Maintains local L1 orderbook state via WebSocket ticker subscriptions.

    Usage:
        engine = WSOrderbookEngine("deribit")
        engine.subscribe("ticker.BTC-PERPETUAL.100ms")
        engine.start()  # blocking, or run in thread

        # Poll latest state
        quote = engine.get_quote("BTC-PERPETUAL")
    """

    def __init__(
        self,
        exchange: str,
        on_quote: Optional[Callable[[L1Quote], None]] = None,
        max_instruments: int = 2000,
    ) -> None:
        self.exchange = exchange
        self.on_quote = on_quote
        self._max_instruments = max_instruments

        self._state: Dict[str, L1Quote] = {}
        self._subscriptions: Dict[str, str] = {}  # channel -> instrument_name
        self._last_message_time: float = 0.0
        self._last_pong_time: float = 0.0
        # r15: 行情数据最后到达时刻(心跳消息不计入), 用于数据静默告警
        self._last_data_msg_time: float = 0.0
        self._last_data_silence_log: float = 0.0
        self._running = False
        self._ws: Optional[websockets.WebSocketClientProtocol] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._deribit_req_id: int = 0
        self._ws_loop: Optional[asyncio.AbstractEventLoop] = None
        # r18b: 动态订阅请求在途登记 {req_id: (通道数, 发送时刻)} —— 服务端
        # 响应可见化(ack/拒绝/无响应)，用于定位订阅竞态黑屏
        self._pending_subs: Dict[int, Tuple[int, float]] = {}
        # r11: 重连退避（1009风暴对策）——指数升级 5→60s，收到消息即复位
        self._reconnect_delay: float = RECONNECT_DELAY_SEC

        self._ws_urls: Dict[str, str] = {
            "deribit": "wss://www.deribit.com/ws/api/v2",
            "binance": "wss://fstream.binance.com/ws",
        }

    def subscribe(self, channel: str) -> None:
        """Register a subscription channel."""
        instrument = self._parse_instrument(channel)
        if instrument:
            self._subscriptions[channel] = instrument

    def subscribe_many(self, channels: list[str]) -> None:
        for ch in channels:
            self.subscribe(ch)

    def add_subscriptions_threadsafe(self, channels: List[str]) -> int:
        """Add subscriptions from another thread without waiting for reconnect.

        Updates the ``_subscriptions`` dict (persisted across reconnects) and,
        when the WS is alive, schedules ``public/subscribe`` on the WS event
        loop. Returns the number of newly added channels.
        """
        new = [c for c in channels if c and c not in self._subscriptions]
        if not new:
            return 0
        for c in new:
            inst = self._parse_instrument(c)
            if inst:
                self._subscriptions[c] = inst
        if (self._ws_loop and self._ws_loop.is_running()
                and self._ws and not _ws_is_closed(self._ws)):
            # r17b(2026-09-20): 分批 ≤100/请求（Deribit public/subscribe 单请求上限）。
            # 原单请求全量发送在 >100 通道时被服务端静默拒绝 → 引擎"连着但零订阅"
            # 死锁（连接期空字典竞态 + 无踢可触发重连自愈）。
            for j in range(0, len(new), 100):
                asyncio.run_coroutine_threadsafe(
                    self._send_subscribe_request(new[j:j + 100]), self._ws_loop,
                )
        return len(new)

    def prune_subscriptions_threadsafe(self, keep: set) -> int:
        """r11: 清理不在 keep 集内的期权通道（到期/池迁移），返回移除数。

        仅匹配含到期段的期权通道（如 -28AUG26-）；PERP/现货 ticker 等静态通道受保护。
        WS 存活时按 100/批调度 public/unsubscribe。
        """
        import re
        dead = [
            c for c in list(self._subscriptions)
            if c not in keep and re.search(r"-\d{1,2}[A-Z]{3}\d{2}-", c)
        ]
        for c in dead:
            self._subscriptions.pop(c, None)
        if dead and (self._ws_loop and self._ws_loop.is_running()
                     and self._ws and not _ws_is_closed(self._ws)):
            for j in range(0, len(dead), 100):
                asyncio.run_coroutine_threadsafe(
                    self._send_unsubscribe_request(dead[j:j + 100]), self._ws_loop,
                )
        return len(dead)

    async def _send_unsubscribe_request(self, channels: List[str]) -> None:
        self._deribit_req_id += 1
        msg = {
            "jsonrpc": "2.0",
            "id": self._deribit_req_id,
            "method": "public/unsubscribe",
            "params": {"channels": channels},
        }
        try:
            await self._ws.send(_dumps(msg))
        except Exception as e:
            logger.warning(f"[{self.exchange}] unsubscribe send failed: {e}")

    async def _send_subscribe_request(self, channels: List[str]) -> None:
        self._deribit_req_id += 1
        req_id = self._deribit_req_id
        msg = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "public/subscribe",
            "params": {"channels": channels},
        }
        try:
            await self._ws.send(_dumps(msg))
            self._pending_subs[req_id] = (len(channels), time.time())
            logger.info(
                f"[{self.exchange}] dynamic subscribe sent: {len(channels)} ch (id={req_id})"
            )
        except Exception as e:
            logger.warning(f"[{self.exchange}] subscribe send failed: {e}")

    def get_quote(self, instrument_name: str) -> Optional[L1Quote]:
        """Get the latest L1 quote for an instrument."""
        return self._state.get(instrument_name)

    def get_all_quotes(self) -> Dict[str, L1Quote]:
        """Snapshot of all current L1 states."""
        return dict(self._state)

    def get_sizes(
        self,
        instrument_names: List[str],
        max_stale_sec: float = 300.0,
    ) -> Dict[str, Tuple[float, float]]:
        """Batch lookup of ``(bid_size, ask_size)`` for the given instruments.

        Skips entries that are missing, stale (older than ``max_stale_sec``),
        or have both sizes equal to zero (illiquid / no real quote).

        Default staleness is 5 minutes: illiquid options can go minutes
        between quote updates, and the last-known size is still meaningful
        for carry-forward semantics. Tighter windows drop 40-70% of
        instruments at any given moment.
        """
        cutoff_ms = (time.time() - max_stale_sec) * 1000
        out: Dict[str, Tuple[float, float]] = {}
        for name in instrument_names:
            q = self._state.get(name)
            if q is None or q.timestamp < cutoff_ms:
                continue
            if q.bid_size > 0 or q.ask_size > 0:
                out[name] = (q.bid_size, q.ask_size)
        return out

    def get_ivs(
        self,
        instrument_names: List[str],
        max_stale_sec: float = 300.0,
    ) -> Dict[str, Tuple[Optional[float], Optional[float], Optional[float]]]:
        """Batch lookup of ``(bid_iv, ask_iv, mark_iv)``.

        Only instruments subscribed via ``ticker.{instrument}`` carry IV data;
        ``quote.{instrument}`` subscriptions yield no entry here. Stale quotes
        (older than ``max_stale_sec``) and entries without IV are skipped.
        """
        cutoff_ms = (time.time() - max_stale_sec) * 1000
        out: Dict[str, Tuple[Optional[float], Optional[float], Optional[float]]] = {}
        for name in instrument_names:
            q = self._state.get(name)
            if q is None or q.timestamp < cutoff_ms:
                continue
            if q.mark_iv is None and q.bid_iv is None and q.ask_iv is None:
                continue
            out[name] = (q.bid_iv, q.ask_iv, q.mark_iv)
        return out

    def get_deribit_greeks(
        self,
        instrument_names: List[str],
        max_stale_sec: float = 300.0,
    ) -> Dict[str, Tuple[Optional[float], Optional[float], Optional[float],
                         Optional[float], Optional[float]]]:
        """Batch lookup of Deribit-published ``(delta, gamma, vega, theta, rho)``.

        Only ``ticker.{instrument}`` subscriptions carry Deribit's greeks;
        ``quote.{instrument}`` subscriptions yield no entry here. Stored
        alongside our BS-computed greeks for cross-validation.
        """
        cutoff_ms = (time.time() - max_stale_sec) * 1000
        out: Dict[str, Tuple[Optional[float], Optional[float], Optional[float],
                             Optional[float], Optional[float]]] = {}
        for name in instrument_names:
            q = self._state.get(name)
            if q is None or q.timestamp < cutoff_ms:
                continue
            if q.deribit_delta is None and q.deribit_gamma is None:
                continue
            out[name] = (q.deribit_delta, q.deribit_gamma, q.deribit_vega,
                         q.deribit_theta, q.deribit_rho)
        return out

    def stop(self) -> None:
        """Signal shutdown and clear state."""
        self._running = False

    async def _cleanup(self) -> None:
        """Gracefully close WebSocket, cancel tasks, release memory."""
        if self._heartbeat_task and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None

        if self._ws and not _ws_is_closed(self._ws):
            try:
                await self._ws.close(1000, "shutdown")
            except Exception:
                pass
        self._ws = None

        self._state.clear()
        self._subscriptions.clear()
        gc.collect()
        logger.info(f"[{self.exchange}] Cleanup complete")

    async def run(self) -> None:
        """Main event loop with auto-reconnect."""
        self._running = True
        self._ws_loop = asyncio.get_running_loop()

        while self._running:
            try:
                url = self._ws_urls.get(self.exchange)
                if not url:
                    logger.error(f"No WS URL configured for {self.exchange}")
                    break

                async with websockets.connect(
                    url,
                    ping_interval=None,  # we handle heartbeats ourselves
                    ping_timeout=None,
                    max_size=2**24,  # 16 MiB; Deribit's batched quote snapshots for ~1600+ options exceed 4 MiB
                ) as ws:
                    self._ws = ws
                    # r15: 每次连接(重)建立时启用服务端心跳
                    if self.exchange == "deribit":
                        await self._enable_server_heartbeat(ws)
                    await self._send_subscriptions(ws)
                    now = time.time()
                    self._last_message_time = now
                    self._last_pong_time = now
                    self._last_data_msg_time = now

                    self._heartbeat_task = asyncio.create_task(
                        self._app_heartbeat_loop(ws)
                    )

                    first_msg = True
                    async for raw in ws:
                        if first_msg:
                            self._reconnect_delay = RECONNECT_DELAY_SEC
                            first_msg = False
                        self._last_message_time = time.time()
                        await self._handle_message(raw)

            except websockets.ConnectionClosed as e:
                # r19f: websockets 14 弃用 e.code(每次断连打印 DeprecationWarning
                # 堆栈→日志洪水)；优先 rcvd.code
                _code = getattr(getattr(e, "rcvd", None), "code", None) or getattr(e, "code", "?")
                logger.warning(
                    f"[{self.exchange}] WS closed (code={_code}), "
                    f"reconnecting in {RECONNECT_DELAY_SEC}s"
                )
            except asyncio.CancelledError:
                logger.info(f"[{self.exchange}] Run cancelled")
                break
            except Exception as e:
                logger.error(f"[{self.exchange}] WS error: {e}")

            if self._running:
                await asyncio.sleep(self._reconnect_delay)
                self._reconnect_delay = min(self._reconnect_delay * 2, 60.0)

        await self._cleanup()

    # ── Application-layer heartbeat ──

    async def _app_heartbeat_loop(self, ws: object) -> None:
        """Periodically check liveness and send pings if needed."""
        try:
            while self._running and not _ws_is_closed(ws):
                await asyncio.sleep(APP_HEARTBEAT_CHECK_SEC)
                now = time.time()
                silence = now - self._last_message_time

                # r17: 原 Periodic GC 块已移除（见 GC_INTERVAL_SEC 处注释）

                # r15: 行情数据静默告警(仅观测;服务端心跳会维持 _last_message_time,
                # 故用 _last_data_msg_time 单独度量行情流)
                data_silence = now - self._last_data_msg_time
                if (
                    self.exchange == "deribit"
                    and data_silence >= DATA_SILENCE_WARN_SEC
                    and now - self._last_data_silence_log >= DATA_SILENCE_WARN_SEC
                ):
                    logger.warning(
                        f"[{self.exchange}] no market data for {int(data_silence)}s "
                        f"(connection alive, server heartbeats running?)"
                    )
                    self._last_data_silence_log = now

                # r18c: 在途订阅无响应检测(每 tick 必检，不再嵌套在静默块内)
                for rid, (nch, ts0) in list(self._pending_subs.items()):
                    if now - ts0 > 15:
                        self._pending_subs.pop(rid, None)
                        logger.error(
                            f"[{self.exchange}] subscribe id={rid} ({nch}ch) "
                            f"NO RESPONSE in 15s"
                        )
                    # r17b: 静默 ≥2×告警窗 → 强制重连。重连路径 _send_subscriptions
                    # 会按已存量字典分批重订阅（此前静默只可见不自愈；旧时代靠
                    # 4000 踢→重连掩盖了订阅竞态，r17 去踢后需主动自愈）。
                    if data_silence >= 2 * DATA_SILENCE_WARN_SEC:
                        logger.warning(
                            f"[{self.exchange}] data silence {int(data_silence)}s, "
                            f"forcing reconnect to resubscribe"
                        )
                        await ws.close(code=4001, reason="data silence resubscribe")

                # Deribit JSON-RPC keepalive
                if self.exchange == "deribit" and silence < APP_HEARTBEAT_CHECK_SEC:
                    await self._send_deribit_test(ws)

                # No message for 15s: send WS Ping
                if silence >= APP_HEARTBEAT_CHECK_SEC:
                    pong_wait = now - self._last_pong_time
                    if pong_wait >= APP_HEARTBEAT_CHECK_SEC + APP_HEARTBEAT_PONG_TIMEOUT_SEC:
                        logger.warning(
                            f"[{self.exchange}] No pong for "
                            f"{APP_HEARTBEAT_PONG_TIMEOUT_SEC}s, forcing reconnect"
                        )
                        raise websockets.ConnectionClosed(
                            rcvd=None, sent=None
                        )
                    try:
                        pong = await ws.ping()
                        await asyncio.wait_for(
                            pong, timeout=APP_HEARTBEAT_PONG_TIMEOUT_SEC
                        )
                        self._last_pong_time = time.time()
                    except (asyncio.TimeoutError, Exception):
                        logger.warning(
                            f"[{self.exchange}] Ping pong timeout, forcing reconnect"
                        )
                        raise websockets.ConnectionClosed(
                            rcvd=None, sent=None
                        )
                else:
                    self._last_pong_time = now
        except asyncio.CancelledError:
            pass

    async def _send_deribit_test(self, ws: object) -> None:
        """Send public/test as Deribit JSON-RPC keepalive."""
        self._deribit_req_id += 1
        msg = {
            "jsonrpc": "2.0",
            "id": self._deribit_req_id,
            "method": "public/test",
            "params": {},
        }
        try:
            await ws.send(_dumps(msg))
        except Exception:
            pass

    async def _enable_server_heartbeat(self, ws: object) -> None:
        """r15: 启用 Deribit 服务端心跳(官方 connection-management best practice)。

        服务端每 interval 秒发 heartbeat(信息性)/test_request(须回应 public/test);
        客户端无法回应时服务端立即关闭连接 → 既有重连+重订阅逻辑接管,
        把"客户端假活停摆"从不可观测状态变为可见断连→自动恢复。
        r20d(2026-09-21): 10s→30s——D2 方案步骤4心跳缓冲垫：容忍残余停顿
        (r20 后仍有 ~2/min 的 5-27s loop 停顿，10s 期限下部分会升级为 kick)，
        30s 期限下 27s 内的停顿不再触发断连。安全垫非治本药，治本指 #39 定位。
        """
        self._deribit_req_id += 1
        msg = {
            "jsonrpc": "2.0",
            "id": self._deribit_req_id,
            "method": "public/set_heartbeat",
            "params": {"interval": 30},
        }
        try:
            await ws.send(_dumps(msg))
            logger.info(f"[{self.exchange}] server heartbeat enabled (interval=30s)")
        except Exception:
            pass

    # ── Internal ──

    async def _send_subscriptions(self, ws: object) -> None:
        if not self._subscriptions:
            # r17b: 空字典连接（发现竞态）留给 add_subscriptions_threadsafe 分批补订阅
            logger.warning(
                f"[{self.exchange}] connected with zero subscriptions "
                f"(discovery race, expecting late add_subscriptions)"
            )
            return

        if self.exchange == "deribit":
            # r11: 全量重订阅必须分批 ≤100/请求（Deribit public/subscribe 单请求上限，
            # 单条超大订阅消息被服务端 1009 踢断 = 0910 风暴根因）
            chans = list(self._subscriptions.keys())
            n_req = 0
            for j in range(0, len(chans), 100):
                self._deribit_req_id += 1
                msg = {
                    "jsonrpc": "2.0",
                    "id": self._deribit_req_id,
                    "method": "public/subscribe",
                    "params": {"channels": chans[j:j + 100]},
                }
                await ws.send(_dumps(msg))
                n_req += 1
                # r20a(2026-09-21): 批间涓流 1.5s——订阅快照洪水是 kick 级联放大器
                # (kick→重连→1944 通道快照瞬时到达→解析积压→心跳迟到→再踢)
                if j + 100 < len(chans):
                    await asyncio.sleep(1.5)
            logger.info(
                f"[deribit] Subscribed to {len(chans)} channels "
                f"in {n_req} request(s)"
            )

        elif self.exchange == "binance":
            for channel in self._subscriptions:
                stream_url = f"{self._ws_urls['binance']}/{channel}"
                logger.info(f"[binance] Would connect to {stream_url}")

    async def _handle_message(self, raw: str) -> None:
        try:
            msg = _loads(raw)
        except ValueError:
            # orjson.JSONDecodeError 与 json.JSONDecodeError 均为 ValueError 子类
            return

        if self.exchange == "deribit":
            await self._handle_deribit(msg)
        elif self.exchange == "binance":
            await self._handle_binance(msg)

    async def _handle_deribit(self, msg: dict) -> None:
        # r18c: RPC 响应可见化——所有带 id 的响应可见；订阅 ack/拒绝/无响应三态可判
        if "id" in msg:
            pend = self._pending_subs.pop(msg.get("id"), None)
            if pend is not None:
                if "error" in msg:
                    logger.error(
                        f"[{self.exchange}] subscribe REJECTED (id={msg.get('id')}, "
                        f"{pend[0]}ch): {msg['error']}"
                    )
                else:
                    res = msg.get("result")
                    logger.info(
                        f"[{self.exchange}] subscribe ack: "
                        f"{len(res) if isinstance(res, list) else res} channels"
                    )
                return
            if not getattr(self, "_seen_rpc_resp", False):
                self._seen_rpc_resp = True
                logger.info(
                    f"[{self.exchange}] first id-bearing RPC response: "
                    f"keys={sorted(msg.keys())}"
                )

        method = msg.get("method")

        # Deribit server heartbeat: respond with public/test
        if method == "public/heartbeat":
            await self._send_deribit_test(self._ws)
            return

        # Deribit test_request: respond with test
        if method == "public/test_request":
            req_id = msg.get("id", 0)
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "public/test",
                "params": {},
            }
            try:
                await self._ws.send(_dumps(resp))
            except Exception:
                pass
            return

        if method != "subscription":
            return

        params = msg.get("params", {})
        channel = params.get("channel", "")
        data = params.get("data", {})

        if not (channel.startswith("ticker.") or channel.startswith("quote.")):
            return

        # r15: 行情数据到达(心跳/控制消息不走此处)
        self._last_data_msg_time = time.time()

        instrument = data.get("instrument_name", "")

        if len(self._state) >= self._max_instruments:
            logger.warning(
                f"[deribit] State limit ({self._max_instruments}) reached, "
                f"dropping update for {instrument}"
            )
            return

        quote = L1Quote(
            timestamp=int(data.get("timestamp") or (time.time() * 1000)),
            instrument_name=instrument,
            # ticker payloads carry null when a side is absent; guard with
            # _maybe_float (None -> 0.0 for prices/amounts).
            bid_price=_maybe_float(data, "best_bid_price") or 0.0,
            ask_price=_maybe_float(data, "best_ask_price") or 0.0,
            bid_size=_maybe_float(data, "best_bid_amount") or 0.0,
            ask_size=_maybe_float(data, "best_ask_amount") or 0.0,
            last_price=_maybe_float(data, "last_price") or 0.0,
            # IV fields only present on `ticker.{instrument}` payloads;
            # `quote.{instrument}` omits them -> None.
            mark_iv=_maybe_float(data, "mark_iv"),
            bid_iv=_maybe_float(data, "bid_iv"),
            ask_iv=_maybe_float(data, "ask_iv"),
            # Deribit-published greeks (ticker payload carries a `greeks` dict;
            # quote payload omits it -> all None).
            deribit_delta=_maybe_float(data.get("greeks") or {}, "delta"),
            deribit_gamma=_maybe_float(data.get("greeks") or {}, "gamma"),
            deribit_vega=_maybe_float(data.get("greeks") or {}, "vega"),
            deribit_theta=_maybe_float(data.get("greeks") or {}, "theta"),
            deribit_rho=_maybe_float(data.get("greeks") or {}, "rho"),
        )

        self._state[instrument] = quote

        if self.on_quote:
            self.on_quote(quote)

    async def _handle_binance(self, msg: dict) -> None:
        evt_type = msg.get("e")
        if evt_type != "bookTicker":
            return

        symbol = msg.get("s", "")

        if len(self._state) >= self._max_instruments:
            logger.warning(
                f"[binance] State limit ({self._max_instruments}) reached, "
                f"dropping update for {symbol}"
            )
            return

        quote = L1Quote(
            timestamp=int(msg.get("T", time.time() * 1000)),
            instrument_name=symbol,
            bid_price=float(msg.get("b", 0)),
            ask_price=float(msg.get("a", 0)),
            bid_size=float(msg.get("B", 0)),
            ask_size=float(msg.get("A", 0)),
        )

        self._state[symbol] = quote

        if self.on_quote:
            self.on_quote(quote)

    def _parse_instrument(self, channel: str) -> Optional[str]:
        if self.exchange == "deribit":
            parts = channel.split(".")
            if len(parts) >= 2:
                return parts[1]
        elif self.exchange == "binance":
            return channel.split("@")[0].upper()
        return None
