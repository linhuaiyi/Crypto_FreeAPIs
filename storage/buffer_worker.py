"""D2 第二刀: ChunkedBuffer 专职落盘子进程 (2026-09-21).

将 ChunkedBuffer(pandas/pyarrow/parquet)整体移入独立进程——落盘侧的一切
GIL 工作(行构造、parquet 写、重启重放合并 _merge_existing_if_any、GC/trim)
不再冻结采集进程的事件循环。

协议(mp.Queue, tagged tuple):
  ("append", exchange, dataset, symbol, df)   常规写入
  ("flush",)                                   立即 flush 全部(Monitor 内存警戒线触发)
  ("close",)                                   finalize 全部 writer(写 footer)
  ("stop",)                                    优雅关停(flush+close+退出)

健康状态: worker 每 5s 原子写 {data_dir}/_buffer_worker_state.json
  {pid, heartbeat, rows_written_total, appends, errors, queue_depth,
   rss_mb, last_flush_rows, last_error}

崩溃语义: worker 死亡 → 队列内未写记录随新 worker 重建而丢弃(上限=队列深度
5000 条); 新 worker 启动时 _merge_existing_if_any 重放当日文件(r11 append-only
设计, 安全)。父进程 Monitor 线程经 check_health() 心跳监护, 死亡自动重启。

日志: fork 会继承父进程 QueueHandler 但 listener 线程不随 fork 存活, worker
入口第一件事就是复位 root logger 为直写 StreamHandler(stdout → docker logs)。
"""

from __future__ import annotations

import json
import logging
import multiprocessing as mp
import os
import sys
import tempfile
import threading
import time
from queue import Empty, Full
from typing import Dict, Optional

import pandas as pd

logger = logging.getLogger(__name__)

_STATE_WRITE_INTERVAL_SEC = 5.0
_HEARTBEAT_STALE_SEC = 90.0


# ────────────────────────── 子进程主体 ──────────────────────────


def run_buffer_worker(
    data_dir: str,
    max_rows: int,
    max_memory_mb: int,
    flush_interval_sec: int,
    queue,
    state_path: str,
    ack,
) -> None:
    """子进程入口: 独占 ChunkedBuffer, 消费指令队列直到 stop。"""
    # 1) 日志复位(必须在任何 logging 调用前): fork 继承的 QueueHandler 无 listener
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    _h = logging.StreamHandler(sys.stdout)
    _h.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    )
    root.addHandler(_h)
    root.setLevel(logging.INFO)

    from storage.chunked_buffer import ChunkedBuffer

    buf = ChunkedBuffer(
        data_dir=data_dir,
        max_rows=max_rows,
        max_memory_mb=max_memory_mb,
        flush_interval_sec=flush_interval_sec,
    )
    buf.start_periodic_flush()
    logger.info(
        f"[BufferWorker] 已启动 pid={os.getpid()} data_dir={data_dir} "
        f"(落盘 GIL 工作自此与采集循环隔离)"
    )

    state: Dict = {"pid": os.getpid(), "last_error": ""}
    rows_total = 0
    appends = 0
    errors = 0

    def _write_state(**extra) -> None:
        try:
            state.update(
                heartbeat=time.time(),
                rows_written_total=rows_total,
                appends=appends,
                errors=errors,
                queue_depth=0,
                rss_mb=round(
                    int(
                        _read_proc_field("VmRSS").split()[0]
                    )
                    / 1024,
                    1,
                ),
            )
            state.update(extra)
            d = os.path.dirname(state_path) or "."
            fd, tmp = tempfile.mkstemp(dir=d, prefix=".bw_state_")
            with os.fdopen(fd, "w") as f:
                json.dump(state, f)
            os.replace(tmp, state_path)
        except Exception:
            pass

    running = True
    last_state_ts = 0.0
    while running:
        try:
            item = queue.get(timeout=1.0)
        except Empty:
            if time.time() - last_state_ts >= _STATE_WRITE_INTERVAL_SEC:
                _write_state()
                last_state_ts = time.time()
            continue
        except (EOFError, OSError, ValueError):
            break  # 队列已随父进程销毁

        try:
            tag = item[0]
            if tag == "append":
                _, exchange, dataset, symbol, df = item
                buf.append(exchange, dataset, symbol, df)
                appends += 1
                rows_total += len(df)
            elif tag == "flush":
                n = buf.flush_all()
                state["last_flush_rows"] = n
                _write_state()  # 立即落盘, 父进程 flush_all() 返回值依赖此文件
                ack.set()
            elif tag == "close":
                buf.close_all_writers()
                _write_state()
                ack.set()
            elif tag == "stop":
                ack.set()
                running = False
            else:
                logger.warning(f"[BufferWorker] 未知指令: {tag}")
        except Exception as e:  # 单条指令失败不致命
            errors += 1
            state["last_error"] = f"{type(e).__name__}: {e}"
            logger.error(f"[BufferWorker] 处理 {item[0] if item else '?'} 失败: {e}")

        if time.time() - last_state_ts >= _STATE_WRITE_INTERVAL_SEC:
            _write_state()
            last_state_ts = time.time()

    # 优雅收尾: flush + 停定时器 + finalize writer(footer)
    try:
        state["last_flush_rows"] = buf.flush_all()
        buf.stop_periodic_flush()
        buf.close_all_writers()
        logger.info("[BufferWorker] 最终 flush+close 完成, 退出")
    except Exception as e:
        logger.error(f"[BufferWorker] 收尾异常: {e}")
    _write_state()


def _read_proc_field(field: str) -> str:
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith(field):
                return line.split(":", 1)[1].strip()
    return "0"


# ────────────────────────── 父进程代理 ──────────────────────────


class BufferProxy:
    """ChunkedBuffer 的进程透明代理: 同签名 append/flush_all/close_all_writers。

    采集线程调用 append() 只做队列投递(pickle 序列化), parquet/pandas 全部
    发生在 worker 进程。worker 死亡时 append 自动触发重启并丢弃当前记录。
    """

    def __init__(
        self,
        data_dir: str,
        max_rows: int = 100_000,
        max_memory_mb: int = 200,
        flush_interval_sec: int = 300,
        queue_maxsize: int = 5000,
    ) -> None:
        self._data_dir = data_dir
        self._max_rows = max_rows
        self._max_memory_mb = max_memory_mb
        self._flush_interval_sec = flush_interval_sec
        self._state_path = os.path.join(data_dir, "_buffer_worker_state.json")
        self._drops = 0
        self._restarts = 0
        self._cmd_lock = threading.Lock()  # 序列化 flush/close/stop 指令
        self._start_worker(queue_maxsize)

    # ── 生命周期 ──

    def _start_worker(self, queue_maxsize: int) -> None:
        ctx = mp.get_context("fork")  # Phase 0 阶段父进程仅主线程, fork 安全
        self._queue = ctx.Queue(maxsize=queue_maxsize)
        self._ack = ctx.Event()
        self._proc = ctx.Process(
            target=run_buffer_worker,
            args=(
                self._data_dir,
                self._max_rows,
                self._max_memory_mb,
                self._flush_interval_sec,
                self._queue,
                self._state_path,
                self._ack,
            ),
            name="BufferWorker",
            daemon=True,
        )
        self._proc.start()
        logger.info(
            f"[BufferProxy] BufferWorker pid={self._proc.pid} "
            f"(restarts={self._restarts}, queue_maxsize={queue_maxsize})"
        )

    def _restart(self) -> None:
        try:
            if self._proc is not None and self._proc.is_alive():
                return
        except Exception:
            pass
        self._restarts += 1
        logger.error(
            f"[BufferProxy] BufferWorker 死亡, 第 {self._restarts} 次重启 "
            f"(队列内未落盘记录丢弃; 新 worker 将重放当日文件)"
        )
        self._start_worker(5000)

    # ── ChunkedBuffer 同签名 API ──

    def append(self, exchange: str, dataset: str, symbol: str, df: pd.DataFrame) -> None:
        if self._proc is None or not self._proc.is_alive():
            self._restart()
            self._drops += 1
            logger.error(
                f"[BufferProxy] worker 重启期间丢弃 {exchange}/{dataset}/{symbol} "
                f"(累计丢弃 {self._drops})"
            )
            return
        try:
            self._queue.put(
                ("append", exchange, dataset, symbol, df), block=True, timeout=5
            )
        except Full:
            self._drops += 1
            logger.error(
                f"[BufferProxy] 队列满(>5s), 丢弃 {exchange}/{dataset}/{symbol} "
                f"(累计丢弃 {self._drops})"
            )

    def flush_all(self) -> int:
        """同步 flush; 返回本次 flush 行数(worker 经 state 回报, 未知返回 -1)。"""
        if self._command("flush", timeout=120):
            return int(self._read_state().get("last_flush_rows", -1))
        return -1

    def close_all_writers(self) -> None:
        self._command("close", timeout=120)

    def start_periodic_flush(self) -> None:
        pass  # worker 内部已自启, 兼容旧调用

    def stop_periodic_flush(self) -> None:
        pass  # worker 收尾时自行停止

    def get_buffer_stats(self) -> Dict[str, Dict[str, int]]:
        return self._read_state().get("buffer_stats", {})

    # ── 监护与关停 ──

    def check_health(self) -> bool:
        """Monitor 线程周期调用: 心跳过期或进程死亡 → 自动重启。"""
        try:
            if self._proc is not None and not self._proc.is_alive():
                self._restart()
                return False
            st = self._read_state()
            hb = float(st.get("heartbeat", 0))
            if hb and (time.time() - hb) > _HEARTBEAT_STALE_SEC:
                logger.error(
                    f"[BufferProxy] worker 心跳过期 {(time.time() - hb):.0f}s, 强杀重启"
                )
                try:
                    self._proc.kill()
                except Exception:
                    pass
                self._restart()
                return False
        except Exception as e:
            logger.warning(f"[BufferProxy] check_health 异常: {e}")
        return True

    def shutdown(self, timeout: float = 30.0) -> None:
        """优雅关停: stop → worker flush+close → join, 超时强杀。"""
        if self._proc is None:
            return
        try:
            self._command("stop", timeout=10)
        except Exception:
            pass
        self._proc.join(timeout=timeout)
        if self._proc.is_alive():
            logger.error("[BufferProxy] worker 关停超时, terminate")
            self._proc.terminate()
            self._proc.join(timeout=5)
        logger.info("[BufferProxy] BufferWorker 已停止")

    # ── 内部 ──

    def _command(self, tag: str, timeout: float) -> bool:
        if self._proc is None or not self._proc.is_alive():
            logger.error(f"[BufferProxy] worker 不在, 忽略指令 {tag}")
            return False
        with self._cmd_lock:
            self._ack.clear()
            try:
                self._queue.put((tag,), block=True, timeout=5)
            except Full:
                logger.error(f"[BufferProxy] 队列满, 指令 {tag} 未送达")
                return False
            if not self._ack.wait(timeout):
                logger.warning(
                    f"[BufferProxy] 指令 {tag} ack 超时 {timeout:.0f}s "
                    f"(pid={self._proc.pid})"
                )
                return False
        return True

    def _read_state(self) -> Dict:
        try:
            with open(self._state_path) as f:
                return json.load(f)
        except Exception:
            return {}
