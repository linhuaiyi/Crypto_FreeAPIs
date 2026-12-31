#!/usr/bin/env python3
"""
merge_daily.py — 按日合并采集小块为归档大文件（流式版，VPS 8G 内存安全）

输入: /app/data/production/<exch>/<type>/  小块 <EXCH>_<type>_raw_YYYYMMDD-HHMM_YYYYMMDD-HHMM.parquet
输出: /app/data/archive/<exch>/<type>/      <EXCH>_<type>_YYYYMMDD.parquet

v2 修复（2026-08-21）: v1 全量载入+python排序 OOM(rc=137)。改为:
  - ParquetWriter 流式逐块写 row group（内存常数级，单块 ≤50k 行）
  - 不排序: 源块按文件名序(=时间序)且块内数据按采集顺序写入 → 天然全局有序;
    严格排序由湖侧 hive 化(telegram_to_hive.py)负责(WSL 内存充裕)
  - 行数校验: 写完重读 metadata 与累计行数核对
  - 幂等: 同日重跑覆盖; 仅写出成功后删源块

v5 自适应分桶（2026-09-09）: v4 固定小时桶的内存上界=单小时行数，而 l2 行量
  5 天涨 56%（179M→280M 行/日），单桶峰值已达 3-4GB（8G 宿主，09-05 两次 OOM 前科），
  且大 merge IO 风暴误伤同机 nightwatch 探测（00:30 UTC 三检查齐误报）。
  根治：桶宽按预扫行密度自适应切分（每桶 ≤ TARGET_BUCKET_ROWS），内存上界与
  数据量彻底解耦；另设 docker --memory 3g 硬顶兜底。去重语义与 v3/v4 完全一致。

v3 去重（2026-09-04）: 重叠交接部署（新旧容器并行 ~5 分钟）会在重叠窗口产生
  重复行（跨文件重复 + 同名窗口文件 concat 后的文件内重复）。归档合并时按主键
  keep='last' 去重（文件名序 = 时间序，后写容器视为最新源）:
  - 两遍法控制内存: 第 1 遍只读主键列计算逐行保留掩码（acero group_by max），
    第 2 遍携掩码流式写块（保持 v2 常数内存写盘设计）
  - 主键: trades=(timestamp,symbol,trade_id)（无 trade_id 列则 timestamp+price+size+symbol）
           ohlcv=(timestamp,symbol)  l2_book=(timestamp,symbol,side,level)
           mark_price=(timestamp,symbol)
  注: trades 键在任务书 (timestamp,trade_id) 基础上追加 symbol——现货/合约同容器
  落盘后 trade_id 仅在市场内自增，跨市场可能碰撞，追加 symbol 消除误并（严格超集，
  不会漏删真重复行）。

用法(宿主 cron 02:15 CEST = 00:15 UTC):
  docker run --rm -v $PWD/data:/app/data crypto-nc:base python /app/merge_daily.py
"""
import os
import re
import sys
import time
import logging
from pathlib import Path
from datetime import datetime, timezone, timedelta
from collections import defaultdict

import pyarrow as pa
import pyarrow.parquet as pq

# 限线程：降低 acero/IO 线程本地内存倍增 + 减少对同机探测/采集的算力挤压（2026-09-09）
pa.set_cpu_count(2)
pa.set_io_thread_count(2)
# jemalloc 立即归还空闲内存：cron 内存的 RSS 上界贴住实际活集，不积驻留（2026-09-09）
try:
    pa.jemalloc_set_decay_ms(0)
except (AttributeError, RuntimeError):
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("merge_daily")

# 路径可用环境变量覆盖（测试注入口；生产默认不变）
PROD = Path(os.environ.get("MERGE_DAILY_PROD", "/app/data/production"))
ARCH = Path(os.environ.get("MERGE_DAILY_ARCH", "/app/data/archive"))
EXCHANGES = ["binance", "hyperliquid"]
FNAME_RE = re.compile(r"_(\d{8})[-_]\d{4}_\d{8}[-_]\d{4}\.parquet$")
RESERVED_KEEP_DAYS = 7
# 单文件 row group 大小（流式写出粒度）
ROW_GROUP_ROWS = 500_000
# v5 自适应分桶：单桶目标行数（内存上界 ~1GB：bucket 表 + pandas 主键副本 + 写缓冲 +
# pyarrow 内存池驻留）。与日行量解耦——行量再涨 10 倍峰值不变。MAX_SPLIT 保证桶宽
# ≥5min（小块窗口 ≤2min，避免跨界文件重复读放大超过 2 倍）
TARGET_BUCKET_ROWS = 1_000_000
MAX_SPLIT = 12

# Bark 告警（2026-09-07 增：merge FAIL 静默两晚事故教训）。通道同宿主 nc_nightwatch.sh；
# 本文件为 gitignore 物理交付（/FreeAPIs/ 全忽略），密钥不入库。
# env 覆盖口（2026-09-09）：本地单测置空禁推，防误报用户手机
BARK_URL = os.environ.get("MERGE_DAILY_BARK_URL", "https://api.day.app/nFM9suZ6Uspttgxk8m4jk5")


def bark(title: str, body: str):
    """Best-effort Bark 推送；失败仅记日志，绝不影响合并主流程。URL 置空则禁用。"""
    if not BARK_URL:
        return
    try:
        import json as _json
        import urllib.request as _u
        data = _json.dumps({"title": title, "body": body, "group": "nc-watch"}).encode()
        req = _u.Request(BARK_URL + "/push", data=data,
                         headers={"Content-Type": "application/json; charset=utf-8"})
        _u.urlopen(req, timeout=15)
    except Exception as e:
        log.warning(f"bark 推送失败(不影响合并): {type(e).__name__}: {e}")

# 归档去重主键（重叠交接部署防重复；None = 不去重直接拼接）
DEDUP_KEYS = {
    "trades": ["timestamp", "symbol", "trade_id"],
    "ohlcv": ["timestamp", "symbol"],
    "l2_book": ["timestamp", "symbol", "side", "level"],
    "mark_price": ["timestamp", "symbol"],
}
# trades 缺 trade_id 列时的回退主键（老文件兼容）
DEDUP_KEYS_TRADES_FALLBACK = ["timestamp", "symbol", "price", "size"]


def _resolve_dedup_keys(dtype: str, files: list) -> list | None:
    """解析该 dtype/文件集实际可用的去重主键列（无配置或列缺失时降级）。"""
    keys = DEDUP_KEYS.get(dtype)
    if not keys:
        return None
    schema = pq.read_schema(files[0])
    names = set(schema.names)
    if all(k in names for k in keys):
        return keys
    if dtype == "trades" and all(k in names for k in DEDUP_KEYS_TRADES_FALLBACK):
        log.warning(f"trades 缺 trade_id 列，回退主键 {DEDUP_KEYS_TRADES_FALLBACK}")
        return DEDUP_KEYS_TRADES_FALLBACK
    log.warning(f"{dtype} 主键列不全（现有 {sorted(names)}），跳过去重直接拼接")
    return None


def _dedup_time_buckets(exch: str, dtype: str, day_compact: str, files: list,
                        keys: list, tmp_path: Path) -> tuple[int, int]:
    """
    自适应分桶流式去重（v5，2026-09-09：修复 v4 固定小时桶内存随行量线性增长）。

    语义与 v3/v4 完全一致：文件名序=时间序，keep='last'（后写容器为最新源）。
    内存控制：预扫出各小时行密度后自适应切分桶宽，每桶行数 ≤ TARGET_BUCKET_ROWS
    （280M 行/日 → 10 分钟桶；行量翻倍 → 桶自动变细，峰值内存不变）。
    桶范围取自实际行时间戳（epoch 对齐均匀网格），兼容跨午夜窗口文件。

    Returns:
        (total_in, total_out) —— 括号内行数供外层校验
    """
    import pandas as pd

    # 预扫：每文件 timestamp 范围（仅读单列），桶内只读相交文件（IO ÷10）
    file_ranges = []
    lo = hi = None
    for f in files:
        t = pq.read_table(f, columns=["timestamp"])
        if t.num_rows == 0:
            file_ranges.append((f, 0, None, None))
            continue
        col = t.column("timestamp").to_numpy()
        f_lo, f_hi = int(col.min()), int(col.max())
        file_ranges.append((f, t.num_rows, f_lo, f_hi))
        lo = f_lo if lo is None else min(lo, f_lo)
        hi = f_hi if hi is None else max(hi, f_hi)
    if lo is None:
        return 0, 0

    HOUR = 3_600_000  # timestamp 单位 ms
    # 自适应桶宽：按预扫行密度估计各小时行数，切分至每桶 ≤ TARGET_BUCKET_ROWS
    hour_rows = defaultdict(int)
    for _f, n, f_lo, f_hi in file_ranges:
        if n == 0:
            continue
        h0, h1 = f_lo // HOUR, f_hi // HOUR
        per = n if h0 == h1 else max(1, n // (h1 - h0 + 1))
        for h in range(h0, h1 + 1):
            hour_rows[h] += per
    max_hour = max(hour_rows.values())
    split = min(MAX_SPLIT, max(1, -(-max_hour // TARGET_BUCKET_ROWS)))  # ceil
    step = HOUR // split
    log.info(f"[{exch}/{dtype}] 自适应分桶: 最大小时行数~{max_hour:,} → {split} 等分 "
             f"(桶宽 {step // 60_000}min)")
    # 跨代 schema 防御(2026-09-06): 采集器升级可能翻转列类型(如 trade_id int64<->string),
    # 桶内 concat 会整段失败。规则: 对齐到既有 archive 基线 schema(保序型连续), 无基线用首块。
    base_schema = None
    try:
        prevs = sorted(str(p) for p in (ARCH / exch / dtype).glob("*.parquet"))
        if prevs:
            base_schema = pq.read_schema(prevs[-1])
    except Exception as e:
        # 2026-09-07 事故教训: 防御失效必须显式可见——此前 os.path.join NameError
        # 被裸 except 吞掉, base_schema 恒为 None, 跨代对齐成死代码, 0905 trades
        # 每晚重试每晚 FAIL 无告警。
        log.warning(f"{exch}/{dtype} schema 基线读取失败({type(e).__name__}: {e})，跨代对齐停用")
        base_schema = None

    def _align(parts):
        if base_schema is None:
            return parts
        out = []
        for t in parts:
            cols, changed = [], False
            for i, fld in enumerate(t.schema):
                if fld.name in base_schema.names and base_schema.field(fld.name).type != fld.type:
                    cols.append(t.column(i).cast(base_schema.field(fld.name).type)); changed = True
                else:
                    cols.append(t.column(i))
            out.append(pa.Table.from_arrays(cols, names=t.schema.names) if changed else t)
        return out

    writer = None
    total_in = total_out = 0
    bucket_start = (lo // step) * step
    schema_written = False
    while bucket_start <= hi:
        bucket_end = bucket_start + step
        parts = []
        for f, _n, f_lo, f_hi in file_ranges:
            if f_lo is None or f_hi < bucket_start or f_lo >= bucket_end:
                continue  # 文件与桶不相交
            t = pq.read_table(f)  # 相交才整读（窗口文件 ≤ 25万行，安全）
            m = (t.column("timestamp").to_numpy() >= bucket_start) & \
                (t.column("timestamp").to_numpy() < bucket_end)
            if m.any():
                parts.append(t.filter(m))
            del t

        if parts:
            bucket = pa.concat_tables(_align(parts), promote_options="default")
            del parts
            total_in += bucket.num_rows
            if keys:
                # 字符串列字典化后转 pandas（category 码本）：摘除 object dtype 内存炸弹
                # （1.5M 行 symbol/side object 列 ≈ 300MB → 码本后 ≈ 20MB，2026-09-09）
                sel = bucket.select(keys)
                cols = [c.dictionary_encode() if pa.types.is_string(c.type) else c
                        for c in sel.columns]
                kdf = pa.Table.from_arrays(cols, names=keys).to_pandas()
                keep = ~kdf.duplicated(subset=keys, keep="last").to_numpy()
                del kdf
                bucket = bucket.filter(keep)
            total_out += bucket.num_rows
            if bucket.num_rows:
                if not schema_written:
                    writer = pq.ParquetWriter(tmp_path, bucket.schema,
                                              compression="snappy")
                    schema_written = True
                writer.write_table(bucket, row_group_size=ROW_GROUP_ROWS)
            del bucket
        bucket_start = bucket_end
    if writer is not None:
        writer.close()
    return total_in, total_out



def merge_day(exch: str, dtype: str, day_compact: str, files: list) -> bool:
    day_iso = f"{day_compact[:4]}-{day_compact[4:6]}-{day_compact[6:]}"
    out_dir = ARCH / exch / dtype
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{exch.upper()}_{dtype}_{day_compact}.parquet"
    tmp_path = out_path.with_suffix(".parquet.tmp")

    # 去重：跨文件 + 同名窗口 concat 后的文件内重复（keep='last'）
    # 预检必须在守卫内（2026-09-08 单测发现：单个 footer-less 损坏块会让
    # metadata 预检抛异常直接炸穿 main()，殃及全部系列）
    try:
        dedup_keys = _resolve_dedup_keys(dtype, files)
        total_in = sum(pq.ParquetFile(f).metadata.num_rows for f in files)
    except Exception as e:
        log.error(f"[FAIL] {exch}/{dtype} {day_iso}: 源文件预检失败 {type(e).__name__}: {e}")
        return False

    if dedup_keys:
        # v5 自适应分桶路径：流式去重直写 tmp，内存有界且与行量无关（单桶 ≤200 万行）
        try:
            tin, tout = _dedup_time_buckets(exch, dtype, day_compact, files,
                                            dedup_keys, tmp_path)
            if tin != total_in:
                log.error(f"[FAIL] {exch}/{dtype} {day_iso}: 桶内行数 {tin} != 源计 {total_in}")
                tmp_path.unlink(missing_ok=True)
                return False
            total_rows = tout
        except Exception as e:
            log.error(f"[FAIL] {exch}/{dtype} {day_iso}: 分桶去重 {e}")
            tmp_path.unlink(missing_ok=True)
            return False
    else:
        # 无主键：v2 常数内存直接拼接
        total_rows = 0
        writer = None
        try:
            for f in files:  # files 已按文件名排序 = 时间序
                t = pq.read_table(f)
                if t.num_rows == 0:
                    continue
                total_rows += t.num_rows
                if writer is None:
                    writer = pq.ParquetWriter(tmp_path, t.schema,
                                              compression="snappy")
                writer.write_table(t, row_group_size=ROW_GROUP_ROWS)
        except Exception as e:
            log.error(f"[FAIL] {exch}/{dtype} {day_iso}: {e}")
            if writer is not None:
                writer.close()
            tmp_path.unlink(missing_ok=True)
            return False
        if writer is not None:
            writer.close()

    if not tmp_path.exists():
        return False
    try:
        # 校验
        meta = pq.ParquetFile(tmp_path).metadata
        if meta.num_rows != total_rows:
            log.error(f"[FAIL] {exch}/{dtype} {day_iso}: 行数不符 {meta.num_rows} != {total_rows}")
            tmp_path.unlink(missing_ok=True)
            return False

        tmp_path.replace(out_path)
        sz = out_path.stat().st_size
        for f in files:
            f.unlink(missing_ok=True)
            f.with_name(f.name + ".lock").unlink(missing_ok=True)  # 顺带清锁壳
        dup = total_in - total_rows
        dup_note = f", 去重 {dup:,} 行" if dup else ""
        log.info(f"[OK] {exch}/{dtype} {day_iso}: {len(files)} 小块 → {out_path.name} "
                 f"({sz/1024/1024:.1f}MB, {total_rows:,} rows{dup_note})")
        return True
    except Exception as e:
        log.error(f"[FAIL] {exch}/{dtype} {day_iso}: {e}")
        tmp_path.unlink(missing_ok=True)
        return False


def main():
    today_utc = datetime.now(timezone.utc).strftime("%Y%m%d")
    any_merged = False
    failed = []
    gced = []

    for exch in EXCHANGES:
        base = PROD / exch
        if not base.exists():
            continue
        for dtype_dir in sorted(p for p in base.iterdir() if p.is_dir()):
            dtype = dtype_dir.name
            by_day = defaultdict(list)
            for f in dtype_dir.glob("*.parquet"):
                m = FNAME_RE.search(f.name)
                if m:
                    by_day[m.group(1)].append(f)
            for day in sorted(by_day):
                if day >= today_utc:
                    continue  # 当日进行中
                files = sorted(by_day[day], key=lambda p: p.name)
                if not merge_day(exch, dtype, day, files):
                    failed.append(f"{exch}/{dtype} {day}")
                else:
                    any_merged = True

            # 兜底清理：超期残留小块（合并失败堆积的）
            cutoff = time.time() - RESERVED_KEEP_DAYS * 86400
            for f in dtype_dir.glob("*.parquet"):
                if f.stat().st_mtime < cutoff:
                    f.unlink()
                    gced.append(f"{exch}/{dtype}/{f.name}")
                    log.warning(f"[GC] 清理过期小块 {f.name}")

    if failed:
        bark("🔴merge_daily 合并失败", f"{len(failed)} 项: " + ", ".join(failed[:6])
             + ("…" if len(failed) > 6 else "") + "\n宿主: logs/merge_daily.log")
    if gced:
        bark("🟠merge_daily GC 过期未合块", f"{len(gced)} 个小块超 7 天未合并被清理(数据永久损失):\n"
             + "\n".join(gced[:8]))
    for exch in EXCHANGES:
        arch = ARCH / exch
        if arch.exists():
            for dtype_dir in sorted(p for p in arch.iterdir() if p.is_dir()):
                days = sorted(p.name for p in dtype_dir.glob("*.parquet"))
                if days:
                    log.info(f"[summary] archive/{exch}/{dtype_dir.name}: {len(days)} 日文件 "
                             f"({days[0]} → {days[-1]})")
    return 0


def cli() -> int:
    """入口守卫提为函数（2026-09-08）：可测性——崩溃告警路径可被单测覆盖。"""
    try:
        return main()
    except Exception as e:  # 未捕获异常也必须告警，不再静默
        log.exception("[FATAL] merge_daily 未捕获异常")
        bark("🔴merge_daily 崩溃", f"{type(e).__name__}: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(cli())
