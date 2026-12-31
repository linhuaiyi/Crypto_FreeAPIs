# 基于现有生产镜像（nautilus-trader 全依赖环境已就绪，零重建秒级 build）
# 2026-12-31 B-lite: 原 FROM nautilus_ares-binance:latest 已在 12-31 清理中移除（层链由 crypto-nc:20260916p
# 完整继承）；改从已验证生产镜像起建，COPY 覆盖脚本层。
FROM crypto-nc:20260916p

# 仅覆盖采集器为落盘版 + 注入日合并脚本
COPY scripts/production_collector_disk.py /app/scripts/production_collector_disk.py
COPY bin/merge_daily.py /app/merge_daily.py
# r11 20260911n：writers 磁盘spill溢出区（主队列满→批落盘备用队列零丢弃，worker空闲期回放）
# +release_unused 归还脏页+memwatch（rss/queue/spill 水位）；本层含 HEAD schema 守卫等既定同步
# 2026-12-31: writers 源改为仓库 ares/data/writers.py 快照（含 12-08 trade 校验加固，l2_book 路径不变；
# B-lite 沙箱以此版本验证）。writers_20260911.py 保留为历史。
COPY writers.py /app/ares/data/writers.py

RUN mkdir -p /app/data/production /app/data/archive

CMD ["python", "scripts/production_collector_disk.py"]
