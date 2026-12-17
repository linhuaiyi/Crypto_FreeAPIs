#!/bin/bash
# v2.1 部署（B1 串行，用户 2026-09-04 批准，systemd 瞬态定时器触发 2026-09-04 23:55 UTC）
# 逻辑：优雅停旧(最终flush) → 旧容器改名保留(回滚通道) → 起新 → 90s 验证 → 失败自动回滚 + Bark 通知
LOG=/opt/Crypto_FreeAPIs_v2/deploy_20260905_result.log
BARK="https://api.day.app/nFM9suZ6Uspttgxk8m4jk5"
NEW=crypto-collector:v2.1-20260904a
CUR=crypto-collector-v2
exec >>"$LOG" 2>&1
stamp(){ date -u "+%F %T"; }

notify() {  # $1=标题 $2=正文；key 经参数传入（r1 修复：原 sed 自改文件方案改不了内存中已定义函数）
    python3 - "$1" "$2" "$BARK" << 'PYEOF' >/dev/null 2>&1
import json, sys, urllib.request
payload = json.dumps({"title": sys.argv[1], "body": sys.argv[2], "group": "lake-chain"}).encode()
req = urllib.request.Request(sys.argv[3] + "/push", data=payload,
                             headers={"Content-Type": "application/json; charset=utf-8"})
urllib.request.urlopen(req, timeout=15)
PYEOF
}

echo "── [$(stamp)] v2.1 定时部署开始（B1 串行）──"
echo "[$(stamp)] ① 优雅停旧容器（-t 60，等待最终 flush）"
docker stop -t 60 $CUR
STOP_RC=$?
T0=$(date +%s)
echo "[$(stamp)] 停止完成 rc=$STOP_RC（WS 空窗起点 T0=$T0）"

echo "[$(stamp)] ② 旧容器改名保留为 crypto-collector-v2-old0816（回滚通道）"
docker rename $CUR crypto-collector-v2-old0816

echo "[$(stamp)] ③ 启动新容器（镜像 $NEW）"
docker run -d --name $CUR --restart unless-stopped \
  -v /opt/crypto-v2-data:/app/data \
  -v /opt/crypto-v2-state:/app/deribit-options-data-collector/state \
  -v /opt/Crypto_FreeAPIs/.env:/app/.env:ro \
  $NEW

echo "[$(stamp)] 等待 90 秒后验证…"
sleep 240
RUNNING=$(docker ps --format '{{.Names}}' | grep -cx "$CUR")
NEWFILES=$(find /opt/crypto-v2-data/deribit -name "*.parquet" -newermt "@$T0" 2>/dev/null | wc -l)
READY=$(docker logs --since 3m $CUR 2>&1 | grep -cE "系统启动完成|WS-Bridge.*启动|GreeksProcessor.*启动")
echo "[$(stamp)] 验证: 容器运行=$RUNNING 当日新写文件=$NEWFILES 就绪标记=$READY"

if [ "$RUNNING" = "1" ] && [ "$NEWFILES" -gt 0 ] && [ "$READY" -ge 1 ]; then
  T1=$(date +%s)
  echo "── [$(stamp)] 部署成功 ✓（新容器文件已恢复写入；空窗=T0 起 至新容器订阅就绪，见上方日志时间戳）──"
  notify "🟢v2采集器部署成功" "新容器 $NEW 运行正常
当日文件已恢复写入（新增 $NEWFILES 个）
旧容器保留 crypto-collector-v2-old0816 可回滚
空窗窗口已登记 deploy_20260905_result.log"
else
  echo "── [$(stamp)] 验证失败！自动回滚 ──"
  docker rm -f $CUR 2>/dev/null
  docker rename crypto-collector-v2-old0816 $CUR
  docker start $CUR
  sleep 20
  RB=$(docker ps --format '{{.Names}}' | grep -cx "$CUR")
  notify "🔴v2部署失败已回滚" "验证不通过(运行=$RUNNING 文件=$NEWFILES 就绪=$READY)
旧容器已重启(状态=$RB)，请人工排查 deploy_20260905_result.log"
  echo "[$(stamp)] 回滚完成 旧容器状态=$RB"
fi
