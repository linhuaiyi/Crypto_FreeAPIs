# us-equity-collector — 美股全池日频采集器

> 2026-09-05 立项（用户拍板"简易模式=panel-collector 同款，每天拉取一次"）；
> 可行性探查：`~/quant-system/receipts/20260905-us-equity-data-probe.md`（yfinance 1.7.0 全套实测可行）。
> 骨架克隆 panel-collector（三模式+config 可配+verify 退出码语义），单源 yfinance + 双源池清单，$0 零注册。

## 三模式

```bash
python3 us-equity-collector/launch.py daily    # 日频防过期（池刷新→日线增量→earnings→fundamentals→news）；cron 挂这个
python3 us-equity-collector/launch.py backfill [--symbols AAPL,MSFT]   # 全池全史日K(period=max)+全量 fundamentals/earnings
python3 us-equity-collector/launch.py verify   # 自校验：当日文件存在性+行数下限+池数量核对，JSON 摘要，退出码 1=不健康
```

测试参数（验收冒烟用，生产不用）：

```bash
python3 us-equity-collector/launch.py daily --symbols AAPL,MSFT,BRK.B,KO,XOM   # 显式列表（点号制/横线制皆可）
python3 us-equity-collector/launch.py daily --limit 5                          # 池截断前 N 只
python3 us-equity-collector/launch.py verify --symbols AAPL,MSFT               # 与 daily 同参验产物
```

带 `--symbols`/`--limit` 即测试模式：跳过池刷新与内嵌 verify，行数下限降为 `verify.symbol_mode_min_rows`。

## 数据类型 × 数据源

| slot | 文件 | 源 | 说明 |
|---|---|---|---|
| pool | `US_EQUITY_pool_YYYYMMDD.parquet` | NASDAQ Trader SymDir（nasdaqlisted+otherlisted 管道文本）+ Wikipedia S&P500 | 双源合并去重；ETF/Test Issue 过滤；净普通股粗筛（探查口径 7499 只量级） |
| ohlcv | `US_EQUITY_ohlcv_YYYYMMDD.parquet` | yfinance `yf.download`（线程批采，分批≤50、批间 sleep） | daily=近 `daily_lookback_days` 窗全池行；backfill=全史单文件逐批 row-group 追加 |
| earnings | `US_EQUITY_earnings_YYYYMMDD.parquet` | `Ticker.get_earnings_dates(limit=8)` | est/actual/surprise%；limit=请求下限，Yahoo 实测返回约 25 期（探查口径一致） |
| fundamentals | `US_EQUITY_fundamentals_YYYYMMDD.parquet` | `Ticker.get_info()` 快照 | 时点横截面（白名单 camelCase 字段，config 可配） |
| news | `US_EQUITY_news_YYYYMMDD.parquet` | `Ticker.get_news(count=5)` | 近端条目；⚠ 无历史档案 |

## 数据字典（v1 schema）

**US_EQUITY_ohlcv_*.parquet**（长表，行=symbol×交易日）

| 列 | 类型 | 口径 |
|---|---|---|
| symbol | str | canonical 交易所原生符号，**点号制**（BRK.B），大写 |
| trade_date | datetime64[ns] | ET（America/New_York）交易日历日 00:00 |
| open/high/low/close | float64 | ⭐ **auto_adjust=True 口径**：分红再投资+拆分复权序列（close 即复权价，无独立 adj_close 列） |
| volume | float64 | 股数 |

- daily 默认丢弃 ET 当日盘中未收行（`include_today: false`）；文件重跑幂等（旧当日文件并入去重 keep='last'）；湖侧入湖按 (symbol, trade_date) 去重合并。

**US_EQUITY_earnings_*.parquet**：`symbol / earnings_date(ET 日) / eps_estimate / eps_reported / eps_surprise_pct`

**US_EQUITY_fundamentals_*.parquet**：`symbol` + `config.fundamentals.fields` 白名单（yfinance `get_info()` 键为 **camelCase**，1.7.0 实测 187 键可用；时点快照非时序）。

**US_EQUITY_news_*.parquet**：`symbol / published_utc(UTC) / title / publisher / link`

**US_EQUITY_pool_*.parquet**：`symbol(canonical) / yahoo_symbol(横线制) / name / exchange / source / is_sp500`

### 符号翻译层（symbol_translate.py，独立模块）

- **canonical（落盘主键）= 点号制**（NASDAQ Trader/Wikipedia 原生，BRK.B）；**yahoo_symbol = 横线制**（BRK-B，仅作 yfinance 请求键）。
- 净普通股粗筛：符号仅允许 `[A-Z0-9.]`；SymDir 的 `$ + = ^ ~` 后缀（优先股/权证/单位）一律过滤（探查实测 7499 只口径）。
- `--symbols` 输入宽容：`BRK.B` 与 `BRK-B` 等价。

## 时区口径

- 交易日历/earnings_date = **ET**（America/New_York）；news 时间戳 = UTC（pubDate ISO 原样转）。
- daily 落盘/verify 的"当日"以 ET 日为准（美股市场日历）。

## 已知限制（立项确认，非缺陷）

1. **日频 only**：Yahoo 1m 仅 ~8 天/请求（30 天硬顶），本采集器不做日内（如需另立项）。
2. **auto_adjust 口径**：OHLC 为复权序列，事件级 dividends/splits 列 v1 不落（auto_adjust 下 download 不返回；后继可加 `Ticker.dividends` 独立槽）。
3. **基本面深度 4-5 年**：yfinance 仅时点快照+近季财务；长回溯走 SEC EDGAR XBRL（2009+，免密 10req/s 须声明 UA）——湖侧职责，不在本采集器。
4. **news 无历史档案**：仅滚动近端；历史补齐需 GDELT（2017+），未立项。
5. **Yahoo ToS 不授再分发**：内部研究用（与现有加密采集同姿态），不入公开发布物。
6. **yfinance==1.7.0 pin**（`requirements-us-equity.txt`）：其消费 Yahoo 未文档化端点，升级=字段/形状漂移风险，变更须先探查实测。
7. **VPS 出口 IP 对 Yahoo 可达性未测**（红线：开发期不碰 VPS）——部署 dry-run 的前置验证项。
8. earnings/info/news 为逐只请求（~7500 只 × 3 类），全池单轮约 1.5-2 小时（`per_symbol_sleep_sec` 限速）；预算敏感时可 config 关闭 news 槽。
9. **池数量口径**：实测 7114 只（探查粗口径 7499 − 385 只 `ABR$D` 类特殊字符符号）。字符级过滤（仅 `[A-Z0-9.]`）精确排除优先股系列/权证/单位——这些符号 Yahoo 无对应形态，请求必 404；`min_pool_symbols: 6000` 已兼容口径差。

## 落盘与部署位（规划，未部署）

- 落盘：`us-equity-collector/data/US_EQUITY_{slot}_YYYYMMDD.parquet`（对齐 nc 的 `BINANCE_ohlcv_YYYYMMDD.parquet` 每日快照惯例）。
- 部署：`deploy/STACK_MANIFEST.yaml` 已登记（cron 每日一次 + `/opt/Crypto_FreeAPIs/us-equity/` 数据目录）；**立项已批 2026-09-05，部署待 dry-run 逐次批准**（VPS 三层铁律：代码变更=部署逐次批准）。
- 入湖：`raw.us_equity.{ohlcv,fundamentals,earnings,news}` 命名预留（F4 提案流程，湖侧登记）。

## 状态

**development**（2026-09-06 冒烟通过：daily --symbols 5 只 + verify 同参全绿；证据见交付 MANIFEST）。
