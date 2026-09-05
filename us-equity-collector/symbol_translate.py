#!/usr/bin/env python3
"""符号翻译层 — canonical（交易所原生点号制）↔ yahoo（横线制）。

背景（探查实测 receipts/20260905-us-equity-data-probe.md）：
  NASDAQ Trader SymDir 与 Wikipedia S&P500 的类股符号用点号制（BRK.B / BF.B），
  Yahoo（yfinance）用横线制（BRK-B / BF-B）——两者必须经本层翻译，直连必 404/空返回。

canonical 口径（本采集器落盘主键）：交易所原生符号，大写，类股分隔=点号（BRK.B）。
yahoo_symbol：仅作 yfinance 请求键与外发接口使用。

净普通股粗筛口径（对齐探查 7499 只）：
  符号仅允许 [A-Z0-9.]（字母数字+类股点号）；SymDir 中 $ + = ^ ~ 等后缀字符
  代表优先股/权证/单位/份额类（NASDAQ Trader 符号规则），一律过滤。
"""

from __future__ import annotations


def normalize_symbol(sym: str) -> str:
    """规范：去空白、大写。"""
    return str(sym).strip().upper()


def is_plain_common_symbol(sym: str) -> bool:
    """净普通股符号判定：字母开头 + 仅含 [A-Z0-9.]。"""
    s = normalize_symbol(sym)
    if not s or not s[0].isalpha():
        return False
    return all(ch.isalnum() or ch == "." for ch in s)


def to_yahoo_symbol(sym: str) -> str:
    """canonical → yahoo：BRK.B → BRK-B（点号→横线）。"""
    return normalize_symbol(sym).replace(".", "-")


def from_yahoo_symbol(sym: str) -> str:
    """yahoo → canonical：BRK-B → BRK-B 输入宽容（反向翻译供 --symbols 输入匹配）。"""
    return normalize_symbol(sym).replace("-", ".")
