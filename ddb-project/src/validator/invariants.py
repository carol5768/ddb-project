# -*- coding: utf-8 -*-
"""
invariants.py —— 业务不变量检查（方向四）

- 转账总额守恒：所有账户余额之和在事务提交前后保持不变；
- 库存非负：任一商品库存不得小于 0。
"""

from typing import Dict, List


def check_transfer_conservation(initial_total: float,
                                final_balances: Dict[str, float]) -> tuple:
    """返回 (是否守恒, 差额)。"""
    final_total = sum(final_balances.values())
    diff = round(final_total - initial_total, 6)
    return abs(diff) < 1e-6, diff


def check_inventory_nonnegative(items: Dict[str, int]) -> tuple:
    """返回 (是否全部非负, 违规商品列表)。"""
    bad = [k for k, v in items.items() if v < 0]
    return len(bad) == 0, bad
