# -*- coding: utf-8 -*-
"""
linearizability.py —— 线性一致性检查器（方向四）

检查对象：寄存器 / 单键 KV 的操作历史。

判定思路：
- 实时先后：操作 A 的返回时刻不晚于操作 B 的调用时刻（A.return <= B.invoke），
  则 A 必须排在 B 前面；
- 为历史找一个线性化序列：写操作按序列入状态机，读操作返回值必须等于
  序列中它之前最近一次写的值（初始状态为 None）；
- 用回溯（backtracking）枚举可行序列，全部被排除即判定不可线性化。

复杂度：最坏情况 O((W+R)!)，适用于演示用的小规模历史（几十条以内）；
大规模场景应改用 Porcupine 类的优化算法或概率化检查。
"""

from typing import List, Optional, Tuple
from .history import Op, group_by_key


def _real_time_before(a: Op, b: Op) -> bool:
    return a.return_time <= b.invoke


def _check_single_key(ops: List[Op]) -> Tuple[bool, Optional[str]]:
    """检查单键历史是否可线性化；返回 (是否通过, 反例说明)。"""
    ops = sorted(ops, key=lambda o: (o.invoke, o.return_time))
    n = len(ops)
    # precedence[i] = 必须排在 i 前面的操作集合
    precedence = {i: set() for i in range(n)}
    for i in range(n):
        for j in range(n):
            if i != j and _real_time_before(ops[i], ops[j]):
                precedence[j].add(i)

    linearized = []
    used = [False] * n

    def last_write_value(prefix: List[int]):
        for idx in reversed(prefix):
            if ops[idx].kind == "write":
                return ops[idx].value
        return None

    def backtrack() -> bool:
        if len(linearized) == n:
            return True
        for i in range(n):
            if used[i]:
                continue
            if not precedence[i].issubset(set(linearized)):
                continue
            op = ops[i]
            if op.kind == "read":
                if last_write_value(linearized) != op.value:
                    continue
            linearized.append(i)
            used[i] = True
            if backtrack():
                return True
            used[i] = False
            linearized.pop()
        return False

    ok = backtrack()
    if ok:
        return True, None
    # 找一个无法被满足的读作为反例线索
    for op in ops:
        if op.kind == "read":
            return False, "读 %s=%s 无法在满足实时顺序的前提下匹配到对应写" % (
                op.key, op.value)
    return False, "历史中存在无法线性化的写操作交错"


def check_linearizable(ops: List[Op]) -> Tuple[bool, Optional[str]]:
    """按键分组逐键检查；多键 KV 历史可线性化当且仅当每个键的子历史可线性化。"""
    by_key = group_by_key(ops)
    for key, sub in by_key.items():
        ok, reason = _check_single_key(sub)
        if not ok:
            return False, "键 %s：%s" % (key, reason)
    return True, None
