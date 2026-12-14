# -*- coding: utf-8 -*-
"""
dependency.py —— 事务依赖图与环检测（方向四）

依赖类型（基于同一键上的操作交错）：
- WW（写写冲突）：T_i 先写 x，T_j 后写 x；
- WR（读写依赖）：T_i 先写 x，T_j 后读 x；
- RW（反依赖）：T_i 先读 x，T_j 后写 x。

边的方向：T_i -> T_j 当且仅当 T_i 的返回时刻不晚于 T_j 的调用时刻。
图中出现环即存在不可串行化的交错。
"""

from collections import defaultdict
from typing import Dict, List, Tuple
from .history import Op


def build_graph(ops: List[Op]) -> Tuple[Dict[str, List[Tuple[str, str, str]]], List[str]]:
    """返回邻接表：graph[T] = [(目标事务, 依赖类型, 键), ...]，以及事务列表。"""
    by_txn: Dict[str, List[Op]] = defaultdict(list)
    for o in ops:
        by_txn[o.txn_id].append(o)
    txns = list(by_txn.keys())

    graph: Dict[str, List[Tuple[str, str, str]]] = {t: [] for t in txns}
    # 按键聚合事务上的操作
    by_key: Dict[str, List[Op]] = defaultdict(list)
    for o in ops:
        by_key[o.key].append(o)

    for key, key_ops in by_key.items():
        writes = [o for o in key_ops if o.kind == "write"]
        reads = [o for o in key_ops if o.kind == "read"]
        # WW
        for a in writes:
            for b in writes:
                if a.txn_id != b.txn_id and a.return_time <= b.invoke:
                    graph[a.txn_id].append((b.txn_id, "WW", key))
        # WR
        for a in writes:
            for b in reads:
                if a.txn_id != b.txn_id and a.return_time <= b.invoke:
                    graph[a.txn_id].append((b.txn_id, "WR", key))
        # RW 反依赖
        for a in reads:
            for b in writes:
                if a.txn_id != b.txn_id and a.return_time <= b.invoke:
                    graph[a.txn_id].append((b.txn_id, "RW", key))
    return graph, txns


def detect_cycle(graph: Dict[str, List[Tuple[str, str, str]]]):
    """DFS 环检测。返回 (是否有环, 环上的边列表)。"""
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {t: WHITE for t in graph}
    cycle_edges: List[Tuple[str, str, str, str]] = []

    def dfs(u: str, stack: List[str]) -> bool:
        color[u] = GRAY
        stack.append(u)
        for v, dep, key in graph[u]:
            if color[v] == WHITE:
                if dfs(v, stack):
                    return True
            elif color[v] == GRAY:
                # 找到环：u -> v，沿栈取出环上节点
                idx = stack.index(v)
                ring = stack[idx:] + [v]
                for k in range(len(ring) - 1):
                    cycle_edges.append((ring[k], ring[k + 1], dep, key))
                return True
        stack.pop()
        color[u] = BLACK
        return False

    for t in graph:
        if color[t] == WHITE:
            if dfs(t, []):
                return True, cycle_edges
    return False, []
