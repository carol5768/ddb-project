# -*- coding: utf-8 -*-
"""验证器测试：正例不误报、反例抓得出、依赖环可定位、不变量成立。"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.validator.history import Op
from src.validator import linearizability, dependency, invariants, selection


def test_positive():
    good = [
        Op("T1", "c1", "x", "write", "a", 0.0, 0.01),
        Op("T1", "c1", "x", "read", "a", 0.02, 0.03),
        Op("T2", "c2", "x", "write", "b", 0.04, 0.05),
        Op("T2", "c2", "x", "read", "b", 0.06, 0.07),
    ]
    ok, why = linearizability.check_linearizable(good)
    assert ok, why
    print("T5 正例历史判定可线性化（不误报）：PASS")


def test_negative():
    bad = [
        Op("T1", "c1", "x", "write", "a", 0.0, 0.01),
        Op("T2", "c2", "x", "write", "b", 0.02, 0.03),
        Op("T3", "c3", "x", "read", "a", 0.04, 0.05),
    ]
    ok, why = linearizability.check_linearizable(bad)
    assert not ok
    print("T6 反例历史被抓出：PASS（%s）" % why)


def test_cycle():
    skew = [
        Op("T1", "c1", "x", "read", 10, 0.0, 0.01),
        Op("T1", "c1", "x", "write", 11, 0.02, 0.03),
        Op("T2", "c2", "x", "read", 10, 0.0, 0.01),
        Op("T2", "c2", "x", "write", 12, 0.02, 0.03),
    ]
    graph, _ = dependency.build_graph(skew)
    has_cycle, edges = dependency.detect_cycle(graph)
    assert has_cycle and edges
    print("T7 依赖环检测并定位边：PASS（%s）" % edges)


def test_invariant():
    conserved, diff = invariants.check_transfer_conservation(1000.0, {"A": 400.0, "B": 600.0})
    assert conserved
    stock_ok, bad = invariants.check_inventory_nonnegative({"apple": 5})
    assert stock_ok
    rows = selection.compare()
    assert rows and rows[0]["score"] >= rows[-1]["score"]
    print("T8 不变量与选型打分：PASS")


def main():
    test_positive()
    test_negative()
    test_cycle()
    test_invariant()
    print("验证器测试全部通过。")


if __name__ == "__main__":
    main()
