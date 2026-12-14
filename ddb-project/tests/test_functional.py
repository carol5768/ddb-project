# -*- coding: utf-8 -*-
"""功能测试：基本读写、删除、多数派可用、重启追赶（对应报告表 4-2 T1–T5）。"""

import os
import sys
import time
import shutil

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.raft import RaftCluster

SEED = 20261210


def _cluster(name, n=5):
    d = os.path.join("data", "test_" + name)
    if os.path.exists(d):
        shutil.rmtree(d)
    return RaftCluster(n=n, data_dir=d, seed=SEED)


def test_put_get():
    c = _cluster("putget")
    c.start()
    try:
        assert c.put("a", "1")
        assert c.get("a") == "1"
        print("T1 put/get  replication 读写一致：PASS")
    finally:
        c.stop()


def test_delete():
    c = _cluster("delete")
    c.start()
    try:
        c.put("b", "2")
        assert c.delete("b")
        assert c.get("b") is None
        print("T2 delete 墓碑删除：PASS")
    finally:
        c.stop()


def test_majority_available():
    c = _cluster("majority")
    c.start()
    try:
        c.put("x", "1")
        c.kill_node(3)
        c.kill_node(4)  # 剩 3 节点，仍为多数派
        assert c.put("y", "2")
        assert c.get("y") == "2"
        print("T3 杀掉两节点后多数派仍可写：PASS")
    finally:
        c.stop()


def test_restart_catchup():
    c = _cluster("restart")
    c.start()
    try:
        for i in range(20):
            c.put("r%d" % i, "v%d" % i)
        c.kill_node(2)
        c.restart_node(2)
        time.sleep(1.0)
        assert c.nodes[2].state_machine.snapshot() == c.leader().state_machine.snapshot()
        print("T4 重启节点从持久化日志追赶：PASS")
    finally:
        c.stop()


def main():
    test_put_get()
    test_delete()
    test_majority_available()
    test_restart_catchup()
    print("功能测试全部通过。")


if __name__ == "__main__":
    main()
