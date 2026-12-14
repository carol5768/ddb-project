# -*- coding: utf-8 -*-
"""
run.py —— 唯一入口。

用法：
    python run.py --demo              # 脚本化演示：正常读写 + 一轮故障巡视
    python run.py --exp E1            # 只跑 E1 破坏实验
    python run.py --exp all           # 跑全部 E1–E5，输出汇总表
    python run.py --test              # 运行功能测试用例
"""

import argparse
import os
import sys
import time
import json

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from src.raft import RaftCluster
from src import experiments


def demo():
    print("=" * 60)
    print("演示：5 节点 Raft 复制 KV 存储 + 一致性验证器")
    print("=" * 60)
    cluster = RaftCluster(n=5, data_dir="data/demo", seed=experiments.SEED)
    cluster.start()
    try:
        leader = cluster.leader()
        print("[1] 已选出 Leader：节点 %s，任期 %d" % (leader.node_id, leader.current_term))

        cluster.put("greeting", "hello-raft")
        cluster.put("counter", "1")
        print("[2] 写入 greeting / counter，线性一致读 greeting =", cluster.get("greeting"))

        # 并发读写小巡视
        for i in range(20):
            cluster.put("key%d" % i, "val%d" % i)
        ok = sum(1 for i in range(20) if cluster.get("key%d" % i) == "val%d" % i)
        print("[3] 20 条并发写入后可读：%d/20" % ok)

        print("[4] 杀死当前 Leader，观察重新选举 …")
        old = cluster.leader().node_id
        t0 = time.monotonic()
        cluster.kill_node(old)
        while time.monotonic() - t0 < 5:
            ld = cluster.leader()
            if ld and ld.node_id != old:
                print("    新 Leader：节点 %s，耗时 %.3f s" % (ld.node_id, time.monotonic() - t0))
                break
            time.sleep(0.02)

        print("[5] 调用验证器对内置历史做线性一致性 / 依赖环 / 不变量检查 …")
        res = experiments.e5_validator()
        print("    验证器结果：", json.dumps(res, ensure_ascii=False))
        print("演示结束。证据见 evidence/ 目录。")
    finally:
        cluster.stop()


def run_exp(name):
    if name == "all":
        summary = experiments.run_all()
    else:
        summary = {name: experiments.EXPERIMENTS[name]()}
    print("=" * 60)
    print("实验汇总")
    print("=" * 60)
    for eid, res in summary.items():
        print("%s  %s" % (eid, json.dumps(res, ensure_ascii=False)))


def run_tests():
    from tests import test_functional, test_validator
    test_functional.main()
    test_validator.main()


def main():
    parser = argparse.ArgumentParser(description="分布式数据库大作业入口")
    parser.add_argument("--demo", action="store_true", help="脚本化演示")
    parser.add_argument("--exp", default=None, help="E1/E2/E3/E4/E5/all")
    parser.add_argument("--test", action="store_true", help="运行测试")
    parser.add_argument("--benchmark", action="store_true", help="性能基准测量")
    args = parser.parse_args()

    if args.demo:
        demo()
    elif args.exp:
        run_exp(args.exp)
    elif args.benchmark:
        print(experiments.benchmark())
    elif args.test:
        run_tests()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
