# -*- coding: utf-8 -*-
"""
selection.py —— 真实系统六维选型对比（方向四）

对比对象：etcd、Apache ZooKeeper、TiKV。
六个维度：一致性模型、时间延迟、分片能力、复制机制、对外接口、可验证性。
每个维度按 1–5 打分（5 最好），权重可配置；结论可追溯到参考文献，
出处见报告参考文献 [4][5][6][7][8]。
"""

# 维度权重：一致性与复制权重最高，分片与接口次之
WEIGHTS = {
    "consistency": 0.25,
    "latency": 0.15,
    "sharding": 0.20,
    "replication": 0.20,
    "interface": 0.10,
    "verifiability": 0.10,
}

SYSTEMS = {
    "etcd": {
        "consistency": 5,   # Raft 多数派，线性一致读
        "latency": 4,      # 内存态 + 磁盘 WAL，单集群延迟较低
        "sharding": 2,     # 原生不分片，靠租户/前缀隔离
        "replication": 5,  # Raft 复制，自动故障转移
        "interface": 4,    # gRPC / HTTP + watch 事件
        "verifiability": 4,  # 有线性一致性测试与一致性参数可配
        "note": "强一致配置中心 / 元数据存储，Raft 集群 3/5 节点。",
    },
    "ZooKeeper": {
        "consistency": 4,   # ZAB，顺序一致 + 只读近似线性一致
        "latency": 4,
        "sharding": 1,     # 不支持分片
        "replication": 4,  # ZAB 复制，Leader 写、Follower 读
        "interface": 3,    # 原生 TCP 协议，客户端 API 偏底层
        "verifiability": 3,
        "note": "分布式协调服务，临时节点 / Watch 机制是其核心抽象。",
    },
    "TiKV": {
        "consistency": 5,   # Raft 复制 + 事务 Snapshot Isolation / 串行化
        "latency": 3,      # 多副本 + 分片，跨分片事务有额外开销
        "sharding": 5,     # 按 Range 分片，自动分裂与搬迁
        "replication": 5,  # 多副本 Raft 组，Region 级复制
        "interface": 4,    # 原生 KV API / 配合 TiDB 提供 SQL
        "verifiability": 4,
        "note": "分布式 HTAP 存储，面向大规模结构化数据。",
    },
}


def weighted_score(system: dict) -> float:
    total = 0.0
    for dim, w in WEIGHTS.items():
        total += system[dim] * w
    return round(total, 3)


def compare():
    rows = []
    for name, sysinfo in SYSTEMS.items():
        row = {"system": name, "score": weighted_score(sysinfo), "note": sysinfo["note"]}
        for dim in WEIGHTS:
            row[dim] = sysinfo[dim]
        rows.append(row)
    rows.sort(key=lambda r: r["score"], reverse=True)
    return rows


if __name__ == "__main__":
    for r in compare():
        print(r)
