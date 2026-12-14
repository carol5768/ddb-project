# -*- coding: utf-8 -*-
"""
transport.py —— 节点间消息通道（方向一）

设计说明：
- 用单进程内多线程模拟多节点，节点之间不直接调用方法，而是通过 Network 投递
  可 JSON 序列化的字典消息，便于以后替换成 HTTP / TCP 套接字。
- Network 支持三类可注入的故障：丢包 loss、网络分区 partitions、消息延迟 delay，
  供第 4 章破坏实验使用。
- 本模块只负责“投递”，不解释消息内容；消息格式见 raft.py。
"""

import queue
import random
import threading


class Network:
    """节点间消息总线。

    :param node_ids: 节点 id 列表
    :param loss: 丢包概率，0.0 表示不丢包
    :param delay: 消息投递的固定延迟（秒），本原型按同步入队处理，延迟仅记录在案
    :param seed: 随机种子，保证实验可复现
    """

    def __init__(self, node_ids, loss=0.0, delay=0.0, seed=20261210):
        self.node_ids = list(node_ids)
        self.loss = loss
        self.delay = delay
        self.rng = random.Random(seed)
        self.inboxes = {nid: queue.Queue() for nid in self.node_ids}
        self.nodes = {}  # id -> RaftNode 实例，由 cluster 注册
        # partitions: 若干个集合，分属不同集合的节点之间消息被丢弃
        self.partitions = []
        self.lock = threading.Lock()
        # 消息计数，供实验观测
        self.sent = {nid: 0 for nid in self.node_ids}
        self.dropped = {nid: 0 for nid in self.node_ids}

    def register(self, node):
        self.nodes[node.node_id] = node

    def set_partition(self, group_a, group_b):
        """把集群切成两组：group_a 与 group_b 之间不通，组内正常。"""
        with self.lock:
            self.partitions = [set(group_a), set(group_b)]

    def heal(self):
        """恢复网络分区。"""
        with self.lock:
            self.partitions = []

    def _is_partitioned(self, src, dst):
        if not self.partitions:
            return False
        for group in self.partitions:
            if src in group:
                return not any(dst in g for g in self.partitions if dst in g)
        return False

    def send(self, src, dst, msg):
        """投递一条消息。消息必须是可 JSON 序列化的字典。"""
        if dst not in self.inboxes:
            return
        with self.lock:
            if self._is_partitioned(src, dst):
                self.dropped[src] += 1
                return
            if self.loss > 0 and self.rng.random() < self.loss:
                self.dropped[src] += 1
                return
        msg = dict(msg)
        msg["_src"] = src
        self.inboxes[dst].put(msg)
        self.sent[src] += 1

    def poll(self, dst, timeout):
        """节点线程拉取一条消息，超时返回 None。"""
        try:
            return self.inboxes[dst].get(timeout=timeout)
        except queue.Empty:
            return None

    def snapshot(self):
        return {
            "sent": dict(self.sent),
            "dropped": dict(self.dropped),
            "partitions": [list(g) for g in self.partitions],
        }
