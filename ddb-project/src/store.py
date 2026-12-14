# -*- coding: utf-8 -*-
"""
store.py —— 状态机与持久化（方向一）

- StateMachine：把已提交的日志命令应用到 KV 状态机，只暴露 put / delete / get。
- PersistentStore：负责任期、投票记录与日志的落盘与重启恢复，
  文件为 JSON，路径 data/node_<id>/state.json。
"""

import json
import os
import threading


class StateMachine:
    """键值状态机：应用命令后得到的确定性结果。"""

    def __init__(self):
        self.data = {}
        self.lock = threading.Lock()

    def apply_command(self, command):
        """应用一条已提交命令。command: {'op': 'put'|'delete', ...}"""
        op = command.get("op")
        with self.lock:
            if op == "put":
                self.data[command["key"]] = command["value"]
            elif op == "delete":
                self.data.pop(command["key"], None)
            else:
                raise ValueError("未知命令: %s" % op)

    def get(self, key):
        with self.lock:
            return self.data.get(key)

    def keys(self):
        with self.lock:
            return list(self.data.keys())

    def snapshot(self):
        with self.lock:
            return dict(self.data)

    def restore(self, snap):
        with self.lock:
            self.data = dict(snap)


class PersistentStore:
    """任期 / 投票 / 日志的持久化存储。

    Raft 要求：currentTerm、votedFor、log 在响应选举请求或追加日志后立即落盘，
    节点崩溃重启后必须能够恢复。
    """

    def __init__(self, node_id, data_dir):
        self.node_id = node_id
        self.dir = os.path.join(data_dir, "node_%s" % node_id)
        os.makedirs(self.dir, exist_ok=True)
        self.path = os.path.join(self.dir, "state.json")
        self.lock = threading.Lock()

    def save(self, current_term, voted_for, log):
        """把易失状态持久化到 JSON 文件。

        :param log: [Entry, ...] 列表
        """
        with self.lock:
            payload = {
                "current_term": current_term,
                "voted_for": voted_for,
                "log": [
                    {"term": e.term, "index": e.index, "command": e.command}
                    for e in log
                ],
            }
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.path)  # 原子替换，避免写一半崩溃留下坏文件

    def load(self):
        """从磁盘恢复；文件不存在时返回空初始状态。"""
        if not os.path.exists(self.path):
            return 0, None, []
        with self.lock:
            with open(self.path, "r", encoding="utf-8") as f:
                payload = json.load(f)
        from .raft import Entry  # 延迟导入，避免循环依赖

        log = [
            Entry(term=e["term"], index=e["index"], command=e["command"])
            for e in payload.get("log", [])
        ]
        return payload.get("current_term", 0), payload.get("voted_for"), log
