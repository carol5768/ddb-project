# -*- coding: utf-8 -*-
"""
raft.py —— 基于 Raft 的复制键值存储核心（方向一）

实现内容（对应大作业说明方向一必做功能）：
- 节点角色：Follower / Candidate / Leader，任期 currentTerm 管理；
- 选举超时随机化，RequestVote 与多数派投票；
- 基于日志的状态同步：AppendEntries、nextIndex / matchIndex、提交索引推进；
- 跨任期提交规则：旧任期条目不能仅凭副本计数提交，必须随当前任期条目间接提交；
- 线性一致读：ReadIndex（记录提交索引 -> 多数派心跳确认 -> 状态机追上后再读）；
- 任期、投票记录、日志持久化到磁盘，节点重启后可恢复；
- 客户端 put / get / delete。

线程模型：每个节点两条线程——
- dispatcher：从网络信箱取消息并处理（投票、追加日志、RPC 响应）；
- maintainer：按选举 / 心跳定时器触发选举与心跳，RPC 等待期间不持有锁。
本原型用单进程多线程模拟多节点，协议行为与真实 Raft 一致，网络栈性能不是观测对象。
"""

import threading
import time
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional

from .transport import Network
from .store import StateMachine, PersistentStore

FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"


class NotLeaderError(Exception):
    """客户端请求到达非 Leader 时抛出，附带当前已知 Leader。"""

    def __init__(self, leader_id):
        self.leader_id = leader_id
        super().__init__("not leader, leader=%s" % leader_id)


@dataclass
class Entry:
    """日志条目。index 从 1 开始，index=0 作为哨兵。"""

    term: int
    index: int
    command: dict


class RaftNode:
    """单个 Raft 节点。"""

    def __init__(self, node_id, peers, network: Network, data_dir,
                 election_range=(0.15, 0.30), heartbeat=0.05, seed=20261210):
        self.node_id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.network = network
        self.election_range = election_range
        self.heartbeat = heartbeat
        self.rng_seed = seed + node_id

        # ---- Raft 易失状态 ----
        self.role = FOLLOWER
        self.current_term = 0
        self.voted_for: Optional[int] = None
        self.log: List[Entry] = []
        self.commit_index = 0
        self.last_applied = 0
        self.leader_id: Optional[int] = None

        # ---- Leader 专有状态 ----
        self.next_index: Dict[int, int] = {}
        self.match_index: Dict[int, int] = {}

        # ---- 内部同步结构（RLock 允许同一线程重入，避免提交命令时的嵌套加锁）----
        self.lock = threading.RLock()
        self.alive = True
        self.dispatcher: Optional[threading.Thread] = None
        self.maintainer: Optional[threading.Thread] = None
        self.election_deadline = 0.0
        self.heartbeat_deadline = 0.0
        self.commit_waiters: Dict[int, threading.Event] = {}
        self.replies: Dict[str, dict] = {}
        self.reply_events: Dict[str, threading.Event] = {}
        self.votes: set = set()

        self.state_machine = StateMachine()
        self.persist_store = PersistentStore(node_id, data_dir)
        self._recover_from_disk()
        self._reset_election_timer()

    # ------------------------------------------------------------------ 基础
    def _recover_from_disk(self):
        term, voted_for, log = self.persist_store.load()
        self.current_term = term
        self.voted_for = voted_for
        self.log = log
        # 重放已持久化日志到状态机（崩溃前已提交的条目不得丢失）
        for entry in self.log:
            self.state_machine.apply_command(entry.command)
        self.last_applied = self._last_log_index()
        self.commit_index = self.last_applied

    def _persist(self):
        self.persist_store.save(self.current_term, self.voted_for, self.log)

    def _reset_election_timer(self, now=None):
        import random
        now = now or time.monotonic()
        lo, hi = self.election_range
        r = random.Random(self.rng_seed + int(now * 1000))
        self.election_deadline = now + r.uniform(lo, hi)

    def _last_log_term(self):
        return self.log[-1].term if self.log else 0

    def _last_log_index(self):
        return self.log[-1].index if self.log else 0

    def _majority(self):
        return (len(self.peers) + 1) // 2 + 1

    # ------------------------------------------------------------------ 线程
    def start(self):
        self.alive = True
        self.dispatcher = threading.Thread(target=self._dispatch_loop, daemon=True,
                                           name="disp-%d" % self.node_id)
        self.maintainer = threading.Thread(target=self._maintain_loop, daemon=True,
                                           name="maint-%d" % self.node_id)
        self.dispatcher.start()
        self.maintainer.start()

    def stop(self):
        self.alive = False
        for t in (self.dispatcher, self.maintainer):
            if t is not None:
                t.join(timeout=1.0)

    def _dispatch_loop(self):
        while self.alive:
            msg = self.network.poll(self.node_id, timeout=0.02)
            if msg is not None:
                try:
                    self._handle(msg)
                except Exception:
                    import traceback
                    traceback.print_exc()

    def _maintain_loop(self):
        while self.alive:
            time.sleep(0.01)
            now = time.monotonic()
            with self.lock:
                role = self.role
                peers = list(self.peers)
                due_heartbeat = role == LEADER and now >= self.heartbeat_deadline
                due_election = role != LEADER and now >= self.election_deadline
                if due_heartbeat:
                    self.heartbeat_deadline = now + self.heartbeat
            if due_election:
                self._start_election()
            elif due_heartbeat:
                # 并发向各同伴发心跳，避免在不可达节点上串行拖慢整轮心跳
                hb_threads = [
                    threading.Thread(target=self._send_append_entries, args=(p,), daemon=True)
                    for p in peers
                ]
                for t in hb_threads:
                    t.start()

    # ------------------------------------------------------------------ RPC
    def _rpc(self, dst, msg, timeout=0.15):
        """同步 RPC：发请求并等待对端响应；等待期间不持有节点锁。"""
        corr = uuid.uuid4().hex
        msg = dict(msg)
        msg["corr_id"] = corr
        ev = threading.Event()
        with self.lock:
            self.reply_events[corr] = ev
        self.network.send(self.node_id, dst, msg)
        ok = ev.wait(timeout=timeout)
        with self.lock:
            return self.replies.pop(corr, None) if ok else None

    def _reply(self, dst, corr, payload):
        payload = dict(payload)
        payload["type"] = "reply"
        payload["corr_id"] = corr
        self.network.send(self.node_id, dst, payload)

    # ------------------------------------------------------------------ 选举
    def _start_election(self):
        with self.lock:
            self.role = CANDIDATE
            self.current_term += 1
            self.voted_for = self.node_id
            self.votes = {self.node_id}
            term = self.current_term
            last_log_term = self._last_log_term()
            last_log_index = self._last_log_index()
            peers = list(self.peers)
            self._persist()
            self._reset_election_timer()
        # 并发发起投票 RPC，避免在不可达节点上串行拖慢选举
        replies: Dict[int, Optional[dict]] = {}

        def ask(peer):
            replies[peer] = self._rpc(peer, {
                "type": "RequestVote",
                "term": term,
                "candidate_id": self.node_id,
                "last_log_index": last_log_index,
                "last_log_term": last_log_term,
            })

        threads = [threading.Thread(target=ask, args=(p,), daemon=True) for p in peers]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=0.3)
        with self.lock:
            for peer, reply in replies.items():
                if reply and reply.get("term") > self.current_term:
                    self.current_term = reply["term"]
                    self.role = FOLLOWER
                    self.voted_for = None
                    self._persist()
                    return
                if reply and reply.get("vote_granted") and reply.get("term") == term:
                    self.votes.add(peer)
            if self.role == CANDIDATE and len(self.votes) >= self._majority():
                self._become_leader()
            elif self.role == CANDIDATE:
                # 落选：退回 Follower，重置选举等待，避免反复竞选
                self.role = FOLLOWER
                self._reset_election_timer()

    def _handle_request_vote(self, msg):
        term = msg["term"]
        with self.lock:
            if term < self.current_term:
                self._reply(msg["_src"], msg["corr_id"],
                            {"term": self.current_term, "vote_granted": False})
                return
            if term > self.current_term:
                self.current_term = term
                self.role = FOLLOWER
                self.voted_for = None
            my_last_term = self._last_log_term()
            my_last_index = self._last_log_index()
            log_ok = (msg["last_log_term"] > my_last_term) or (
                msg["last_log_term"] == my_last_term
                and msg["last_log_index"] >= my_last_index)
            grant = (self.voted_for is None or self.voted_for == self.node_id) and log_ok
            if grant:
                self.voted_for = msg["candidate_id"]
                self._persist()
                self._reset_election_timer()
            self._reply(msg["_src"], msg["corr_id"],
                        {"term": self.current_term, "vote_granted": grant})

    def _become_leader(self):
        self.role = LEADER
        self.leader_id = self.node_id
        last = self._last_log_index()
        for peer in self.peers:
            self.next_index[peer] = last + 1
            self.match_index[peer] = 0
        self.heartbeat_deadline = time.monotonic()

    # ------------------------------------------------------------------ 日志复制
    def _send_append_entries(self, peer):
        with self.lock:
            if self.role != LEADER:
                return
            prev_index = self.next_index[peer] - 1
            prev_term = self.log[prev_index - 1].term if 0 < prev_index <= self._last_log_index() else 0
            entries = self.log[prev_index:self.next_index[peer]]
            leader_commit = self.commit_index
            entry_dicts = [{"term": e.term, "index": e.index, "command": e.command}
                           for e in entries]
        reply = self._rpc(peer, {
            "type": "AppendEntries",
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": prev_index,
            "prev_log_term": prev_term,
            "entries": entry_dicts,
            "leader_commit": leader_commit,
        })
        if reply is None:
            return
        with self.lock:
            if reply.get("term") > self.current_term:
                self.current_term = reply["term"]
                self.role = FOLLOWER
                self.voted_for = None
                self._persist()
                return
            if reply.get("success"):
                self.match_index[peer] = prev_index + len(entry_dicts)
                self.next_index[peer] = self.match_index[peer] + 1
                self._advance_commit()
            else:
                self.next_index[peer] = max(1, self.next_index[peer] - 1)

    def _handle_append_entries(self, msg):
        term = msg["term"]
        with self.lock:
            if term < self.current_term:
                self._reply(msg["_src"], msg["corr_id"],
                            {"term": self.current_term, "success": False})
                return
            if term > self.current_term:
                # 更高任期：回落 Follower
                self.current_term = term
                self.role = FOLLOWER
                self.voted_for = None
            elif self.role == LEADER:
                # 同任期另一个自封 Leader：拒绝，不回落，防止双主互相降级
                self._reply(msg["_src"], msg["corr_id"],
                            {"term": self.current_term, "success": False})
                return
            self.role = FOLLOWER
            self.leader_id = msg["leader_id"]
            self._reset_election_timer()

            prev_index = msg["prev_log_index"]
            prev_term = msg["prev_log_term"]
            if prev_index > 0:
                if prev_index > self._last_log_index() or \
                        self.log[prev_index - 1].term != prev_term:
                    self._reply(msg["_src"], msg["corr_id"],
                                {"term": self.current_term, "success": False})
                    return
            for e in msg["entries"]:
                idx = e["index"]
                if idx <= self._last_log_index():
                    if self.log[idx - 1].term != e["term"]:
                        del self.log[idx - 1:]
                    else:
                        continue
                self.log.append(Entry(term=e["term"], index=idx, command=e["command"]))
            if msg["leader_commit"] > self.commit_index:
                self.commit_index = min(msg["leader_commit"], self._last_log_index())
            self._persist()
            self._apply_committed()
            self._reply(msg["_src"], msg["corr_id"],
                        {"term": self.current_term, "success": True})

    def _replicated_count(self, index):
        count = 1
        for peer in self.peers:
            if self.match_index.get(peer, 0) >= index:
                count += 1
        return count

    def _advance_commit(self):
        """推进提交索引。

        跨任期提交规则（Raft §5.4.2）：只能直接提交当前任期的条目；
        旧任期条目即使被多数派复制，也不能仅凭副本计数提交。当一条当前任期
        条目被多数派复制并提交时，排在它前面的旧任期条目随之间接提交。
        """
        n = self.commit_index
        i = n + 1
        while i <= self._last_log_index():
            entry = self.log[i - 1]
            if entry.term == self.current_term and \
                    self._replicated_count(entry.index) >= self._majority():
                n = entry.index
            i += 1
        self.commit_index = n
        self._apply_committed()

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            entry = self.log[self.last_applied]
            self.state_machine.apply_command(entry.command)
            self.last_applied = entry.index
            waiter = self.commit_waiters.pop(entry.index, None)
            if waiter is not None:
                waiter.set()

    # ------------------------------------------------------------------ 客户端接口
    def submit_command(self, command, timeout=2.0):
        with self.lock:
            if self.role != LEADER:
                raise NotLeaderError(self.leader_id)
            index = self._last_log_index() + 1
            entry = Entry(term=self.current_term, index=index, command=command)
            self.log.append(entry)
            self._persist()
            ev = threading.Event()
            self.commit_waiters[index] = ev
            peers = list(self.peers)
        for peer in peers:
            self._send_append_entries(peer)
        ok = ev.wait(timeout=timeout)
        return ok

    def read_linearizable(self, key, timeout=2.0):
        with self.lock:
            if self.role != LEADER:
                raise NotLeaderError(self.leader_id)
            read_index = self.commit_index
            peers = list(self.peers)
            last_idx = self._last_log_index()
            last_term = self._last_log_term()
        acks = 1
        for peer in peers:
            reply = self._rpc(peer, {
                "type": "AppendEntries",
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": last_idx,
                "prev_log_term": last_term,
                "entries": [],
                "leader_commit": read_index,
            })
            if reply and reply.get("success"):
                acks += 1
        with self.lock:
            if acks < self._majority():
                raise NotLeaderError(None)
            deadline = time.monotonic() + timeout
            while self.last_applied < read_index and time.monotonic() < deadline:
                pass
            return self.state_machine.get(key)

    def local_read(self, key):
        return self.state_machine.get(key)

    # ------------------------------------------------------------------ 消息分发
    def _handle(self, msg):
        mtype = msg["type"]
        if mtype == "RequestVote":
            self._handle_request_vote(msg)
        elif mtype == "AppendEntries":
            self._handle_append_entries(msg)
        elif mtype == "reply":
            ev = self.reply_events.get(msg["corr_id"])
            with self.lock:
                self.replies[msg["corr_id"]] = msg
            if ev is not None:
                ev.set()


class RaftCluster:
    """多节点集群：负责启动、停止、故障注入与客户端入口。"""

    def __init__(self, n=5, data_dir="data", seed=20261210, loss=0.0,
                 election_range=(0.15, 0.30), heartbeat=0.05):
        self.n = n
        self.node_ids = list(range(n))
        self.seed = seed
        self.network = Network(self.node_ids, loss=loss, seed=seed)
        self.data_dir = data_dir
        self.election_range = election_range
        self.heartbeat = heartbeat
        self.nodes: Dict[int, RaftNode] = {}
        self.killed = set()

    def start(self):
        for nid in self.node_ids:
            node = RaftNode(nid, self.node_ids, self.network, self.data_dir,
                            election_range=self.election_range,
                            heartbeat=self.heartbeat, seed=self.seed)
            self.nodes[nid] = node
            self.network.register(node)
            node.start()
        time.sleep(max(self.election_range) + 0.1)
        return self

    def stop(self):
        for node in self.nodes.values():
            node.stop()

    def leader(self) -> Optional[RaftNode]:
        for node in self.nodes.values():
            with node.lock:
                if node.role == LEADER:
                    return node
        return None

    def _wait_leader(self, retries=100):
        for _ in range(retries):
            ld = self.leader()
            if ld is not None:
                return ld
            time.sleep(0.05)
        return None

    def put(self, key, value, timeout=10.0):
        start_time = time.monotonic()
        while time.monotonic() - start_time < timeout:
            ld = self._wait_leader()
            if ld is None:
                time.sleep(0.05)
                continue
            try:
                return ld.submit_command({"op": "put", "key": key, "value": value})
            except NotLeaderError:
                time.sleep(0.05)
        raise RuntimeError("集群中无 Leader 或操作超时")

    def delete(self, key, timeout=10.0):
        start_time = time.monotonic()
        while time.monotonic() - start_time < timeout:
            ld = self._wait_leader()
            if ld is None:
                time.sleep(0.05)
                continue
            try:
                return ld.submit_command({"op": "delete", "key": key})
            except NotLeaderError:
                time.sleep(0.05)
        raise RuntimeError("集群中无 Leader 或操作超时")

    def get(self, key, timeout=10.0):
        start_time = time.monotonic()
        while time.monotonic() - start_time < timeout:
            ld = self._wait_leader()
            if ld is None:
                time.sleep(0.05)
                continue
            try:
                return ld.read_linearizable(key)
            except NotLeaderError:
                time.sleep(0.05)
        raise RuntimeError("集群中无 Leader 或操作超时")

    def kill_node(self, node_id):
        self.killed.add(node_id)
        self.nodes[node_id].stop()

    def restart_node(self, node_id):
        node = RaftNode(node_id, self.node_ids, self.network, self.data_dir,
                        election_range=self.election_range,
                        heartbeat=self.heartbeat, seed=self.seed)
        self.nodes[node_id] = node
        self.network.register(node)
        node.start()
        self.killed.discard(node_id)

    def partition(self, group_a, group_b):
        self.network.set_partition(group_a, group_b)

    def heal(self):
        self.network.heal()

    def node_count_alive(self):
        return self.n - len(self.killed)