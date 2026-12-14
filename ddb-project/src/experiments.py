# -*- coding: utf-8 -*-
"""
experiments.py —— 破坏实验与验证实验（E1–E5），并把原始输出写入 evidence/。

实验编号与报告对应：
E1 Leader 崩溃重选；E2 网络分区；E3 跨任期提交规则；
E4 节点重启恢复；E5 验证器正反例 / 依赖环 / 不变量 / 选型对比。
"""

import os
import platform
import time
import shutil
from typing import Dict, List

from .raft import RaftCluster, NotLeaderError
from .validator.history import Op, save_history
from .validator import linearizability, dependency, invariants, selection

SEED = 20261210
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EVIDENCE_DIR = os.path.join(BASE_DIR, "evidence")


# ------------------------------------------------------------------ 证据落盘
def write_evidence(exp_id: str, command: str, output: str, meta: Dict):
    d = os.path.join(EVIDENCE_DIR, exp_id)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "command.txt"), "w", encoding="utf-8") as f:
        f.write(command + "\n")
    with open(os.path.join(d, "output.log"), "w", encoding="utf-8") as f:
        f.write(output)
    with open(os.path.join(d, "meta.txt"), "w", encoding="utf-8") as f:
        for k, v in meta.items():
            f.write("%s: %s\n" % (k, v))


def _meta():
    return {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "machine": platform.platform(),
        "python": platform.python_version(),
        "seed": SEED,
    }


def _fresh_data_dir(exp_id):
    d = os.path.join(BASE_DIR, "data", exp_id)
    if os.path.exists(d):
        shutil.rmtree(d)
    return d


# ------------------------------------------------------------------ E1
def e1_leader_crash(write_count=100):
    """杀死 Leader：观测重选耗时，校验已确认写入不丢失。"""
    out = []
    cluster = RaftCluster(n=5, data_dir=_fresh_data_dir("E1"), seed=SEED)
    cluster.start()
    try:
        leader = cluster.leader()
        out.append("初始 Leader：节点 %s" % leader.node_id)
        for i in range(write_count):
            ok = cluster.put("k%d" % i, "v%d" % i)
            assert ok, "写入 k%d 未提交" % i
        out.append("已向客户端确认 %d 次写入" % write_count)

        old_leader = cluster.leader().node_id
        t0 = time.monotonic()
        cluster.kill_node(old_leader)
        out.append("t=0 杀死 Leader 节点 %d" % old_leader)

        new_leader = None
        deadline = t0 + 5.0
        while time.monotonic() < deadline:
            ld = cluster.leader()
            if ld is not None and ld.node_id != old_leader:
                new_leader = ld.node_id
                break
            time.sleep(0.02)
        elapsed = time.monotonic() - t0
        out.append("新 Leader：节点 %s，重选耗时 %.3f s" % (new_leader, elapsed))

        # 等待日志收敛后再读，排除重选窗口内的瞬时不可用
        time.sleep(0.8)
        missing = []
        for i in range(write_count):
            val = cluster.get("k%d" % i)
            if val != "v%d" % i:
                missing.append(i)
        out.append("崩溃前已确认写入可读：%d/%d，缺失 %s" % (
            write_count - len(missing), write_count, missing))

        result = {
            "election_seconds": round(elapsed, 3),
            "readable": write_count - len(missing),
            "total": write_count,
            "leader_changed": new_leader is not None,
            "passed": new_leader is not None and not missing and elapsed < 3.0,
        }
        write_evidence("E1", "python run.py --exp E1",
                      "\n".join(out), {**_meta(), **result})
        return result
    finally:
        cluster.stop()


# ------------------------------------------------------------------ E2
def e2_partition():
    """网络分区：多数派可写、少数派拒写，恢复后日志收敛。"""
    out = []
    cluster = RaftCluster(n=5, data_dir=_fresh_data_dir("E2"), seed=SEED)
    cluster.start()
    try:
        cluster.put("base", "1")
        majority = [0, 1, 2]
        minority = [3, 4]
        cluster.partition(majority, minority)
        out.append("分区：多数派 %s / 少数派 %s" % (majority, minority))

        maj_ok = cluster.put("maj_key", "maj_val")
        out.append("多数派侧写入：%s" % ("成功" if maj_ok else "失败"))

        # 少数派侧没有 Leader：直接向节点 3 提交写命令应失败
        minority_node = cluster.nodes[3]
        minority_write = False
        try:
            minority_write = minority_node.submit_command(
                {"op": "put", "key": "min_key", "value": "min_val"})
        except NotLeaderError:
            minority_write = False
        out.append("少数派侧写入：%s" % ("成功(异常)" if minority_write else "被拒绝"))

        cluster.heal()
        out.append("恢复分区，等待日志收敛 …")
        time.sleep(1.0)

        states = {}
        for nid, node in cluster.nodes.items():
            states[nid] = node.state_machine.snapshot()
        consistent = all(s == states[0] for s in states.values())
        out.append("各节点状态机一致：%s；多数派侧键值=%s" % (
            consistent, states[0].get("maj_key")))

        result = {
            "majority_write_ok": bool(maj_ok),
            "minority_write_rejected": not minority_write,
            "converged_after_heal": consistent,
            "passed": bool(maj_ok) and not minority_write and consistent,
        }
        write_evidence("E2", "python run.py --exp E2",
                      "\n".join(out), {**_meta(), **result})
        return result
    finally:
        cluster.stop()


# ------------------------------------------------------------------ E3
def e3_cross_term_commit():
    """跨任期提交：旧任期条目不得仅凭副本计数提交。"""
    out = []
    cluster = RaftCluster(n=3, data_dir=_fresh_data_dir("E3"), seed=SEED)
    cluster.start()
    try:
        leader = cluster.leader()
        cluster.put("seed", "x")
        out.append("初始提交完成，Leader=%d，当前任期=%d" % (
            leader.node_id, leader.current_term))

        # 构造一条旧任期条目：已复制到 Leader 与一个 Follower（多数派视角），
        # 但尚未提交。模拟 Raft §5.4.2 中的旧任期未提交条目。
        from .raft import Entry
        old_term = leader.current_term - 1 if leader.current_term >= 1 else 0
        idx = leader._last_log_index() + 1
        old_entry = Entry(term=old_term, index=idx,
                          command={"op": "put", "key": "old", "value": "old"})
        leader.log.append(old_entry)
        follower = cluster.nodes[[p for p in leader.peers][0]]
        follower.log.append(Entry(term=old_term, index=idx, command=old_entry.command))
        leader.match_index[follower.node_id] = idx

        commit_before = leader.commit_index
        leader._advance_commit()
        blocked = leader.commit_index == commit_before
        out.append("旧任期条目 index=%d，多数派已复制；提交索引 %d -> %d，未被直接提交：%s" % (
            idx, commit_before, leader.commit_index, blocked))

        # 写入一条当前任期条目并复制到多数派
        cur_idx = leader._last_log_index() + 1
        leader.log.append(type(leader.log[0])(
            term=leader.current_term, index=cur_idx,
            command={"op": "put", "key": "cur", "value": "cur"}))
        for p in leader.peers:
            leader.match_index[p] = cur_idx
        leader._advance_commit()
        committed_old = leader.commit_index >= idx
        out.append("当前任期条目提交后，旧条目被间接提交：%s（提交索引=%d）" % (
            committed_old, leader.commit_index))

        result = {
            "old_term_not_committed_directly": blocked,
            "old_term_committed_indirectly": committed_old,
            "passed": blocked and committed_old,
        }
        write_evidence("E3", "python run.py --exp E3",
                      "\n".join(out), {**_meta(), **result})
        return result
    finally:
        cluster.stop()


# ------------------------------------------------------------------ E4
def e4_restart_recover(write_count=50):
    """节点崩溃后从持久化日志重启并追上 Leader。"""
    out = []
    cluster = RaftCluster(n=5, data_dir=_fresh_data_dir("E4"), seed=SEED)
    cluster.start()
    try:
        for i in range(write_count):
            assert cluster.put("r%d" % i, "rv%d" % i)
        victim = 1
        cluster.kill_node(victim)
        alive_after_crash = cluster.node_count_alive() == 4
        out.append("写入 %d 条后杀死节点 %d，剩余 %d 节点" % (
            write_count, victim, cluster.node_count_alive()))
        still_ok = cluster.get("r0")
        out.append("多数派仍可线性一致读：r0=%s" % still_ok)

        cluster.restart_node(victim)
        out.append("重启节点 %d，等待日志追赶 …" % victim)
        time.sleep(1.0)
        victim_state = cluster.nodes[victim].state_machine.snapshot()
        leader_state = cluster.leader().state_machine.snapshot()
        caught_up = victim_state == leader_state
        out.append("重启后状态机与 Leader 一致：%s（键数 %d / %d）" % (
            caught_up, len(victim_state), len(leader_state)))

        result = {
            "alive_after_crash": alive_after_crash,
            "recovered_and_caught_up": caught_up,
            "passed": alive_after_crash and caught_up,
        }
        write_evidence("E4", "python run.py --exp E4",
                      "\n".join(out), {**_meta(), **result})
        return result
    finally:
        cluster.stop()


# ------------------------------------------------------------------ E5
def e5_validator():
    """验证器：正例不误报、反例能抓出、依赖环可定位、不变量成立。"""
    out: List[str] = []
    ops: List[Op] = []

    # 正例：串行历史（写后读，实时顺序不重叠）
    t = 0.0
    good = [
        Op("T1", "c1", "x", "write", "a", t, t + 0.01),
        Op("T1", "c1", "x", "read", "a", t + 0.02, t + 0.03),
        Op("T2", "c2", "x", "write", "b", t + 0.04, t + 0.05),
        Op("T2", "c2", "x", "read", "b", t + 0.06, t + 0.07),
    ]
    ok1, why1 = linearizability.check_linearizable(good)
    out.append("正例判定：%s（%s）" % ("可线性化" if ok1 else "不可线性化", why1 or "无误报"))

    # 反例：读到旧值（写 b 已返回后，读仍返回 a，且区间无法重排）
    bad = [
        Op("T1", "c1", "x", "write", "a", 0.0, 0.01),
        Op("T2", "c2", "x", "write", "b", 0.02, 0.03),
        Op("T3", "c3", "x", "read", "a", 0.04, 0.05),
    ]
    ok2, why2 = linearizability.check_linearizable(bad)
    out.append("反例判定：%s（%s）" % ("可线性化" if ok2 else "不可线性化", why2))

    # 依赖环：写偏差 RW 环
    skew = [
        Op("T1", "c1", "x", "read", 10, 0.0, 0.01),
        Op("T1", "c1", "x", "write", 11, 0.02, 0.03),
        Op("T2", "c2", "x", "read", 10, 0.0, 0.01),
        Op("T2", "c2", "x", "write", 12, 0.02, 0.03),
    ]
    graph, txns = dependency.build_graph(skew)
    has_cycle, edges = dependency.detect_cycle(graph)
    out.append("依赖图环检测：%s，环上边=%s" % (has_cycle, edges))

    # 不变量：转账守恒 / 库存非负
    conserved, diff = invariants.check_transfer_conservation(
        1000.0, {"A": 400.0, "B": 600.0})
    out.append("转账总额守恒：%s（差额=%s）" % (conserved, diff))
    stock_ok, bad_items = invariants.check_inventory_nonnegative(
        {"apple": 20, "banana": 3})
    out.append("库存非负：%s（违规=%s）" % (stock_ok, bad_items))

    rows = selection.compare()
    out.append("六维选型加权得分：")
    for r in rows:
        out.append("  %-10s 总分=%s" % (r["system"], r["score"]))

    os.makedirs(os.path.join(EVIDENCE_DIR, "E5"), exist_ok=True)
    save_history(good + bad, os.path.join(EVIDENCE_DIR, "E5", "history.json"))

    result = {
        "positive_passed": ok1,
        "negative_caught": not ok2,
        "cycle_detected": has_cycle,
        "invariant_conserved": conserved,
        "selection_winner": rows[0]["system"],
        "passed": ok1 and not ok2 and has_cycle and conserved,
    }
    write_evidence("E5", "python run.py --exp E5",
                  "\n".join(out), {**_meta(), **result})
    return result


# ------------------------------------------------------------------ M1 性能测量
def benchmark(write_count=200):
    """测量写入延迟 p50/p99 与吞吐（结构性测量在报告 4.4 节引用）。"""
    import statistics
    out = []
    cluster = RaftCluster(n=5, data_dir=_fresh_data_dir("M1"), seed=SEED)
    cluster.start()
    try:
        for i in range(10):  # 预热
            cluster.put("warm%d" % i, "1")
        latencies = []
        t_start = time.monotonic()
        for i in range(write_count):
            t0 = time.monotonic()
            cluster.put("b%d" % i, "bv%d" % i)
            latencies.append((time.monotonic() - t0) * 1000)
        elapsed = time.monotonic() - t_start
        latencies.sort()
        p50 = statistics.median(latencies)
        p99 = latencies[int(0.99 * (len(latencies) - 1))]
        throughput = round(write_count / elapsed, 1)
        out.append("写入条数：%d，耗时 %.3f s" % (write_count, elapsed))
        out.append("写入延迟 p50=%.2f ms，p99=%.2f ms" % (p50, p99))
        out.append("吞吐：%s 次/秒" % throughput)

        result = {
            "write_count": write_count,
            "p50_ms": round(p50, 2),
            "p99_ms": round(p99, 2),
            "throughput_ops": throughput,
        }
        write_evidence("M1", "python run.py --benchmark",
                      "\n".join(out), {**_meta(), **result})
        return result
    finally:
        cluster.stop()


EXPERIMENTS = {
    "E1": e1_leader_crash,
    "E2": e2_partition,
    "E3": e3_cross_term_commit,
    "E4": e4_restart_recover,
    "E5": e5_validator,
}


def run_all():
    summary = {}
    for exp_id, fn in EXPERIMENTS.items():
        try:
            summary[exp_id] = fn()
        except Exception as exc:  # 单项失败不阻断其余实验，并留痕
            import traceback
            traceback.print_exc()
            summary[exp_id] = {"passed": False, "error": str(exc)}
    return summary
