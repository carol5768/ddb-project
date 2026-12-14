# -*- coding: utf-8 -*-
"""
history.py —— 操作历史记录格式（方向四）

每条记录描述一次客户端调用：事务 / 客户端编号、操作类型、键、读写值、
调用时间与返回时间。时间戳由客户端脚本在打点时写入，检查器只依据
invoke / return 两个边界判断实时先后关系。
"""

import json
from dataclasses import dataclass, asdict
from typing import List, Optional


@dataclass
class Op:
    txn_id: str
    client: str
    key: str
    kind: str               # 'read' | 'write'
    value: Optional[object]
    invoke: float           # 调用时刻（秒）
    return_time: float      # 返回时刻（秒）

    def to_dict(self):
        return asdict(self)

    @staticmethod
    def from_dict(d):
        return Op(
            txn_id=d["txn_id"],
            client=d["client"],
            key=d["key"],
            kind=d["kind"],
            value=d.get("value"),
            invoke=float(d["invoke"]),
            return_time=float(d["return_time"]),
        )


def save_history(ops: List[Op], path: str):
    with open(path, "w", encoding="utf-8") as f:
        json.dump([o.to_dict() for o in ops], f, ensure_ascii=False, indent=1)


def load_history(path: str) -> List[Op]:
    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    return [Op.from_dict(d) for d in raw]


def group_by_key(ops: List[Op]):
    result = {}
    for o in ops:
        result.setdefault(o.key, []).append(o)
    return result
