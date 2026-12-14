# 分布式数据库大作业：Raft 复制 KV 存储 + 线性一致性验证器

## 一、选题方向

组合两个方向（指导书第六条允许 2 人组合方向）：

- **方向一**：基于 Raft 的复制键值存储（对应第 2、3 章）
- **方向四**：一致性验证器与架构选型（对应第 8、9 章）
- **可选扩展**：方向四与方向一产物联合验证——把 Raft 集群真实并发读写产生的历史喂给检查器做线性一致性判定。

## 二、环境与依赖

- Python 3.10+（开发与验证版本 3.12.11）
- **无第三方运行时依赖**，仅使用标准库（threading / queue / json / uuid / statistics / random 等）
- 随机种子固定为 `20261210`，实验可复现

无需 Docker、无需安装外部数据库，无需手工配置环境。

## 三、一键运行

在工程根目录执行：

```bash
# 1. 脚本化演示：正常读写 + Leader 崩溃巡视 + 验证器判定
python run.py --demo

# 2. 运行全部破坏实验 E1–E5（结果写入 evidence/）
python run.py --exp all

# 3. 单独运行某个实验
python run.py --exp E1      # E1 Leader 崩溃
python run.py --exp E2      # E2 网络分区
python run.py --exp E3      # E3 跨任期提交
python run.py --exp E4      # E4 重启恢复
python run.py --exp E5      # E5 验证器正反例 / 环 / 不变量

# 4. 性能基准测量（写入 p50/p99、吞吐）
python run.py --benchmark

# 5. 运行功能与验证器测试
python run.py --test
```

## 四、目录结构

```
ddb-project/
├── run.py                 # 唯一入口
├── README.md
├── AI_USAGE.md            # AI 使用明细（指导书要求）
├── requirements.txt
├── make_figures.py        # 报告示意图生成脚本
├── build_report.py        # 报告第 1–2 章生成脚本
├── build_report2.py        # 报告第 3–5 章与附录生成脚本
├── src/
│   ├── transport.py       # 消息总线：丢包 / 延迟 / 分区注入
│   ├── raft.py            # Raft 角色、选举、日志复制、提交、ReadIndex、持久化
│   ├── store.py           # KV 状态机与持久化存储
│   ├── experiments.py      # E1–E5 实验与 M1 基准
│   └── validator/         # 方向四：历史、检查器、依赖图、不变量、选型
├── tests/
│   ├── test_functional.py  # 功能用例 T1–T4
│   └── test_validator.py   # 验证器用例 T5
├── figures/                # 报告插图（PNG）
└── evidence/               # 实验证据：command.txt / output.log / meta.txt
    ├── E1/  # Leader 崩溃重选
    ├── E2/  # 网络分区
    ├── E3/  # 跨任期提交
    ├── E4/  # 重启恢复
    ├── E5/  # 验证器判定
    └── M1/  # 性能基准
```

## 五、实验与判据

| 编号 | 实验 | 判定标准 | 证据 |
|---|---|---|---|
| E1 | Leader 崩溃重选 | 重选 < 3 s，已确认写入全部可读 | evidence/E1 |
| E2 | 网络分区 3–2 | 多数派可写、少数派拒写，恢复后收敛 | evidence/E2 |
| E3 | 跨任期提交 | 旧条目不被直接提交，随当前任期条目间接提交 | evidence/E3 |
| E4 | 重启恢复 | 重启后状态机追上 Leader | evidence/E4 |
| E5 | 验证器判定 | 正例不误报、反例抓出、环定位到边、守恒差额为 0 | evidence/E5 |
| M1 | 性能基准 | 记录写入 p50/p99 与吞吐 | evidence/M1 |

## 六、复现说明

- 所有实验结果来自固定种子 `20261210`；更换种子后结论应保持一致，具体数值可能有小幅波动。
- 若清理历史数据，删除 `data/` 目录即可；`evidence/` 为已留存的原始输出。
- 报告 PDF 与源码一并提交；答辩时可随机指定代码段当场解释。
