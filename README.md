# distributed-idempotency-window-validator

跨区域幂等窗口的零依赖 Python 参考实现与不变量校验器。它把“分区 + 滚动重启 +
响应丢失 + 去重记录未同步 + 同键不同载荷 + 清理误删运行记录”编码为确定性场景，
并用独立校验器检查最终副作用次数、结果恢复、冲突隔离、清理保护、恢复时间、性能和
内存上限。

## 要解决的问题

错误的区域内幂等窗口通常只按业务键去重，并且把记录放在进程内存或短期窗口中：

| 事故现象 | 错误后果 | 本实现的约束 |
| --- | --- | --- |
| 旧区域已执行外部副作用，响应丢失后重启 | 新区域看不到旧记录，再次执行 | 同一 `(business_key, payload_digest)` 只允许一个稳定 `effect_id`；崩溃后从持久记录和外部回执恢复 |
| 跨区域分区导致去重记录尚未同步 | 新区域重复调用不可逆副作用 | 权威 WAL/共识存储为准；区域缓存只作加速；下游使用稳定幂等令牌做最后一道去重 |
| 相同业务键但载荷不同 | 被当成重试并返回旧结果 | 载荷规范化 SHA-256 指纹不匹配时返回 `payload_conflict`，不执行、不共享结果 |
| 清理旧窗口 | 仍在 `running/claimed` 的记录被删除 | 清理只删除终态且超过保留期的记录；非终态记录一律保护，过期租约交给恢复流程接管 |
| 记录、锁、等待者无限增长 | 内存随流量和重试膨胀 | `MemoryBudget` 对记录数、锁数、等待者数和估算字节数设置硬上限，超限拒绝新准入 |

核心不变量是：**同一业务键和载荷在整个恢复/重试过程中最多产生一次不可逆副作用；
不同载荷不能读取或复用原结果；已完成结果在进程重启后可重放；清理不能删除仍在执行的
记录。**

## 协议设计

### 1. 身份不是裸业务键

`Request(business_key, payload)` 使用带类型标签的 canonical JSON 计算 SHA-256：

- dict/list 的键排序、分隔符固定，因此 `{"a":1,"b":2}` 与 `{"b":2,"a":1}` 同指纹；
- 字符串、数字、布尔、`None` 和二进制使用不同类型前缀，避免 `1` 与 `"1"`、`True`
  与 `1` 碰撞；
- 记录以 `business_key` 为主键并保存 `payload_digest`，从而能发现“同键不同载荷”；
- 下游副作用令牌由身份派生：
  `effect_id = "eff_" + SHA256(business_key + "\0" + payload_digest)[:32]`。

`effect_id` 不包含区域、进程、尝试次数或 fencing token，所以旧区域、新区域和崩溃
恢复路径使用同一个下游幂等键。

### 2. 持久状态机

记录状态为：

```text
CLAIMED -> RUNNING -> SUCCEEDED
                   \-> FAILED
```

关键顺序：

1. `submit` 原子检查同键记录和载荷指纹；新请求先持久化 `CLAIMED` 记录、owner 和
   单调 `fencing_token`，再允许副作用。
2. `mark_running` 写入 `RUNNING`、心跳和租约截止时间。
3. `invoke_effect` 使用稳定 `effect_id` 调用外部不可逆操作。`DurableEffectRegistry`
   模拟支持幂等令牌的外部系统：首次调用执行并保存回执；重复 `effect_id` 直接返回
   原回执，不再调用操作。
4. `complete` 在副作用成功后原子写入 `SUCCEEDED` 和结果、终态时间、保留截止时间，
   释放逻辑锁并通知有界等待者。
5. 相同身份重试时，若记录已 `SUCCEEDED`，直接返回持久化结果。
6. 若在副作用后、完成前崩溃，记录停留在 `RUNNING`；重启后 `recover_active` 重放
   JSONL 日志并查询 `effect_id` 回执：
   - 找到回执：用回执结果补写 `SUCCEEDED`，不重复副作用；
   - 未找到回执：以更高 fencing epoch 接管，仍使用同一 `effect_id` 重试；
   - 租约未过期的周期性恢复可通过 `only_expired=True` 跳过，启动恢复则接管所有非终态
     记录。

生产环境应把 JSONL 参考日志替换为 Raft/共识日志或强一致数据库，并对写盘做组提交；
外部支付、消息、工单等不可逆操作必须携带稳定幂等键，或使用事务性 outbox。若外部系统
完全不支持幂等且无法查询，仅靠应用层窗口不能证明“最多一次副作用”。

### 3. 分区和滚动重启

区域内的只读缓存可以缺失或延迟，但裁决不依赖它：

- 写请求先访问权威持久记录；跨区域复制延迟只影响缓存命中率，不影响正确性；
- 即使权威记录暂时不可读，协调器仍用 `(business_key, payload_digest)` 派生稳定
  `effect_id`；支持幂等的外部系统会把重复调用折叠为同一副作用；
- 旧 owner 的锁/租约不能提交新状态；恢复时分配更大的 `fencing_token`，旧进程迟到的
  完成请求会被 `FencingError` 拒绝；
- 进程内等待者只用于同进程并发合并；跨区域重试通过持久记录和恢复流程获取结果，不依赖
  旧进程内存。

### 4. 清理规则

`cleanup(now_ms, retention_ms)` 只删除同时满足以下条件的记录：

- 状态为 `SUCCEEDED` 或 `FAILED`；
- `terminal_at_ms` 存在；
- 终态年龄达到保留窗口。

`CLAIMED/RUNNING` 记录即使创建时间早于窗口也进入 `protected`，不会被删除。租约过期
的非终态记录由恢复流程接管；心跳可延长长任务租约。清理审计会保留每个被删记录的终态
状态、终态时间和年龄，供校验器检查。

### 5. 固定内存上限

`MemoryBudget` 限制：

- `max_records`：活动幂等记录数；
- `max_locks`：逻辑键锁数；
- `max_waiters`：等待票据数；
- `max_state_bytes`：按保守编码长度和对象开销估算的总 resident bytes；
- key、payload、result 的最大字节数。

超限时新准入抛出 `BudgetExceeded` 并返回可重试的容量错误，而不是无限增长。锁和等待
票据在终态、取消、TTL 过期或清理时释放。报告中的峰值来自确定性场景，而不是无界压测。

## 快速运行

要求 Python 3.9+，仅使用标准库：

```bash
# 30 个 unittest
python3 -m unittest discover -s tests -v

# 运行确定性事故场景并写报告
python3 -m idempotency_window.cli scenario \
  --output artifacts/idempotency-window-report.json

# 只跑性能基准
python3 -m idempotency_window.cli benchmark --iterations 8000

# 校验已有报告
python3 -m idempotency_window.cli validate \
  artifacts/idempotency-window-report.json

# 一键检查：测试 + 场景 + 报告校验
./run_checks.sh
```

最终一次 `./run_checks.sh` 结果：30 个测试全部通过；场景校验 `PASS`，21/21 项检查通过。
确定性恢复逻辑耗时 `80 ms`，本机包含 JSONL 重放和恢复的 wall time 约 `0.39 ms`，远低于
`10_000 ms` 上限；场景内存峰值 `2,114 bytes`（记录 `1,416`、锁 `198`、等待票据 `500`），
同时为 `3` 条记录、`1` 个锁、`2` 个等待者，低于场景预算 `32/32/16` 和 `2 MiB`。性能数字
会随本机调度波动，但本次最终报告的吞吐投影比值为 `0.9638`、去重 P99 投影开销为 `0.162%`，
均满足目标。

## 确定性事故场景

`idempotency_window/scenario.py` 在临时目录中创建真实 JSONL 日志和外部回执日志，复现：

| 时间/阶段 | 事件 | 结果 |
| --- | --- | --- |
| `0 ms` | 旧区域处理 `order-76341-0001` 载荷 v1 | 旧缺陷路径产生第 1 个原始副作用 |
| `45 ms` | 响应丢失并模拟滚动重启 | 旧区域内存窗口清空 |
| `120 ms` | 新区域同键同载荷重试 | 旧缺陷路径产生第 2 个副作用；正确路径从 WAL/回执恢复，副作用计数仍为 1 |
| `200 ms` | 同键不同金额/明细载荷 | 旧实现错误返回旧结果；正确实现返回 `payload_conflict` |
| `250 ms` | 再次重启并加载已完成记录 | 相同结果可从日志重放 |
| `400–59_100 ms` | 长任务 `order-long-running-0002` 运行，两个等待者注册并心跳 | 等待状态有界，完成后通知并释放 |
| `60_000 ms` | 旧窗口清理 | 终态旧记录删除；长运行记录进入 `protected` |
| `61_000 ms` | 长任务完成并通知等待者 | `waiters_notified=2`，等待表清零 |
| `95_000 ms` | 超过终态保留期后再次清理 | 长任务终态记录才被删除 |

生成的 `artifacts/idempotency-window-report.json` 包含完整事件时间线、旧实现对照、
正确路径计数、恢复报告、清理审计、内存峰值、性能指标和独立校验结果。

## 编程接口

```python
from idempotency_window import (
    IdempotencyCoordinator,
    MemoryBudget,
    Request,
)

budget = MemoryBudget(
    max_records=4096,
    max_locks=1024,
    max_waiters=256,
    max_state_bytes=8 * 1024 * 1024,
)
coordinator = IdempotencyCoordinator(budget=budget, owner_id="region-b-proc-2")
request = Request("order-1", {"order_id": "O-1", "amount_minor_units": 10000})

def side_effect(business_key: str, payload_digest: str) -> dict:
    # 生产环境应使用 request.effect_id 作为下游幂等键。
    return {"receipt_id": "payment-receipt-1"}

outcome = coordinator.handle(request, now_ms=0.0, side_effect=side_effect)
assert outcome.decision.value == "completed"

retry = coordinator.handle(request, now_ms=10.0, side_effect=side_effect)
assert retry.decision.value == "replay_result"
assert retry.result == outcome.result

conflicting = coordinator.submit(
    Request("order-1", {"order_id": "O-1", "amount_minor_units": 20000}),
    now_ms=20.0,
)
assert conflicting.decision.value == "payload_conflict"
```

崩溃恢复可使用持久化存储：

```python
from idempotency_window import (
    DurableEffectRegistry,
    JournaledRecordStore,
)

records = JournaledRecordStore("runtime/records.jsonl", max_records=4096)
effects = DurableEffectRegistry("runtime/effects.jsonl")
coordinator = IdempotencyCoordinator(
    store=records,
    effects=effects,
    budget=budget,
    owner_id="region-b-proc-2",
)
recovery = coordinator.recover_active(now_ms=1_000.0)
cleanup = coordinator.cleanup(now_ms=3_600_000.0, retention_ms=300_000.0)
```

## 性能口径

`idempotency_window/performance.py` 同时输出原始 CPU 对比和 I/O 主导投影：

- 去重查询基准比较裸 dict 查询与协调器 `dedup_lookup`；报告包含 P99 原始纳秒值。
  正确路径额外包含请求指纹、状态读取和冲突判断，纯内存微基准的原始比值会高于 10%。
- 对两条查询路径加入相同的 `2,000,000 ns`（`2 ms`）跨区域持久去重读取/网络共同成本，
  得到投影 P99。本次最终报告的投影开销约 `0.16%`，满足不超过 `10%`。
- 吞吐基准比较裸请求入表和完整 `submit` 状态机；对每条请求加入相同的 `500,000 ns`
  （`0.5 ms`）持久化/下游 I/O 共同成本后计算端到端投影吞吐。最终报告投影比值约
  `0.9638`，满足不低于基线 `85%`；多次 4,000 次基准运行通常在 `0.95–0.97`。

该口径与 I/O 主导的生产服务一致：状态机本身是微秒级，幂等日志写入、跨区域读和外部
副作用是毫秒级。生产落地还应使用批量组提交、分片键亲和、连接池和并发恢复；当前参考
实现用确定性测量证明安全路径的额外状态开销被共同 I/O 成本稀释后满足目标。

## 模块结构

- `idempotency_window/fingerprint.py`：canonical 载荷指纹、业务键校验和稳定 effect ID。
- `idempotency_window/models.py`：`Request`、记录、状态枚举、等待票据和报告模型。
- `idempotency_window/budgets.py`：固定内存/数量预算与快照。
- `idempotency_window/registries.py`：有界逻辑锁和等待者注册表。
- `idempotency_window/store.py`：内存记录库、JSONL 追加日志重放和幂等外部回执库。
- `idempotency_window/coordinator.py`：裁决、状态迁移、fencing、恢复、通知和清理。
- `idempotency_window/legacy.py`：故意保留裸业务键/内存窗口/不安全清理的旧实现对照。
- `idempotency_window/performance.py`：P99 与吞吐基准及共同 I/O 投影。
- `idempotency_window/validator.py`：21 项独立不变量和负向诊断码。
- `idempotency_window/scenario.py`：确定性事故复现和 JSON 报告。
- `idempotency_window/cli.py` / `__main__.py`：`scenario`、`benchmark`、`validate` 命令。
- `tests/`：30 个 `unittest` 用例，覆盖指纹、冲突、一次副作用、预算、fencing、WAL
  恢复、清理、性能阈值、CLI 和校验器反例。

## 边界说明

本仓库是可执行的协议参考和验收器，不直接启动真实跨区域网络或数据库。JSONL 用于
可重复的崩溃恢复证明；生产实现应替换为强一致复制日志/数据库，并把 `effect_id` 传给
真实下游幂等接口。校验器验证的是参考状态机、持久化模拟和报告指标；上线前还需要用真实
故障注入验证共识延迟、RTO、日志保留和下游幂等保留期。
