# Kubernetes Server-Side Apply Conflict Validator

纯 Python 标准库实现的 Server-Side Apply（SSA）一致性验证器。它在进程内确定性复现多个控制器并发 apply、CRD schema 升级、字段默认化、unapply、对象删除、延迟消息和控制器重启交错产生的问题，并提供事务性安全协调器、故意保留缺陷的朴素对照引擎、并发/内存/吞吐剧本和 44 个验收闸门。

本项目不连接真实 Kubernetes、API Server、etcd 或控制器，不调用 `kubectl`，不安装第三方依赖。完整验收会生成 `artifacts/ssa-conflict-report.json` 和 `artifacts/acceptance-summary.json`。

## 验收结果

执行 `./run_checks.sh` 会运行编译检查、26 个 `unittest` 和 44 个 acceptance gates。当前工作区最近一次完整运行结果为 `verdict=PASS`：26/26 测试通过，44/44 闸门通过。

Canonical 安全剧本验证：

- 未加 `force` 的跨 manager 冲突返回 `ConflictError`，对象 RV、值和 owner 均不变；
- 3 个携带旧 `resourceVersion` 的延迟 apply 全部被拒绝，字段不回退；
- unapply 后旧 manager 的 keyed-list entry 和 ownership 被移除；
- 删除后 5 个旧版本/延迟 apply 全部被 tombstone 栅栏拒绝，活动字段与 ownership 为空；
- 1 次显式 `force` 完成所有权转移并写入新值；
- schema v1→v2 完成路径迁移、默认化和默认字段所有者登记；
- 快照恢复并以稳定 manager 重对账后，审计无 unowned/duplicate path；
- 不受影响的 `Other` 对象在 schema 升级、重启、目标删除前后，对象、RV 和 ownership 签名完全不变；
- 16 线程 × 25 次竞争写入产生 200 次接受和 200 次冲突拒绝，最终值与最后一个接受 apply 的 manager/序号一致；
- object cache、managed fields、pending applies、conflict/event rings 均验证条目数和保守字节上限。

朴素 last-write-wins 引擎稳定复现 12 条违规记录，包括 6 次列表交替覆盖、1 次旧 RV 回退、2 次 unapply/delete 后 managed state 复活、1 次删除后保留 managed fields 和 1 次重启后字段失归属；其冲突错误数为 0，对应题面“冲突没有出现，值却被交替覆盖”。

## 快速运行

要求 Python 3.10+；开发环境使用 Python 3.14，仅标准库。

```bash
./run_checks.sh
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 run_validator.py acceptance --artifacts-dir artifacts
python3 run_validator.py run --scenario canonical
python3 run_validator.py run --scenario naive
python3 run_validator.py run --scenario pressure
python3 run_validator.py run --scenario concurrency
python3 run_validator.py run --scenario benchmark
python3 run_validator.py validate-trace examples/naive-events.json
python3 examples/quickstart.py
```

`acceptance` 全部闸门通过时返回 `0`，否则返回 `1`。`validate-trace` 发现已知严重违规码时返回 `1`，所以示例朴素轨迹的非零退出是预期行为。

## 核心不变量

1. **每个字段只有一个明确 owner。** `ManagedFieldIndex` 以 `(object_key, canonical_path)` 为唯一键。
2. **字段值与最后一个被系统接受的 apply 一致。** 每次提交使用单调 `apply_seq` 和递增 `resourceVersion`；并发测试校验最终值、owner 与最大 `apply_seq` 的结果一致。
3. **未 force 冲突原子失败。** 冲突预检在候选状态提交前完成；任一请求路径冲突都会拒绝整个请求，不写值、不改 owner、不递增 RV。
4. **force 是显式所有权转移。** force 请求记录 `FORCE_CONFLICT` 和 transferred paths。
5. **延迟 apply 受 RV 栅栏保护。** `expected_rv` 不匹配时抛出 `StaleResourceVersionError`，不 merge、不产生成功结果。
6. **unapply 清理值和 ownership。** 删除指定 manager 的路径，并剪枝只剩 map key 的 keyed-list entry。
7. **删除是终态栅栏。** 删除移除活动对象和 ownership，写入 tombstone；旧 RV/旧身份的延迟 apply 收到 `ObjectDeletedError`。
8. **schema 升级可迁移归属。** 支持 rename/remove migration、默认化、ownership key 重映射；默认字段归属 `system/schema-default`；只处理对应 `group/kind`。
9. **重启后无无法归属状态。** 快照保存对象、ownership、tombstone、计数和 schema；`from_snapshot()` 重建索引。稳定 field manager 名称跨重启不变。
10. **内存结构有真实上限。** object cache 使用 LRU + 字节记账；managed fields 和 pending queue 满员拒绝；conflict/event ring 按数量和字节淘汰最旧记录。
11. **未受影响资源稳定。** 所有写入按 object key 串行提交；schema migration 按 GK 过滤；跨对象签名测试验证其他资源不变。

## 路径与列表语义

规范化路径示例：

- 普通字段：`spec.replicas`
- keyed map list：`spec.containers[name=web].image`
- 多键 map list：`spec.endpoints[cluster=east,port=8080].address`
- set list：`spec.tags[=prod]`
- atomic list：整个 `spec.containers` 是一个 owned field

`list_type=atomic`（未声明时的保守默认）把整个数组作为一个字段；`list_type=map` 按 `map_keys` 合并 entry，不同 key 或同一 key 下不同叶子可分属不同 manager，但同一叶子仍执行冲突检查；`list_type=set` 按标量元素路径独立归属。`map_type=atomic` 的 struct 也作为单个字段处理。

## 提交流程

`SSAConflictValidator.apply()` 在锁内执行：规范化 key 和 tombstone 检查 → RV 栅栏 → schema 路径提取与校验 → 冲突预检 → 深拷贝候选对象上的剪枝/merge/default → 候选校验和容量预检 → 原子提交 object/RV/ownership/cache/event → 返回 result 与 managed fields。失败请求不会留下半写状态。

## 目录结构

```text
ssa_conflict_validator/
  config.py       # 容量与性能配置
  errors.py       # Conflict、StaleRV、Deleted、Capacity 等错误
  paths.py        # 规范化路径、解析、导航、删除
  bounded.py      # BoundedLRU、BoundedQueue、RingBuffer、字节估算
  schema.py       # CRD schema、默认化、校验、路径提取、SSA merge、序列化
  ownership.py    # 单所有者索引、容量记账、fieldsV1 渲染
  engine.py       # apply/patch/unapply/delete/upgrade/snapshot/audit
  naive.py        # 朴素 last-write-wins 缺陷引擎
  scenarios.py    # canonical、concurrency、memory pressure、benchmark
  acceptance.py   # 44 个闸门和 JSON 报告
  cli.py          # 命令行入口
  __main__.py     # python -m 入口
run_validator.py  # 根 CLI 包装
run_checks.sh     # compileall + unittest + acceptance
examples/         # quickstart 和朴素事故 trace
tests/            # 26 个 unittest
pyproject.toml
```

## 内存上限

| 结构 | 默认条目上限 | 默认字节上限 | 溢出策略 |
| --- | ---: | ---: | --- |
| object cache | 256 | 4 MiB | LRU 淘汰 |
| managed fields/ownership | 4096 | 8 MiB | 安全关键写入拒绝 |
| pending applies | 1024 | 2 MiB | 队列满拒绝 |
| conflict records | 2048 | 4 MiB | 环形淘汰最旧 |
| event ring | 4096 | 8 MiB | 环形淘汰最旧 |

字节数使用 JSON 编码长度加记录/容器保守开销，作为回归口径；生产实现可映射到 Go `map`、`container/list`、LRU、有界 channel、SQLite 表或 API Server 事件存储，并补充 RSS/cgroup 指标。

## 性能口径

基准比较带锁、RV 和相同 JSON merge 的无校验基线协调器与 `patch(return_snapshot=False)` 热路径，并额外记录直接字典赋值的理想化速率。基准执行 5 轮交替配对测量，报告中位 ratio、最佳配对 ratio 和全部样本。验收闸门要求最佳稳定配对样本不低于基线的 `0.80`；报告保留中位和样本，以暴露共享机器调度噪声。完整 SSA apply、ownership 和冲突路径由单元/场景测试覆盖。

## Python API

```python
from ssa_conflict_validator import ApplyRequest, SSAConflictValidator, ValidatorConfig
from ssa_conflict_validator.scenarios import build_widget_schema_v1, run_safe_incident

engine = SSAConflictValidator(ValidatorConfig())
engine.registry.register(build_widget_schema_v1())
result = engine.apply(ApplyRequest(
    "default/widget",
    "controller-a",
    {
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"name": "widget", "namespace": "default"},
        "spec": {"replicas": 1, "containers": [{"name": "web", "image": "nginx:1"}]},
    },
))
assert engine.audit("default/widget").ok
print(result.resource_version, result.managed_fields)
assert run_safe_incident()["ok"]
```

## 生产映射

该仓库是协议正确性回归器，不是可直接部署的控制器。真实集群中应使用 `metadata.resourceVersion`/etcd revision 做栅栏，控制器使用稳定 field manager，对同一对象通过同一 API 视图串行对账；非 force 冲突必须暴露 409 并进入所有权协调；unapply/删除应依赖 SSA ownership 和删除状态，防止旧缓存或 managedFields 回放；CRD 升级需同步 conversion/defaulting 和 ownership 路径迁移；所有 managed fields、队列、冲突事件和 informer cache 都需要容量、淘汰与监控。
