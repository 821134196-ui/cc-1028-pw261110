# diagcap — 本地诊断采集调度器

排查偶发卡顿需要线程、进程、磁盘快照，但**采集本身会暂停服务**。`diagcap` 在本地
按「单次耗时上限 + 事件优先级 + 每主机暂停预算」分配采集机会，并把同一主机上并发
到达的多个事故请求合并成一次物理采集——每个请求仍各自保留自己的时间窗口。

纯标准库，Python ≥ 3.10，无第三方依赖。

## 快速开始

```bash
python3 -m diagcap concurrent   # 两个事故同时打同一台主机
python3 -m diagcap slow         # 慢采集触发超时，保留部分结果
python3 -m diagcap noncoop      # 采集器不响应取消 → 超支、冻结、拒绝后续
python3 -m diagcap probe --delay-ms 200   # 真实读取本机 /proc
```

所有演练在虚拟时钟上运行，完全确定、可复现，不依赖真实等待。

```bash
python3 -m unittest discover -s tests -v
```

## 设计

### 1. 预算是主机维度，不是请求维度

同一台机器上一秒内来三个事故，服务只会被暂停一次。预算按主机累计
（`BudgetLedger`），申请时按单次上限预留、结束时按**实际暂停**多退少补。

关键时序：**准入只检查是否已冻结，执行前才预留**（`_reserve_for`）。如果在准入时
就预留，同一主机上排队的第二个请求会看到「剩余预算 0」而被误拒。

代价与补偿：

- 合作式采集器 —— 单次暂停被截断在上限内，永远不会超过已批准的额度。
- 不合作采集器（`cooperative=False`）—— 暂停会越过上限。此时结算记录
  `overrun_ns`、冻结该主机、拒绝后续请求。**预算是"预算"而不是硬性物理上限，
  所以这被显式建模、记录并冻结，而不是假装没发生。**

被拒绝的请求同样产出一条 `CaptureResult`（`actual_pause_ns=0`、`started_ns=None`），
因此「谁在什么时候因为什么被拒」都留在报表里，而不是只有成员级结果、组却消失。

`audit_budget()` 不信任调度器的内部计数：它从审计流水里逐条累加 `actual_ns`，
再与台账 `granted_ns` 交叉核对。两者不一致本身就是一条违规，因此记账 bug 会被
发现而不是被掩盖。`within_budget` 必须是精确不等式 `<=`。

### 2. 合并，但每个请求保留自己的窗口

`Group` 是一次物理采集；`Member` 是挂在它上面的一个请求。合并条件是
**同主机 + 同快照类型 + 仍可加入**：

- `pending` 组：无条件可加入（还没开始，合并零成本）。
- `running` 组：仅在 `join_grace_ns` 内可加入（已经抓到的数据仍能覆盖新窗口）。

`Group.merged_window()` 只用于调度展示，**从不写回成员**。报告里每个成员带：

- `window`：它原本关注的时间窗口，原样保留；
- `attribution`：快照区间相对该窗口的归属 —— `within` / `capture_before_window` /
  `capture_after_window`、重叠纳秒数、陈旧度，以及是否仍在 `max_relevance_lag_ns`
  内「relevant」。

这样两个事故共享一次暂停，但「A 的窗口被覆盖了 3 秒、B 的窗口在快照之后 17 秒」
这类事实不会被合并抹平。

### 3. 去重针对事故，不针对主机

同一 `dedupe_key` 在 `duplicate_suppression_ns` 内再次到达 → `DUPLICATE`：
不排队、不暂停，但依然为它计算自己的窗口归属，并指回已服务它的组。
失败/超时/取消的请求不会进入去重索引，重试会真正重新采集。

### 4. 超时与取消保留部分结果

采集器是生成器，通过 `yield` 表达「接下来暂停多久」或「记录一条已采到的信息」：

```python
def collector(ctx):
    yield Record("threads", {"count": 128})
    yield Pause(6 * SECONDS, label="抓堆栈")
    return ctx.finish({"stacks": ...})
```

超时/取消时调度器用 `ctx.snapshot_progress()` 构造 `artifact`（`complete=False`），
已经 `Record` 的内容一条不丢。真实暂停按 `now - started` 结算，取消发生在暂停
中途时，只记实际停掉的那一段。

### 5. 优先级、错峰与老化

- 有效耗时上限 = `min(优先级上限, 快照类型上限)`。
- `P0` 立即有资格；`P2/P3` 有更长的起始延迟，避免多个低优先级采集同时开始。
- 等待超过 `aging_step_ns` 后有效优先级逐级提升，防止低优先级永饿。
- 可选抢占：`preempt_priority_gap` 允许更高优先级打断合作式采集，被打断的成员
  重新排队（不合作采集器不会被抢占，因为它根本收不到信号）。

### 6. 同一主机串行

`_busy_hosts` 保证同一主机同时只有一次采集（无论合并与否），外加
`per_host_cooldown_ns` 给业务线程喘息；全局并发由 `global_concurrency` 限制。

## 模块

| 文件 | 职责 |
| --- | --- |
| `models.py` | 请求、窗口、组、预算台账、结果、配置、窗口归属计算 |
| `clock.py` | `VirtualClock`（可脚本化、可撤销定时器）与 `RealClock` |
| `collector.py` | 生成器式采集器：`Pause`/`Record`/`Note`/`Fail`；脚本与真实 /proc 两种实现 |
| `scheduler.py` | 状态机：准入、合并、排队、执行、超时/取消/抢占、结算 |
| `drill.py` | 预设演练场景与独立预算审计 |
| `__main__.py` | 命令行入口 |

## 演练场景

| 场景 | 验证点 |
| --- | --- |
| `concurrent` | 两个事故合并为一次 6s 暂停；两份窗口/归属各自保留 |
| `slow` | 6s 采集撞上 5s 上限 → `timeout`，保留 `threads_top` 部分结果，暂停不超预算 |
| `noncoop` | 15s 不可中断采集撞上 10s 预算 → `overrun=5s`、主机冻结、后续请求 `REJECTED` |

`noncoop` 的超支是**演练的预期结果**：`run_drill(..., expect_overrun_hosts={...})`
把它与「意外超支」区分开，后者才会让演练判失败。
