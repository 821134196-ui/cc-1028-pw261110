"""本地采集调度器：时钟无关的协作式状态机。

核心不变量
----------
1. 同一主机同一时刻最多一次采集（``_busy_hosts``），全局并发受 ``global_concurrency``。
2. 每次物理采集开始前，已为其**完整耗时上限**预留主机预算；结束时按实际暂停多退
   少补。因此并发批准多个组不会把同一台主机透支。
3. 合并只发生在物理采集层面：一个 ``Group`` 服务多个请求，每个 ``Member`` 保留自己
   的 ``window`` / ``priority`` / ``requested_at``，报表按成员分别计算时间归属。
4. 同一 ``dedupe_key`` 在抑制窗口内重复到达 → ``DUPLICATE``，不排队、不暂停。
5. 超时/取消保留 ``ctx.checkpoint`` 产生的部分结果，并按实际暂停结算。
6. 同一主机累计暂停超出预算 → 记录 overrun 并冻结，后续请求 ``REJECTED``。

调度器本身不 sleep、不读墙钟：``tick()`` 依据注入的 ``Clock`` 推进。虚拟时钟下
由 ``settle()`` 精确跳到下一个事件；真实时钟下由 ``SchedulerThread`` 周期性 tick。
"""

from __future__ import annotations

import itertools
import threading
from dataclasses import dataclass
from typing import Iterable

from .clock import CancelToken, Clock
from .collector import CaptureContext, Fail, LocalCollector, Note, Pause, Record
from .models import (
    NS_MS,
    Admission,
    BudgetLedger,
    CaptureArtifact,
    CaptureCancelled,
    CaptureError,
    CaptureRequest,
    CaptureResult,
    CaptureTimeout,
    Group,
    Member,
    MemberResult,
    Outcome,
    SchedulerConfig,
    SnapshotKind,
    window_attribution,
)


class SchedulerError(RuntimeError):
    pass


@dataclass
class _Run:
    group: Group
    ctx: CaptureContext
    gen: object
    cancel: CancelToken
    collector: LocalCollector
    reserved_ns: int
    cap_ns: int
    pause_until_ns: int | None = None
    finished: bool = False

    @property
    def group_id(self) -> str:
        return self.group.group_id

    @property
    def cooperative(self) -> bool:
        return self.collector.cooperative


class Scheduler:
    def __init__(
        self,
        config: SchedulerConfig | None = None,
        *,
        clock: Clock,
        collectors: dict[SnapshotKind, LocalCollector] | LocalCollector | None = None,
    ) -> None:
        from .collector import ScriptedCollector

        self.config = config or SchedulerConfig()
        self.clock = clock
        if collectors is None:
            one = ScriptedCollector()
            self._collectors = {k: one for k in SnapshotKind}
        elif isinstance(collectors, LocalCollector):
            self._collectors = {k: collectors for k in SnapshotKind}
        else:
            missing = set(SnapshotKind) - set(collectors)
            if missing:
                raise ValueError(f"缺少采集器: {sorted(k.value for k in missing)}")
            self._collectors = dict(collectors)

        self.budget = BudgetLedger(self.config)
        for host, limit in self.config.host_budget_overrides.items():
            self.budget.set_limit(host, limit)

        self._lock = threading.RLock()
        self._group_seq = itertools.count(1)
        self._pending: list[Group] = []
        self._running: dict[str, _Run] = {}
        self._busy_hosts: set[str] = set()
        self._last_done: dict[str, int] = {}
        self._groups: dict[str, Group] = {}
        self._result_list: list[CaptureResult] = []
        self._member_results: dict[str, MemberResult] = {}
        self._dedupe: dict[tuple[str, SnapshotKind, str], CaptureResult] = {}
        self._known_ids: set[str] = set()
        self._closed = False
        self.timeline: list[dict] = []

    # ------------------------------------------------------------------ 查询
    @property
    def results(self) -> list[CaptureResult]:
        return list(self._result_list)

    @property
    def member_results(self) -> dict[str, MemberResult]:
        return dict(self._member_results)

    def member_result(self, request_id: str) -> MemberResult:
        return self._member_results[request_id]

    @property
    def pending_groups(self) -> list[Group]:
        return list(self._pending)

    @property
    def running_groups(self) -> list[Group]:
        return [r.group for r in self._running.values()]

    @property
    def idle(self) -> bool:
        return not self._running and not self._pending

    def _log(self, event: str, **fields) -> None:
        self.timeline.append({"at_ns": self.clock.now_ns(), "event": event, **fields})

    # ------------------------------------------------------------------ 准入
    def submit(self, request: CaptureRequest) -> Admission:
        with self._lock:
            if self._closed:
                raise SchedulerError("调度器已关闭")
            if request.request_id in self._known_ids:
                raise SchedulerError(f"request_id 重复: {request.request_id}")
            self._known_ids.add(request.request_id)
            now = self.clock.now_ns()

            if request.dedupe_key:
                prior = self._dedupe.get((request.host, request.kind, request.dedupe_key))
                if prior is not None and now - prior.ended_ns <= self.config.duplicate_suppression_ns:
                    self._store_member(
                        MemberResult(
                            request_id=request.request_id,
                            host=request.host,
                            kind=request.kind,
                            priority=request.priority,
                            window=request.window,
                            admission=Admission.DUPLICATE,
                            outcome=Outcome.DUPLICATE,
                            served_by_group_id=prior.group_id,
                            joined_running=False,
                            attribution=window_attribution(
                                request.window, prior.pause_interval, self.config.max_relevance_lag_ns
                            ),
                            reason="同一事故在抑制窗口内已有成功快照",
                        )
                    )
                    self._log(
                        "duplicate",
                        request_id=request.request_id,
                        group_id=prior.group_id,
                        host=request.host,
                        kind=request.kind.value,
                    )
                    return Admission.DUPLICATE

            if self.budget.state(request.host).frozen:
                self._reject(request, "主机累计暂停超出预算，已冻结")
                return Admission.REJECTED

            target = self._find_joinable(request, now)
            if target is not None:
                member = self._make_member(request, now)
                member.joined_running = target.state == "running"
                target.members.append(member)
                self._log(
                    "merged",
                    group_id=target.group_id,
                    request_id=request.request_id,
                    host=request.host,
                    kind=request.kind.value,
                    running=member.joined_running,
                )
                return Admission.MERGED

            return self._open_group(request, now)

    def _open_group(
        self,
        request: CaptureRequest,
        now: int,
        members: list[Member] | None = None,
        *,
        eligible_at_ns: int | None = None,
    ) -> Admission:
        members = members or [self._make_member(request, now)]
        group_id = self._new_group_id()
        group = Group(
            group_id=group_id,
            seq=int(group_id[1:]),
            host=request.host,
            kind=request.kind,
            created_ns=now,
            eligible_at_ns=(
                now + self.config.start_delay_for(request.priority)
                if eligible_at_ns is None
                else eligible_at_ns
            ),
            members=members,
        )
        state = self.budget.state(request.host)
        if state.frozen:
            self._reject(request, "主机累计暂停超出预算，已冻结")
            return Admission.REJECTED
        # 准入时不预留：同一主机上的多个请求会排队，真正开始时才占用预算。
        # 若在此处预留，排队的第二个请求会看到"剩余预算 0"而被误拒。
        cap = self.config.max_duration_for(
            request.host, request.kind, min(m.priority for m in members)
        )
        group.reserved_ns = 0
        group.cap_ns = cap
        self._groups[group.group_id] = group
        self._pending.append(group)
        self._log(
            "accepted",
            group_id=group.group_id,
            request_id=request.request_id,
            host=request.host,
            kind=request.kind.value,
            priority=request.priority.name,
            cap_ns=cap,
        )
        return Admission.ACCEPTED

    def submit_many(self, requests: Iterable[CaptureRequest]) -> dict[str, Admission]:
        return {r.request_id: self.submit(r) for r in requests}

    def cancel(self, request_id: str, reason: str = "请求方撤销") -> bool:
        with self._lock:
            if request_id in self._member_results or request_id not in self._known_ids:
                return False
            for group in self._groups.values():
                if group.state == "done":
                    continue
                for member in group.members:
                    if member.request_id != request_id or not member.active:
                        continue
                    member.cancelled = True
                    member.cancel_reason = reason
                    self._log("cancel", request_id=request_id, group_id=group.group_id, reason=reason)
                    if not group.active_members:
                        if group.state == "pending":
                            self._abandon_pending(group, reason)
                        else:
                            run = self._running.get(group.group_id)
                            if run is not None:
                                run.cancel.set(reason)
                    return True
            return False

    # ------------------------------------------------------------------ 驱动
    def tick(self, now_ns: int | None = None) -> list[CaptureResult]:
        """推进状态机；返回本次新产生的 CaptureResult。"""
        with self._lock:
            before = len(self._result_list)
            now = self.clock.now_ns() if now_ns is None else now_ns
            self._expire(now)
            self._poll_runs(now)
            self._start_ready(now)
            return self._result_list[before:]

    def next_wakeup_ns(self) -> int | None:
        """下一个可能改变状态的时刻；None 表示没有可等待的事件。"""
        with self._lock:
            now = self.clock.now_ns()
            candidates: list[int] = []
            for run in self._running.values():
                if run.pause_until_ns is not None:
                    candidates.append(run.pause_until_ns)
                    if run.cooperative:
                        candidates.append(run.ctx.deadline_ns)
                else:
                    candidates.append(run.ctx.deadline_ns)
            for group in self._pending:
                candidates.append(group.eligible_at_ns)
                candidates.extend(m.deadline_ns for m in group.active_members)
            for host, last in self._last_done.items():
                if any(g.host == host for g in self._pending):
                    candidates.append(last + self.config.per_host_cooldown_ns)
            future = [c for c in candidates if c > now]
            return min(future) if future else None

    def settle(self, *, max_steps: int = 10_000_000) -> list[CaptureResult]:
        """虚拟时钟专用：跳到下一个事件并执行，直到队列与时钟定时器都清空。

        每遇到一次定时器回调就返回并重新 tick：这样中途提交的高优先级请求、
        取消信号能被立刻处理，而不是等时钟一路走到底。
        """
        if self.clock.name != "virtual":
            raise SchedulerError("settle 只用于虚拟时钟")
        for _ in range(max_steps):
            self.tick()
            if self.idle and self.clock.next_timer_ns() is None:
                return self.results
            candidates: list[int] = []
            nxt = self.next_wakeup_ns()
            if nxt is not None:
                candidates.append(nxt)
            timer_ts = self.clock.next_timer_ns()
            if timer_ts is not None:
                candidates.append(timer_ts)
            if not candidates:
                raise SchedulerError("仍有未完成工作，却没有任何可等待的事件")
            self._advance(min(candidates))
        raise RuntimeError("调度器疑似无法进入空闲状态")

    def _advance(self, target_ns: int) -> int:
        advance_to = getattr(self.clock, "advance_to", None)
        if advance_to is None:
            return 0
        fired_before = len(self.clock.fired_timers)
        active = list(self._running.values())

        def should_stop() -> bool:
            # 取消/抢占信号出现，或任何外部定时器触发（可能提交/取消）
            if len(self.clock.fired_timers) != fired_before:
                return True
            return self._interrupted(active)

        return advance_to(target_ns, stop=should_stop)

    @staticmethod
    def _interrupted(runs: list[_Run]) -> bool:
        return any(r.cooperative and r.cancel.is_set() and not r.finished for r in runs)

    def run_until_idle(self, *, max_wait_s: float = 30.0) -> list[CaptureResult]:
        """真实时钟下等待队列清空。"""
        import time

        deadline = time.monotonic() + max_wait_s
        while True:
            self.tick()
            if self.idle:
                return self.results
            if time.monotonic() > deadline:
                raise TimeoutError("调度器未在给定时间内空闲")
            time.sleep(0.002)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            for run in list(self._running.values()):
                run.cancel.set("调度器关闭")

    # ------------------------------------------------------------------ 开始
    def _new_group_id(self) -> str:
        return f"g{next(self._group_seq):04d}"

    def _make_member(self, request: CaptureRequest, now: int) -> Member:
        return Member(
            request_id=request.request_id,
            host=request.host,
            kind=request.kind,
            priority=request.priority,
            window=request.window,
            requested_at_ns=now,
            source=request.source,
            dedupe_key=request.dedupe_key,
            deadline_ns=now + self.config.ttl_for(request.priority),
        )

    def _find_joinable(self, request: CaptureRequest, now: int) -> Group | None:
        best: Group | None = None
        for group in self._groups.values():
            if group.host != request.host or group.kind != request.kind:
                continue
            if group.state == "done" or not group.active_members:
                continue
            # 组内所有活跃成员都已超过等待上限：不再收人
            if not any(now <= m.deadline_ns for m in group.active_members):
                continue
            if group.state == "pending":
                if best is None or group.seq < best.seq:
                    best = group
            elif group.state == "running" and group.started_ns is not None:
                if now - group.started_ns <= self.config.join_grace_ns:
                    if best is None or group.seq < best.seq:
                        best = group
        return best

    def _effective_priority(self, group: Group, now: int) -> int:
        active = group.active_members or group.members
        base = min(m.priority.value for m in active)
        if self.config.aging_step_ns > 0:
            waited = max(0, now - min(m.requested_at_ns for m in active))
            base = max(0, base - waited // self.config.aging_step_ns)
        return base

    def _order_key(self, group: Group, now: int) -> tuple:
        return (self._effective_priority(group, now), group.deadline_ns, group.seq)

    def _host_ready(self, host: str, now: int) -> bool:
        if host in self._busy_hosts:
            return False
        last = self._last_done.get(host)
        return last is None or now - last >= self.config.per_host_cooldown_ns

    def _start_ready(self, now: int) -> None:
        while len(self._running) < self.config.global_concurrency:
            ready = [
                g for g in self._pending if now >= g.eligible_at_ns and self._host_ready(g.host, now)
            ]
            if not ready:
                return
            ready.sort(key=lambda g: self._order_key(g, now))
            for group in ready:
                if self._reserve_for(group):
                    self._pending.remove(group)
                    self._begin(group, now)
                    break
                # 预算不足：该组所有成员被拒，继续尝试下一组
            else:
                return

    def _reserve_for(self, group: Group) -> bool:
        """执行前预留。按剩余额度收缩本次上限；不足最小片则拒绝整组。"""
        state = self.budget.state(group.host)
        cap = min(group.cap_ns or state.remainder_ns, state.remainder_ns)
        # 剩余预算不足一个"有意义的最小片"时不再开新采集，避免为了几毫秒
        # 再暂停一次服务、并且把预算尾巴耗尽。
        affordable = state.remainder_ns >= self.config.min_useful_duration_ns and cap > 0
        if state.frozen or not affordable:
            reason = (
                f"主机剩余预算 {max(0, state.remainder_ns) / NS_MS:.0f}ms 小于最小采集片 "
                f"{self.config.min_useful_duration_ns / NS_MS:.0f}ms"
            )
            if state.frozen:
                reason = "主机累计暂停超出预算，已冻结"
            self._pending.remove(group)
            self._reject_group(group, reason)
            self._log("rejected_group", group_id=group.group_id, host=group.host, reason=reason)
            return False
        if not self.budget.try_reserve(group.host, cap):
            self._pending.remove(group)
            self._reject_group(group, "主机预算预留失败")
            return False
        group.reserved_ns = cap
        group.cap_ns = cap
        return True

    def _reject_group(self, group: Group, reason: str) -> None:
        group.state = "done"
        group.ended_ns = self.clock.now_ns()
        group.outcome = Outcome.REJECTED
        self._reject_members(group.members, reason)
        # 被拒也是一次可观测的调度决定：必须产出 CaptureResult，否则这组请求
        # 会从报表里消失（只有 member_results、没有对应组记录）。
        self._result_list.append(
            CaptureResult(
                group_id=group.group_id,
                host=group.host,
                kind=group.kind,
                priority=group.priority,
                outcome=Outcome.REJECTED,
                members=[self._member_results[m.request_id] for m in group.members],
                started_ns=None,
                ended_ns=group.ended_ns,
                actual_pause_ns=0,
                reserved_ns=group.reserved_ns,
                overrun_ns=0,
                notes=[reason],
            )
        )
        self._log("rejected_group", group_id=group.group_id, host=group.host, reason=reason)

    def _reject_members(self, members: list[Member], reason: str) -> None:
        for member in members:
            self._store_member(
                MemberResult(
                    request_id=member.request_id,
                    host=member.host,
                    kind=member.kind,
                    priority=member.priority,
                    window=member.window,
                    admission=Admission.REJECTED,
                    outcome=Outcome.REJECTED,
                    served_by_group_id=None,
                    joined_running=member.joined_running,
                    attribution=window_attribution(
                        member.window, None, self.config.max_relevance_lag_ns
                    ),
                    reason=reason,
                )
            )
            self._log("rejected", request_id=member.request_id, host=member.host, reason=reason)

    def _begin(self, group: Group, now: int) -> None:
        group.state = "running"
        group.started_ns = now
        group.cap_ns = group.reserved_ns
        self._busy_hosts.add(group.host)
        cancel = CancelToken()
        ctx = CaptureContext(
            group_id=group.group_id,
            host=group.host,
            kind=group.kind,
            windows=tuple(m.window for m in group.active_members),
            clock=self.clock,
            started_ns=now,
            deadline_ns=now + group.reserved_ns,
        )
        collector = self._collectors[group.kind]
        run = _Run(
            group=group,
            ctx=ctx,
            gen=collector.open(ctx),
            cancel=cancel,
            collector=collector,
            reserved_ns=group.reserved_ns,
            cap_ns=group.reserved_ns,
        )
        self._running[group.group_id] = run
        self._log(
            "started",
            group_id=group.group_id,
            host=group.host,
            kind=group.kind.value,
            priority=group.priority.name,
            cap_ns=run.cap_ns,
        )
        self._pump(run, now)

    # ------------------------------------------------------------------ 推进
    def _pump(self, run: _Run, now: int) -> None:
        """推进生成器到下一次暂停点或结束。不推进时钟。"""
        ctx = run.ctx
        while not run.finished:
            if run.cancel.is_set():
                self._terminate(run, run.cancel.reason or "已取消")
                return
            if ctx.now_ns >= ctx.deadline_ns:
                self._terminate(run, "超出单次耗时上限")
                return
            preemptor = self._pick_preemptor(run, ctx.now_ns)
            if preemptor is not None:
                self._terminate(run, f"被更高优先级组 {preemptor} 抢占", preempted_by=preemptor)
                return
            try:
                action = next(run.gen)
            except StopIteration as stop:
                artifact = stop.value
                if not isinstance(artifact, CaptureArtifact):
                    self._finish(
                        run,
                        Outcome.FAILED,
                        ctx.finish({"partial": True}, complete=False),
                        f"采集器返回了非 artifact: {artifact!r}",
                    )
                    return
                self._finish(
                    run,
                    Outcome.SUCCESS if artifact.complete else Outcome.FAILED,
                    artifact,
                    None if artifact.complete else "采集未完成",
                )
                return
            except CaptureCancelled as exc:
                self._finish(
                    run,
                    Outcome.CANCELLED,
                    exc.artifact or ctx.finish({"partial": True}, complete=False),
                    str(exc),
                )
                return
            except CaptureTimeout as exc:
                self._finish(
                    run,
                    Outcome.TIMEOUT,
                    exc.artifact or ctx.finish({"partial": True}, complete=False),
                    str(exc),
                )
                return
            except CaptureError as exc:
                self._finish(
                    run,
                    Outcome.FAILED,
                    exc.artifact or ctx.finish({"partial": True}, complete=False),
                    str(exc),
                )
                return
            except Exception as exc:  # 采集器 bug 不能拖垮调度器
                self._finish(
                    run,
                    Outcome.FAILED,
                    ctx.finish({"partial": True}, complete=False),
                    f"采集器异常: {exc!r}",
                )
                return

            if isinstance(action, Record):
                ctx.checkpoint(action.label, **action.facts)
                continue
            if isinstance(action, Note):
                ctx.note(action.text)
                continue
            if isinstance(action, Fail):
                self._finish(
                    run,
                    Outcome.FAILED,
                    ctx.finish({"partial": True}, complete=False),
                    action.message,
                )
                return
            if not isinstance(action, Pause):
                raise SchedulerError(f"采集器 yield 了未知动作: {action!r}")

            # 暂停点不覆盖同名 Record：只记录暂停本身
            if action.label:
                ctx.checkpoint(f"pause:{action.label}", paused_ns=action.duration_ns)
            # 合作式采集器：暂停最多到耗时上限；不合作者：暂停到底，超出的部分
            # 会在结算时成为 overrun 并冻结主机预算。
            end = ctx.now_ns + action.duration_ns
            target = min(end, ctx.deadline_ns) if run.cooperative else end
            if target <= ctx.now_ns:
                if ctx.now_ns >= ctx.deadline_ns:
                    self._terminate(run, "超出单次耗时上限")
                    return
                continue
            run.pause_until_ns = target
            self._log(
                "pause",
                group_id=run.group_id,
                label=action.label,
                until_ns=target,
                cooperative=run.cooperative,
            )
            return

    def _poll_runs(self, now: int) -> None:
        for run in list(self._running.values()):
            if run.finished:
                continue
            if run.pause_until_ns is not None and now < run.pause_until_ns:
                # 仍在暂停中：合作式采集器可被取消/超时/抢占打断；不合作者等它醒
                if run.cooperative:
                    if run.cancel.is_set():
                        self._terminate(run, run.cancel.reason or "已取消")
                    elif now >= run.ctx.deadline_ns:
                        self._terminate(run, "超出单次耗时上限")
                    else:
                        preemptor = self._pick_preemptor(run, now)
                        if preemptor is not None:
                            self._terminate(
                                run,
                                f"被更高优先级组 {preemptor} 抢占",
                                preempted_by=preemptor,
                            )
                continue
            # 暂停已结束（或从未暂停）：先处理取消/超时，再继续生成器
            if run.cancel.is_set():
                self._terminate(run, run.cancel.reason or "已取消")
                continue
            if now >= run.ctx.deadline_ns:
                self._terminate(run, "超出单次耗时上限")
                continue
            preemptor = self._pick_preemptor(run, now)
            if preemptor is not None:
                self._terminate(run, f"被更高优先级组 {preemptor} 抢占", preempted_by=preemptor)
                continue
            if run.pause_until_ns is not None:
                self._log("pause_done", group_id=run.group_id, at_ns=now)
                run.pause_until_ns = None
            self._pump(run, now)

    def _pick_preemptor(self, run: _Run, now: int) -> str | None:
        gap = self.config.preempt_priority_gap
        if gap is None or not run.cooperative:
            return None
        current = run.group.priority.value
        candidates = [
            g
            for g in self._pending
            if g.host == run.group.host
            and g.eligible_at_ns <= now
            and self._effective_priority(g, now) + gap <= current
        ]
        if not candidates:
            return None
        candidates.sort(key=lambda g: self._order_key(g, now))
        return candidates[0].group_id

    def _terminate(self, run: _Run, reason: str, *, preempted_by: str | None = None) -> None:
        try:
            gen = run.gen
            if hasattr(gen, "close"):
                gen.close()
        except Exception:
            pass
        artifact = run.ctx.finish({"partial": True, "aborted": reason}, complete=False)
        timed_out = "耗时上限" in reason
        self._finish(
            run,
            Outcome.TIMEOUT if timed_out else Outcome.CANCELLED,
            artifact,
            reason,
            preempted_by=preempted_by,
        )

    def _finish(
        self,
        run: _Run,
        outcome: Outcome,
        artifact: CaptureArtifact,
        reason: str | None,
        *,
        preempted_by: str | None = None,
    ) -> CaptureResult:
        group = run.group
        if run.finished:
            return self._result_list[-1]
        run.finished = True
        now = self.clock.now_ns()
        self._running.pop(group.group_id, None)
        self._busy_hosts.discard(group.host)
        self._last_done[group.host] = now
        group.state = "done"
        group.ended_ns = now
        group.outcome = outcome
        group.timed_out = outcome is Outcome.TIMEOUT
        started = group.started_ns if group.started_ns is not None else now
        actual_ns = max(0, now - started)
        priority = group.priority
        overrun = self.budget.settle(
            group.host,
            priority,
            run.reserved_ns,
            actual_ns,
            group_id=group.group_id,
            request_ids=group.request_ids,
            outcome=outcome,
        )
        if overrun > 0:
            self.budget.freeze(group.host)
            self._log("budget_frozen", host=group.host, overrun_ns=overrun)
        interval: tuple[int, int] = (started, now)

        members: list[MemberResult] = []
        for member in group.members:
            if member.cancelled:
                m_outcome, m_reason = Outcome.CANCELLED, member.cancel_reason
            elif member.expired:
                m_outcome, m_reason = Outcome.EXPIRED, "等待超时"
            else:
                m_outcome = outcome
                m_reason = (
                    "并入进行中的采集"
                    if member.joined_running and outcome is Outcome.SUCCESS
                    else reason
                )
            mr = MemberResult(
                request_id=member.request_id,
                host=group.host,
                kind=group.kind,
                priority=member.priority,
                window=member.window,
                admission=Admission.MERGED if len(group.members) > 1 else Admission.ACCEPTED,
                outcome=m_outcome,
                served_by_group_id=group.group_id,
                joined_running=member.joined_running,
                attribution=window_attribution(
                    member.window, interval, self.config.max_relevance_lag_ns
                ),
                reason=m_reason,
                cancelled=member.cancelled,
            )
            self._store_member(mr)
            members.append(mr)

        result = CaptureResult(
            group_id=group.group_id,
            host=group.host,
            kind=group.kind,
            priority=priority,
            outcome=outcome,
            members=members,
            started_ns=group.started_ns,
            ended_ns=now,
            actual_pause_ns=actual_ns,
            reserved_ns=run.reserved_ns,
            overrun_ns=overrun,
            artifact=artifact,
            notes=[reason] if reason else [],
            preempted_by=preempted_by,
        )
        self._result_list.append(result)
        if outcome is Outcome.SUCCESS:
            for member in group.members:
                if member.dedupe_key:
                    self._dedupe[(member.host, member.kind, member.dedupe_key)] = result
        self._log(
            "finished",
            group_id=group.group_id,
            host=group.host,
            kind=group.kind.value,
            outcome=outcome.value,
            actual_ns=actual_ns,
            reserved_ns=run.reserved_ns,
            overrun_ns=overrun,
            preempted_by=preempted_by,
        )
        if preempted_by and self.config.requeue_preempted:
            self._requeue(group, now)
        return result

    def _requeue(self, group: Group, now: int) -> None:
        survivors = [m.clone() for m in group.active_members]
        if not survivors:
            return
        # 重新排队时不占用预算；真正开始时再由 _reserve_for 预留。
        group_id = self._new_group_id()
        new_group = Group(
            group_id=group_id,
            seq=int(group_id[1:]),
            host=group.host,
            kind=group.kind,
            created_ns=now,
            eligible_at_ns=now + self.config.start_delay_for(group.priority),
            members=survivors,
            cap_ns=self.config.max_duration_for(group.host, group.kind, group.priority),
        )
        self._groups[group_id] = new_group
        self._pending.append(new_group)
        self._log(
            "requeued",
            group_id=group_id,
            previous_group_id=group.group_id,
            request_ids=[m.request_id for m in survivors],
        )

    # ------------------------------------------------------------------ 过期/放弃/拒绝
    def _expire(self, now: int) -> None:
        for group in list(self._pending):
            if not any(now > m.deadline_ns for m in group.active_members):
                continue
            for member in group.active_members:
                if now > member.deadline_ns:
                    member.expired = True
                    self._log("expired_member", group_id=group.group_id, request_id=member.request_id)
            if group.active_members:
                continue
            self._pending.remove(group)
            group.state = "done"
            self.budget.release(group.host, group.reserved_ns)
            members = []
            for member in group.members:
                mr = MemberResult(
                    request_id=member.request_id,
                    host=group.host,
                    kind=group.kind,
                    priority=member.priority,
                    window=member.window,
                    admission=Admission.ACCEPTED,
                    outcome=Outcome.EXPIRED,
                    served_by_group_id=None,
                    joined_running=member.joined_running,
                    attribution=window_attribution(
                        member.window, None, self.config.max_relevance_lag_ns
                    ),
                    reason="等待超时，未执行",
                    cancelled=True,
                )
                self._store_member(mr)
                members.append(mr)
            self._result_list.append(
                CaptureResult(
                    group_id=group.group_id,
                    host=group.host,
                    kind=group.kind,
                    priority=group.priority,
                    outcome=Outcome.EXPIRED,
                    members=members,
                    started_ns=None,
                    ended_ns=now,
                    actual_pause_ns=0,
                    reserved_ns=group.reserved_ns,
                    overrun_ns=0,
                    notes=["等待超时，未暂停服务"],
                )
            )
            self._log("expired_group", group_id=group.group_id, host=group.host)

    def _abandon_pending(self, group: Group, reason: str) -> None:
        if group in self._pending:
            self._pending.remove(group)
        group.state = "done"
        self.budget.release(group.host, group.reserved_ns)
        now = self.clock.now_ns()
        members = []
        for member in group.members:
            mr = MemberResult(
                request_id=member.request_id,
                host=group.host,
                kind=group.kind,
                priority=member.priority,
                window=member.window,
                admission=Admission.ACCEPTED,
                outcome=Outcome.CANCELLED,
                served_by_group_id=None,
                joined_running=member.joined_running,
                attribution=window_attribution(member.window, None, self.config.max_relevance_lag_ns),
                reason=member.cancel_reason or reason,
                cancelled=True,
            )
            self._store_member(mr)
            members.append(mr)
        self._result_list.append(
            CaptureResult(
                group_id=group.group_id,
                host=group.host,
                kind=group.kind,
                priority=group.priority,
                outcome=Outcome.CANCELLED,
                members=members,
                started_ns=None,
                ended_ns=now,
                actual_pause_ns=0,
                reserved_ns=group.reserved_ns,
                overrun_ns=0,
                notes=["开始前全部取消，未暂停服务"],
            )
        )
        self._log("abandoned", group_id=group.group_id, host=group.host, reason=reason)

    def _reject(self, request: CaptureRequest, reason: str) -> None:
        self._store_member(
            MemberResult(
                request_id=request.request_id,
                host=request.host,
                kind=request.kind,
                priority=request.priority,
                window=request.window,
                admission=Admission.REJECTED,
                outcome=Outcome.REJECTED,
                served_by_group_id=None,
                joined_running=False,
                attribution=window_attribution(request.window, None, self.config.max_relevance_lag_ns),
                reason=reason,
            )
        )
        self._log("rejected", request_id=request.request_id, host=request.host, reason=reason)

    def _store_member(self, mr: MemberResult) -> None:
        self._member_results[mr.request_id] = mr


class SchedulerThread:
    """真实时钟驱动线程。"""

    def __init__(self, scheduler: Scheduler, *, interval_ns: int = 2 * NS_MS) -> None:
        self.scheduler = scheduler
        self.interval_ns = interval_ns
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self.error: BaseException | None = None

    def start(self) -> "SchedulerThread":
        if self._thread is not None:
            raise RuntimeError("已启动")
        self._thread = threading.Thread(target=self._loop, name="diagcap-scheduler", daemon=True)
        self._thread.start()
        return self

    def _loop(self) -> None:
        try:
            while not self._stop.is_set():
                self.scheduler.tick()
                self._stop.wait(self.interval_ns / 1e9)
        except BaseException as exc:  # pragma: no cover - 线程兜底
            self.error = exc

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout)
            self._thread = None

    def __enter__(self) -> "SchedulerThread":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()


__all__ = ["Scheduler", "SchedulerError", "SchedulerThread"]