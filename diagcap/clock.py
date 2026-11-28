"""时钟与取消信号。

* ``VirtualClock``：可脚本化的虚拟时间，用于确定性演练。睡眠会按时间顺序触发
  预先注册的回调（例如"在 t=3s 取消某次采集"），并支持"观察到条件成立就提前
  醒来"，因此超时与取消在虚拟时间下也是精确的。
* ``RealClock``：真实单调时钟 + 可分片睡眠，取消/超时的检查粒度约 2ms。
"""

from __future__ import annotations

import heapq
import threading
import time
from typing import Callable

StopPredicate = Callable[[], bool]


class Clock:
    name = "clock"

    def now_ns(self) -> int:  # pragma: no cover - 抽象接口
        raise NotImplementedError

    def next_timer_ns(self) -> int | None:
        """外部注册的下一个定时器（没有则为 None）。"""
        return None

    def sleep(self, duration_ns: int, stop: StopPredicate | None = None) -> int:
        """睡眠最多 duration_ns；stop 为真时提前返回。返回实际经过的纳秒数。"""
        raise NotImplementedError


class TimerHandle:
    """可撤销的一次性定时器。撤销后即便已到期也不会触发。"""

    __slots__ = ("when_ns", "_entry")

    def __init__(self, when_ns: int, entry: list) -> None:
        self.when_ns = when_ns
        self._entry = entry

    def cancel(self) -> None:
        self._entry[3] = True

    @property
    def cancelled(self) -> bool:
        return bool(self._entry[3])


class VirtualClock(Clock):
    name = "virtual"

    def __init__(self, start_ns: int = 0) -> None:
        self._now = int(start_ns)
        # entry: [when_ns, seq, callback, cancelled, name]
        self._timers: list[list] = []
        self._seq = 0
        self._fired: list[tuple[int, str]] = []

    def now_ns(self) -> int:
        return self._now

    def at(self, when_ns: int, fn: Callable[[], None], name: str | None = None) -> TimerHandle:
        """注册一次性回调。同一时刻按注册顺序触发。"""
        if when_ns < self._now:
            raise ValueError(f"不能把回调定在过去：{when_ns} < {self._now}")
        self._seq += 1
        entry = [when_ns, self._seq, fn, False, name or getattr(fn, "__name__", "callback")]
        heapq.heappush(self._timers, entry)
        return TimerHandle(when_ns, entry)

    def after(self, delay_ns: int, fn: Callable[[], None], name: str | None = None) -> TimerHandle:
        return self.at(self._now + max(0, delay_ns), fn, name)

    def _discard_cancelled(self) -> None:
        while self._timers and self._timers[0][3]:
            heapq.heappop(self._timers)

    def fire_due(self) -> bool:
        """触发所有到期回调。返回是否触发了至少一个。"""
        fired = False
        while True:
            self._discard_cancelled()
            if not self._timers or self._timers[0][0] > self._now:
                return fired
            entry = heapq.heappop(self._timers)
            when, _, fn, cancelled, name = entry
            if cancelled:
                continue
            self._fired.append((when, name))
            fn()
            fired = True

    def next_timer_ns(self) -> int | None:
        self._discard_cancelled()
        return self._timers[0][0] if self._timers else None

    def sleep(self, duration_ns: int, stop: StopPredicate | None = None) -> int:
        if duration_ns < 0:
            raise ValueError("不能倒退时间")
        start = self._now
        target = start + duration_ns
        while True:
            if stop is not None and stop():
                return self._now - start
            next_ts = self.next_timer_ns()
            if next_ts is not None and next_ts <= target:
                self._now = max(self._now, next_ts)
                self.fire_due()
                if self._now >= target:
                    return self._now - start
                continue
            self._now = target
            return self._now - start

    def advance_to(self, when_ns: int, stop: StopPredicate | None = None) -> int:
        if when_ns < self._now:
            raise ValueError("不能倒退时间")
        return self.sleep(when_ns - self._now, stop)

    def advance_until_idle(self, *, max_steps: int = 100_000) -> None:
        """把剩余定时器全部触发完（不会凭空推进无人等待的时间）。"""
        for _ in range(max_steps):
            next_ts = self.next_timer_ns()
            if next_ts is None:
                return
            self.advance_to(max(self._now, next_ts))
        raise RuntimeError("定时器数量异常，可能存在自激回调")

    @property
    def fired_timers(self) -> list[tuple[int, str]]:
        return list(self._fired)


class RealClock(Clock):
    name = "monotonic"

    def __init__(self, tick_ns: int = 2_000_000) -> None:
        self._tick_ns = max(1, tick_ns)

    def now_ns(self) -> int:
        return time.monotonic_ns()

    def sleep(self, duration_ns: int, stop: StopPredicate | None = None) -> int:
        if duration_ns < 0:
            raise ValueError("不能倒退时间")
        start = time.monotonic_ns()
        target = start + duration_ns
        while True:
            now = time.monotonic_ns()
            if stop is not None and stop():
                return now - start
            remaining = target - now
            if remaining <= 0:
                return now - start
            time.sleep(min(remaining, self._tick_ns) / 1e9)


class CancelToken:
    """线程安全取消信号，虚拟/真实时钟通用。"""

    __slots__ = ("_event", "reason")

    def __init__(self) -> None:
        self._event = threading.Event()
        self.reason: str | None = None

    def set(self, reason: str | None = None) -> None:
        if reason is not None and self.reason is None:
            self.reason = reason
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()

    def wait(self, timeout_ns: int) -> bool:
        return self._event.wait(max(0, timeout_ns) / 1e9)


__all__ = ["CancelToken", "Clock", "RealClock", "VirtualClock"]