"""进程内线程栈采样器。

设计要点
--------
* 一条后台「采样器线程」按单调时钟（``time.monotonic_ns``）的 100 毫秒刻度
  醒来，所有采样任务（:class:`SamplingSession`）共用这一条节拍。
* 同一刻度上若有多个任务「到点」，只做一次真实的取栈动作
  （``sys._current_frames()``），结果分发给每个到点任务。
* 采样器线程睡过头而错过的刻度不会补采：每个任务对每个错过的到点刻度
  记一次漏采（``missed``），之后按原计划继续。
* 单个任务取消不影响其他任务；任务到期或取消后定稿，报告快照不再变化。
"""

from __future__ import annotations

import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

TICK_NS = 100_000_000  # 单调时钟 100 毫秒刻度
ALLOWED_INTERVALS_MS = (100, 200, 400)
MAX_DURATION_S = 3600.0


def _ceil_div(a: int, b: int) -> int:
    """对可能为负的整数做向上取整除法（Python 的 // 是向下取整）。"""
    return -((-a) // b)


def first_due_at_or_after(tick: int, start_tick: int, step: int) -> Optional[int]:
    """返回不小于 ``tick`` 的第一个到点刻度；任务范围外返回 ``None``。"""
    if tick < start_tick:
        return start_tick
    n = _ceil_div(tick - start_tick, step)
    return start_tick + n * step


def due_count_in_range(start_tick: int, step: int, end_tick: int,
                       lo_exclusive: int, hi_inclusive: int) -> int:
    """统计区间 ``(lo_exclusive, hi_inclusive]`` 内的到点刻度个数。

    到点刻度为 ``start_tick + k*step``，且满足 ``tick < end_tick``。
    """
    if hi_inclusive <= lo_exclusive:
        return 0
    first = first_due_at_or_after(lo_exclusive + 1, start_tick, step)
    if first is None or first > min(hi_inclusive, end_tick - 1):
        return 0
    last = min(hi_inclusive, end_tick - 1)
    return (last - first) // step + 1


def extract_target_stack(target_ident: int) -> List[str]:
    """取目标线程当前的调用栈，返回从外到内的帧描述列表。

    线程已消失（例如已退出）时返回空列表，由调用方记为一次真实取栈
    （取栈动作确实发生了，只是目标不存在）。
    """
    frame = sys._current_frames().get(target_ident)
    frames: List[str] = []
    while frame is not None:
        code = frame.f_code
        frames.append(f"{code.co_filename}:{frame.f_lineno} in {code.co_name}()")
        frame = frame.f_back
    frames.reverse()
    return frames


@dataclass
class SamplingSession:
    """一份采样任务的全部状态。

    到点刻度集合为 ``start_tick, start_tick+step, ...``，均小于
    ``end_tick``；``step`` 为 1/2/4 个 100ms 刻度。
    """

    id: str
    duration_s: float
    interval_ms: int
    start_tick: int
    end_tick: int
    step: int
    created_monotonic_s: float
    stack_counts: Dict[str, int] = field(default_factory=dict)
    missed: int = 0
    canceled: bool = False
    finalized: bool = False
    finished_monotonic_s: Optional[float] = None
    report: Optional[dict] = None

    @property
    def planned_samples(self) -> int:
        # 跨度内的拍数 = ceil(跨度/步长)，例如跨度 5、步长 2 时有 3 拍。
        return _ceil_div(self.end_tick - self.start_tick, self.step)

    @property
    def collected(self) -> int:
        return sum(self.stack_counts.values())

    def is_due_at(self, tick: int) -> bool:
        if tick < self.start_tick or tick >= self.end_tick:
            return False
        return (tick - self.start_tick) % self.step == 0

    def snapshot(self) -> dict:
        """对外只读视图；定稿后返回的是定稿时冻结的报告快照。"""
        if self.finalized and self.report is not None:
            # 报告本身在定稿时构造为全新对象，后续不再被修改，直接返回即可。
            return self.report
        return {
            "id": self.id,
            "interval_ms": self.interval_ms,
            "duration_s": self.duration_s,
            "start_tick": self.start_tick,
            "end_tick": self.end_tick,
            "planned_samples": self.planned_samples,
            "collected": self.collected,
            "missed": self.missed,
            "canceled": self.canceled,
            "finalized": False,
            "stacks": [
                {"stack": key.split("\n"), "count": count}
                for key, count in sorted(
                    self.stack_counts.items(),
                    key=lambda kv: (-kv[1], kv[0]),
                )
            ],
        }


class Sampler:
    """单条后台线程驱动的多任务栈采样器。"""

    def __init__(
        self,
        target_ident: int,
        *,
        stack_provider: Optional[Callable[[int], List[str]]] = None,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        sleeper: Optional[Callable[[], object]] = None,
    ) -> None:
        self._target_ident = target_ident
        self._stack_provider = stack_provider or extract_target_stack
        self._clock_ns = clock_ns
        self._wakeup = threading.Event()

        def default_sleeper() -> None:
            # 睡到下一个 100ms 刻度边界，保证唤醒点不漂移、不漏刻度；
            # 新建/取消任务的提前唤醒只提前退出等待，处理仍以时钟刻度为准。
            self._wakeup.clear()
            now_ns = self._clock_ns()
            next_tick_ns = (_ceil_div(now_ns, TICK_NS) + 1) * TICK_NS
            self._wakeup.wait(timeout=max(0.0, (next_tick_ns - now_ns)) / 1e9)

        # 默认对齐 100ms 刻度等待；测试可注入假 sleeper 配合假时钟驱动。
        self._sleeper = sleeper or default_sleeper
        self._cond = threading.Condition()
        self._sessions: Dict[str, SamplingSession] = {}
        self._total_captures = 0  # 真实取栈次数（每次 sys._current_frames 调用）
        self._last_processed_tick: Optional[int] = None
        self._stop = False
        self._thread: Optional[threading.Thread] = None

    # ------------------------------------------------------------------ 生命周期
    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="stack-sampler", daemon=True
        )
        self._thread.start()

    def shutdown(self, timeout: float = 2.0) -> None:
        with self._cond:
            self._stop = True
            self._cond.notify_all()
        self._wakeup.set()
        if self._thread is not None:
            self._thread.join(timeout)

    # ------------------------------------------------------------------ 任务管理
    def start_session(self, session_id: str, duration_s: float,
                      interval_ms: int) -> SamplingSession:
        if interval_ms not in ALLOWED_INTERVALS_MS:
            raise ValueError(
                f"interval_ms 必须是 {ALLOWED_INTERVALS_MS} 之一"
            )
        if not isinstance(duration_s, (int, float)) or duration_s <= 0:
            raise ValueError("duration_s 必须为正数")
        if duration_s > MAX_DURATION_S:
            raise ValueError(f"duration_s 不能超过 {MAX_DURATION_S} 秒")
        now_ns = self._clock_ns()
        # 起点对齐到不早于当前时刻的下一个 100ms 刻度。
        start_tick = _ceil_div(now_ns, TICK_NS)
        step = interval_ms // 100
        ticks = max(1, round(duration_s * 1_000_000_000 / TICK_NS))
        end_tick = start_tick + ticks
        session = SamplingSession(
            id=session_id,
            duration_s=float(duration_s),
            interval_ms=interval_ms,
            start_tick=start_tick,
            end_tick=end_tick,
            step=step,
            created_monotonic_s=now_ns / 1_000_000_000,
        )
        with self._cond:
            if session_id in self._sessions:
                raise ValueError(f"采样任务 {session_id!r} 已存在")
            self._sessions[session_id] = session
        # 唤醒仅用于尽快退出等待，刻度仍以时钟为准，不会破坏对齐。
        self._wakeup.set()
        return session

    def cancel_session(self, session_id: str) -> dict:
        """取消一份采样；其余任务的节拍完全不受影响。"""
        with self._cond:
            session = self._sessions.get(session_id)
            if session is None:
                raise KeyError(session_id)
            if session.finalized:
                return session.report  # type: ignore[return-value]
            # 未来的计划拍永远不会再执行，补记为漏采，保持守恒不变量。
            pending = due_count_in_range(
                session.start_tick,
                session.step,
                session.end_tick,
                self._last_processed_tick or session.start_tick - 1,
                session.end_tick - 1,
            )
            session.missed += pending
            session.canceled = True
            self._finalize(session, reason="canceled")
            return session.report  # type: ignore[return-value]

    def list_sessions(self) -> List[dict]:
        with self._cond:
            return [s.snapshot() for s in self._sessions.values()]

    def get_session(self, session_id: str) -> Optional[dict]:
        with self._cond:
            session = self._sessions.get(session_id)
            return session.snapshot() if session else None

    @property
    def total_captures(self) -> int:
        with self._cond:
            return self._total_captures

    # ------------------------------------------------------------------ 内部逻辑
    def _finalize(self, session: SamplingSession, *, reason: str) -> None:
        """把任务定稿为不再变化的报告快照。调用方需持有 ``self._cond``。"""
        session.finalized = True
        session.finished_monotonic_s = self._clock_ns() / 1_000_000_000
        stacks = [
            {"stack": key.split("\n"), "count": count}
            for key, count in sorted(
                session.stack_counts.items(),
                key=lambda kv: (-kv[1], kv[0]),
            )
        ]
        session.report = {
            "id": session.id,
            "interval_ms": session.interval_ms,
            "duration_s": session.duration_s,
            "start_tick": session.start_tick,
            "end_tick": session.end_tick,
            "planned_samples": session.planned_samples,
            "collected": session.collected,
            "missed": session.missed,
            "canceled": session.canceled,
            "finalized": True,
            "finish_reason": reason,
            "created_monotonic_s": session.created_monotonic_s,
            "finished_monotonic_s": session.finished_monotonic_s,
            "stacks": stacks,
        }

    def _run(self) -> None:
        with self._cond:
            while not self._stop:
                self._wakeup.clear()
                # 没有任务时不产生任何取栈或漏采，挂到有任务为止。
                while not self._stop and not self._sessions:
                    self._cond.release()
                    try:
                        self._wakeup.wait(
                            timeout=TICK_NS / 1_000_000_000
                        )
                    finally:
                        self._cond.acquire()
                if self._stop:
                    break
                # 睡眠期间不持锁，开始/取消可立即进入；刻度仍只看时钟。
                self._cond.release()
                try:
                    self._sleeper()
                finally:
                    self._cond.acquire()
                if self._stop:
                    break
                current_tick = self._clock_ns() // TICK_NS
                self._advance(current_tick)
            # 关停：先把截至当前时刻的刻度全部处理完。
            final_tick = self._clock_ns() // TICK_NS
            if self._last_processed_tick is not None:
                self._advance(final_tick)
            # 仍存活的任务：未来的计划拍永远不会执行，补记为漏采后定稿，
            # 保证 collected + missed == planned_samples 始终成立。
            for session in self._sessions.values():
                if session.finalized:
                    continue
                pending = due_count_in_range(
                    session.start_tick,
                    session.step,
                    session.end_tick,
                    self._last_processed_tick or session.start_tick - 1,
                    session.end_tick - 1,
                )
                session.missed += pending
                session.canceled = True
                self._finalize(session, reason="shutdown")

    def _advance(self, current_tick: int) -> None:
        """把时钟推进到 ``current_tick``，逐刻度处理期间所有拍。

        调用方需持有 ``self._cond``。每个刻度都重新计算活跃集合：
        到期/取消后定稿的任务不会再参与后续刻度的漏采或取栈。
        会话可能在其 ``start_tick`` 之前被创建（创建动作会提前唤醒
        采样线程），早于起点的刻度对该会话一律忽略，既不取栈也不漏采。
        """
        if self._last_processed_tick is None:
            # 首次推进：从最早会话的起点前一拍开始回放，使起点到首次推进
            # 之间错过的到点拍被正确记为漏采（无会话则从当前拍前一刻起）。
            if self._sessions:
                earliest = min(s.start_tick for s in self._sessions.values())
                self._last_processed_tick = earliest - 1
            else:
                self._last_processed_tick = current_tick - 1

        def active_sessions():
            return [
                s for s in self._sessions.values() if not s.finalized
            ]

        # 逐刻度回放，保证跨多个刻度（睡过头）时定稿边界严格生效。
        for tick in range(self._last_processed_tick + 1, current_tick + 1):
            # 仅考虑已经开始的会话；未开始的会话跳过本刻度。
            actives = [
                s for s in active_sessions() if s.start_tick <= tick
            ]
            if not actives:
                continue
            due = [s for s in actives if s.is_due_at(tick)]
            if tick < current_tick:
                # 睡过头跳过的刻度：不真实取栈、过后不补，各记一次漏采。
                for session in due:
                    session.missed += 1
            elif due:
                # 当前刻度：所有到点任务共用一次真实取栈。
                stack = self._stack_provider(self._target_ident)
                self._total_captures += 1
                key = (
                    "\n".join(stack)
                    if stack
                    else "<target thread not found>"
                )
                for session in due:
                    session.stack_counts[key] = (
                        session.stack_counts.get(key, 0) + 1
                    )
            # 到期任务定稿（end_tick 为排他上界，tick == end_tick 不到点）。
            for session in active_sessions():
                if tick >= session.end_tick:
                    self._finalize(session, reason="completed")

        self._last_processed_tick = current_tick
