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
* 所有帧文本进入进程级常驻 :class:`FramePool` 做驻留（interning）：
  同一段帧文本无论出现在多少份报告、多少条调用栈里，常驻内存只保留一份；
  各任务仍以完整调用栈为单位独立计数，互不影响。
* 对外快照分两阶段生成：锁内只收集轻量草稿（计数 + 驻留对象引用），
  锁外再还原成列表/字符串。慢查询因此不会阻塞取栈、开单与取消，
  查询期间的后续变化留待下一次读取。
"""

from __future__ import annotations

import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Tuple

TICK_NS = 100_000_000  # 单调时钟 100 毫秒刻度
ALLOWED_INTERVALS_MS = (100, 200, 400)
MAX_DURATION_S = 3600.0

# 目标线程已消失（例如已退出）时，取栈返回空列表；沿用历史约定，
# 对外报告中该条栈以单帧占位文本呈现。
EMPTY_STACK_TEXT = "<target thread not found>"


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


class FramePool:
    """进程级常驻帧文本驻留池（持有方为 :class:`Sampler`）。

    * :meth:`intern_frames` 逐帧驻留：相同文本（``str.__eq__`` 判定，
      Unicode 规范化由调用方保证）在池中只保留一个 ``str`` 对象，
      返回的帧元组里每个元素都是池内常驻对象的引用。
    * 同一完整调用栈的帧元组同样驻留，跨任务复用同一个 tuple 对象。
    * 所有方法仅在采样器条件锁内调用，因此无需额外加锁。
    """

    def __init__(self) -> None:
        self._frames: Dict[str, str] = {}
        self._stacks: Dict[Tuple[str, ...], Tuple[str, ...]] = {}
        self._frame_bytes = 0  # 常驻帧文本的 UTF-8 字节数累计

    def intern_frames(self, frames: List[str]) -> Tuple[str, ...]:
        """把一整条调用栈驻留进池，返回引用池内对象的帧元组。"""
        interned: List[str] = []
        for text in frames:
            shared = self._frames.get(text)
            if shared is None:
                # 以新文本为字典键：键与值是同一个常驻 str 对象。
                self._frames[text] = text
                shared = text
                self._frame_bytes += len(text.encode("utf-8"))
            interned.append(shared)
        stack = tuple(interned)
        cached = self._stacks.get(stack)
        if cached is None:
            self._stacks[stack] = stack
            cached = stack
        return cached

    @property
    def frame_count(self) -> int:
        """常驻的不同帧文本条数。"""
        return len(self._frames)

    @property
    def frame_bytes(self) -> int:
        """全部常驻帧文本的 UTF-8 字节数（每段唯一文本只计一次）。"""
        return self._frame_bytes

    @property
    def stack_count(self) -> int:
        """常驻的不同调用栈条数。"""
        return len(self._stacks)


@dataclass
class SamplingSession:
    """一份采样任务的全部状态。

    到点刻度集合为 ``start_tick, start_tick+step, ...``，均小于
    ``end_tick``；``step`` 为 1/2/4 个 100ms 刻度。

    ``stack_counts`` 的键是 :class:`FramePool` 驻留后的帧元组，
    同一条调用栈在不同任务里引用同一个常驻 tuple；定稿报告同样
    只引用池内帧文本，不复制字符串。
    """

    id: str
    duration_s: float
    interval_ms: int
    start_tick: int
    end_tick: int
    step: int
    created_monotonic_s: float
    stack_counts: Dict[Tuple[str, ...], int] = field(default_factory=dict)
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

    def stacks_draft(self) -> List[Tuple[Tuple[str, ...], int]]:
        """锁内调用：返回按现有规则排好序的轻量草稿（不构造输出对象）。

        排序沿用旧规则：先按次数降序，次数相同按栈文本升序
        （以换行拼接整栈后的字典序为准），保证对外字段顺序不变。
        """
        return sorted(
            self.stack_counts.items(),
            key=lambda kv: (-kv[1], "\n".join(kv[0])),
        )

    def snapshot_draft(self) -> dict:
        """锁内调用：收集生成只读视图所需的全部轻量数据。

        定稿任务直接返回定稿时冻结的报告（同样只引用常驻帧文本）；
        运行中任务返回草稿，文本还原留给锁外的渲染阶段完成。
        """
        if self.finalized and self.report is not None:
            # 报告本身在定稿时构造为全新对象，后续不再被修改，直接返回即可。
            return {"finalized": True, "report": self.report}
        return {
            "finalized": False,
            "id": self.id,
            "interval_ms": self.interval_ms,
            "duration_s": self.duration_s,
            "start_tick": self.start_tick,
            "end_tick": self.end_tick,
            "planned_samples": self.planned_samples,
            "collected": self.collected,
            "missed": self.missed,
            "canceled": self.canceled,
            "stacks_draft": self.stacks_draft(),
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
        # 常驻帧池：运行中与已定稿报告共用同一份帧文本。
        self._frame_pool = FramePool()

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
        """全部任务的对外只读视图（两阶段：锁内取草稿，锁外还原文本）。"""
        with self._cond:
            drafts = [
                s.snapshot_draft() for s in self._sessions.values()
            ]
        return [self.render_snapshot(d) for d in drafts]

    def get_session(self, session_id: str) -> Optional[dict]:
        with self._cond:
            session = self._sessions.get(session_id)
            draft = session.snapshot_draft() if session else None
        if draft is None:
            return None
        return self.render_snapshot(draft)

    def state_snapshot(self) -> dict:
        """同一次加锁内取齐 /api/state 所需的全部数据。

        取栈总数、帧池统计与各任务草稿来自同一个受锁保护的采样进度
        瞬间，因此对外呈现的数字彼此一致；草稿之外的文本还原在锁外
        完成，期间采样线程可继续取栈、开单与取消，那些变化只会体现
        在下一次读取中。
        """
        with self._cond:
            drafts = [
                s.snapshot_draft() for s in self._sessions.values()
            ]
            return {
                "total_captures": self._total_captures,
                "frame_pool_frames": self._frame_pool.frame_count,
                "frame_pool_bytes": self._frame_pool.frame_bytes,
                "frame_pool_stacks": self._frame_pool.stack_count,
                "session_drafts": drafts,
            }

    @property
    def total_captures(self) -> int:
        with self._cond:
            return self._total_captures

    @property
    def frame_pool(self) -> FramePool:
        return self._frame_pool

    # ------------------------------------------------------------------ 内部逻辑
    def _render_stacks(
        self, draft: List[Tuple[Tuple[str, ...], int]]
    ) -> List[dict]:
        """锁外执行：把驻留帧元组草稿还原为 API 字段（list 结构）。

        帧字符串直接引用常驻池里的同一个 ``str`` 对象，不复制文本；
        排序在锁内草稿阶段已经完成，这里只做结构转换。
        """
        return [
            {"stack": list(frames), "count": count}
            for frames, count in draft
        ]

    def render_snapshot(self, draft: dict) -> dict:
        """锁外执行：把 :meth:`SamplingSession.snapshot_draft` 还原为完整视图。"""
        if draft["finalized"]:
            return draft["report"]
        return {
            "id": draft["id"],
            "interval_ms": draft["interval_ms"],
            "duration_s": draft["duration_s"],
            "start_tick": draft["start_tick"],
            "end_tick": draft["end_tick"],
            "planned_samples": draft["planned_samples"],
            "collected": draft["collected"],
            "missed": draft["missed"],
            "canceled": draft["canceled"],
            "finalized": False,
            "stacks": self._render_stacks(draft["stacks_draft"]),
        }

    def _finalize(self, session: SamplingSession, *, reason: str) -> None:
        """把任务定稿为不再变化的报告快照。调用方需持有 ``self._cond``。"""
        session.finalized = True
        session.finished_monotonic_s = self._clock_ns() / 1_000_000_000
        # 定稿报告的 stacks 同样只引用帧池里的常驻字符串，不复制文本；
        # 草稿排序规则与运行中快照完全一致。
        stacks = self._render_stacks(session.stacks_draft())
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
                raw_stack = self._stack_provider(self._target_ident)
                self._total_captures += 1
                # 目标线程不存在时沿用历史占位文本；其余按真实帧文本驻留。
                frames = (
                    [EMPTY_STACK_TEXT] if not raw_stack else raw_stack
                )
                # 驻留后的帧元组在帧池里全局唯一：同栈、同帧只留一份文本。
                stack = self._frame_pool.intern_frames(frames)
                for session in due:
                    session.stack_counts[stack] = (
                        session.stack_counts.get(stack, 0) + 1
                    )
            # 到期任务定稿（end_tick 为排他上界，tick == end_tick 不到点）。
            for session in active_sessions():
                if tick >= session.end_tick:
                    self._finalize(session, reason="completed")

        self._last_processed_tick = current_tick
