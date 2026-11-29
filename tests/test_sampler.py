"""采样器核心语义测试。

用假单调时钟 + 假睡眠驱动真实的 :class:`Sampler`，使节拍、漏采、
共用取栈等行为可以确定性地验证。
"""

import threading
import time
import unittest

from app.sampler import (
    TICK_NS,
    Sampler,
    due_count_in_range,
    first_due_at_or_after,
)


class FakeClock:
    def __init__(self, start_ns: int = 10 * TICK_NS):
        self.ns = start_ns

    def monotonic_ns(self) -> int:
        return self.ns

    def advance_ticks(self, n: int) -> None:
        self.ns += n * TICK_NS


class SamplerHarness:
    """直接驱动 Sampler._advance 的测试夹具。"""

    def __init__(self):
        self.clock = FakeClock()
        # 每次取栈返回带序号的不同栈，便于核对共享/分发。
        self.capture_calls = 0
        self.captured_idents = []

        def provider(ident):
            self.capture_calls += 1
            self.captured_idents.append(ident)
            return [f"frame-cap-{self.capture_calls}"]

        self.sampler = Sampler(
            target_ident=4242,
            stack_provider=provider,
            clock_ns=self.clock.monotonic_ns,
        )

    def pump(self, ticks: int) -> None:
        for _ in range(ticks):
            self.clock.advance_ticks(1)
            with self.sampler._cond:
                self.sampler._advance(self.clock.monotonic_ns() // TICK_NS)

    def pump_current(self) -> None:
        """时钟不动，处理当前刻度（即会话的起点拍）。"""
        with self.sampler._cond:
            self.sampler._advance(self.clock.monotonic_ns() // TICK_NS)

    def mark_ready_at(self, start_tick: int) -> None:
        """会话起点在当前时钟刻度上；标记其前一拍已处理，起点拍待采。"""
        self.sampler._last_processed_tick = start_tick - 1

    def session(self, sid):
        return self.sampler._sessions[sid]


class TickMathTests(unittest.TestCase):
    def test_first_due(self):
        # start=10, step=2（200ms）：到点为 10,12,14,...
        self.assertEqual(first_due_at_or_after(9, 10, 2), 10)
        self.assertEqual(first_due_at_or_after(10, 10, 2), 10)
        self.assertEqual(first_due_at_or_after(11, 10, 2), 12)
        self.assertEqual(first_due_at_or_after(12, 10, 2), 12)

    def test_due_count_in_range(self):
        # start=10 step=2 end=16：到点 10,12,14
        self.assertEqual(due_count_in_range(10, 2, 16, 9, 10), 1)
        self.assertEqual(due_count_in_range(10, 2, 16, 9, 14), 3)
        self.assertEqual(due_count_in_range(10, 2, 16, 10, 11), 0)
        self.assertEqual(due_count_in_range(10, 2, 16, 11, 12), 1)
        # end_tick 排他
        self.assertEqual(due_count_in_range(10, 2, 16, 14, 16), 0)
        self.assertEqual(due_count_in_range(10, 1, 10, 0, 100), 0)


class SamplerSemanticsTests(unittest.TestCase):
    def test_overlapping_sessions_share_one_capture_per_tick(self):
        h = SamplerHarness()
        # 假时钟起点恰在刻度边界上，start_session 即对齐到该刻度。
        s_100 = h.sampler.start_session("a", duration_s=0.5, interval_ms=100)
        s_200 = h.sampler.start_session("b", duration_s=0.5, interval_ms=200)
        s_400 = h.sampler.start_session("c", duration_s=0.5, interval_ms=400)
        start = s_100.start_tick
        self.assertEqual(s_100.start_tick, start)
        self.assertEqual((s_100.end_tick, s_100.step), (start + 5, 1))
        self.assertEqual(s_200.step, 2)
        self.assertEqual(s_400.step, 4)
        h.mark_ready_at(start)

        h.pump_current()  # 处理起点拍 start
        h.pump(5)  # 再经过 start+1..start+5，start+5 时全部到期定稿

        a, b, c = h.session("a"), h.session("b"), h.session("c")
        self.assertTrue(a.finalized and b.finalized and c.finalized)
        # 到点刻度：100ms 任务 5 拍；200ms 任务 start,start+2,start+4 三拍；
        # 400ms 任务 start,start+4 两拍。
        self.assertEqual((a.planned_samples, a.collected, a.missed), (5, 5, 0))
        self.assertEqual((b.planned_samples, b.collected, b.missed), (3, 3, 0))
        self.assertEqual((c.planned_samples, c.collected, c.missed), (2, 2, 0))
        # 五个有任务到点的刻度，每刻只真实取栈一次。
        self.assertEqual(h.capture_calls, 5)
        self.assertEqual(h.sampler.total_captures, 5)
        self.assertEqual(h.captured_idents, [4242] * 5)
        # 同一次取栈的栈串分发给所有到点任务，各栈计数均为 1。
        self.assertEqual(
            list(a.stack_counts.values()), [1, 1, 1, 1, 1]
        )
        self.assertEqual(sum(b.stack_counts.values()), 3)

    def test_missed_ticks_count_once_each_and_are_never_retaken(self):
        h = SamplerHarness()
        s = h.sampler.start_session("a", duration_s=1.0, interval_ms=100)
        start, end = s.start_tick, s.end_tick  # start..start+10，共 10 拍
        h.mark_ready_at(start)
        h.pump_current()  # 起点拍 start 正常实采
        # 模拟睡过头：一次跳过 3 个刻度（start+1,start+2,start+3），
        # 在 start+4 醒来。
        h.clock.advance_ticks(4)
        with h.sampler._cond:
            h.sampler._advance(h.clock.monotonic_ns() // TICK_NS)
        s = h.session("a")
        self.assertEqual(s.missed, 3)  # 错过的拍各记一次漏采
        self.assertEqual(h.capture_calls, 2)  # 起点拍 + 醒来当前拍
        self.assertEqual(s.collected, 2)

        # 继续到结束：漏采不补，实采+漏采=计划拍数。
        h.pump(end - (start + 4))
        s = h.session("a")
        self.assertTrue(s.finalized)
        self.assertEqual(s.collected + s.missed, s.planned_samples)
        self.assertEqual((s.collected, s.missed), (7, 3))
        # 起点拍 + start+4..start+9 共 7 次真实取栈（被跳过的 3 拍无取栈）。
        self.assertEqual(h.capture_calls, 7)

    def test_cancel_freezes_report_and_keeps_others_on_schedule(self):
        h = SamplerHarness()
        victim = h.sampler.start_session("v", duration_s=1.0, interval_ms=100)
        other = h.sampler.start_session("o", duration_s=1.0, interval_ms=200)
        start = victim.start_tick
        h.mark_ready_at(start)

        h.pump_current()  # 起点拍 start
        h.pump(1)  # 再走一拍 start+1，共 2 次实采
        report = h.sampler.cancel_session("v")
        self.assertTrue(report["finalized"])
        self.assertEqual(report["finish_reason"], "canceled")
        # 起点拍 + 随后一拍，共 2 次实采；其余计划拍取消后补记为漏采。
        self.assertEqual(report["collected"], 2)
        self.assertEqual(report["missed"], 8)
        self.assertEqual(
            report["planned_samples"],
            report["collected"] + report["missed"],
        )

        # 200ms 任务在 start,start+2,start+4,start+6,start+8 到点
        # （当前已到 start+1），取消另一份任务不影响它的节拍。
        stacks_before = report["stacks"]
        h.pump(9)  # 走到 start+10，末拍 start+8 已采、任务已定稿
        self.assertEqual(h.sampler.get_session("v"), report)
        self.assertEqual(report["stacks"], stacks_before)
        o = h.session("o")
        self.assertEqual((o.collected, o.missed), (5, 0))
        self.assertTrue(o.finalized)
        self.assertEqual(o.report["finish_reason"], "completed")

    def test_no_capture_when_nothing_due(self):
        h = SamplerHarness()
        s = h.sampler.start_session("a", duration_s=0.3, interval_ms=400)
        h.mark_ready_at(s.start_tick)
        h.pump_current()  # start 拍到点，一次取栈
        h.pump(3)  # 随后三拍无任务到点 -> 跳过，不取栈，末拍定稿
        self.assertEqual(h.capture_calls, 1)
        a = h.session("a")
        self.assertEqual((a.collected, a.missed), (1, 0))
        self.assertTrue(a.finalized)  # end_tick=start+3

    def test_oversleep_does_not_touch_sessions_finalized_mid_range(self):
        # 回归：旧实现一次 _advance 跨多刻度时，先算活跃集合后批量定稿，
        # 导致中途到期的任务被后续刻度重复计入。
        h = SamplerHarness()
        short = h.sampler.start_session("s", duration_s=0.2, interval_ms=100)
        long_ = h.sampler.start_session("l", duration_s=1.0, interval_ms=100)
        start = short.start_tick
        h.mark_ready_at(start)
        h.pump_current()  # 起点拍各实采 1 次

        # 一次性睡过头 6 个刻度：短任务在 start+2 即到期，长任务继续。
        h.clock.advance_ticks(6)
        with h.sampler._cond:
            h.sampler._advance(h.clock.monotonic_ns() // TICK_NS)

        s = h.session("s")
        l = h.session("l")
        self.assertTrue(s.finalized)
        # 短任务只有 start、start+1 两拍：start 已实采，start+1 被睡过记 1 漏采，
        # start+2 为 end_tick（排他），之后刻度绝不能再计数。
        self.assertEqual((s.planned_samples, s.collected, s.missed), (2, 1, 1))
        # 长任务 10 拍：起点实采 + 6 个跳过拍中的到点漏采（不含当前拍）。
        self.assertEqual(l.missed, 5)
        self.assertEqual(l.collected, 2)  # 起点 + 醒来当前拍
        self.assertFalse(l.finalized)

    def test_invalid_arguments(self):
        h = SamplerHarness()
        with self.assertRaises(ValueError):
            h.sampler.start_session("x", duration_s=1.0, interval_ms=300)
        with self.assertRaises(ValueError):
            h.sampler.start_session("x", duration_s=0, interval_ms=100)
        with self.assertRaises(ValueError):
            h.sampler.start_session("x", duration_s=-1, interval_ms=100)

    def test_real_thread_shutdown_finalizes_sessions(self):
        # 用真实时钟起一个真实采样器线程，验证关停定稿路径。
        # 间隔取 100ms，即便底层调度较粗也能在等待窗口内拿到真实取栈。
        sampler = Sampler(target_ident=1)
        sampler.start()
        sampler.start_session("z", duration_s=100.0, interval_ms=100)
        time.sleep(1.2)
        sampler.shutdown(timeout=2.0)
        snap = sampler.get_session("z")
        self.assertTrue(snap["finalized"])
        self.assertTrue(snap["canceled"])
        self.assertGreaterEqual(sampler.total_captures, 1)


    def test_real_thread_oversleep_records_missed_without_retaking(self):
        # 真实线程 + 真实单调时钟：用默认的刻度对齐 sleeper，仅在第三个
        # 节拍额外阻塞，制造一次睡过头，验证漏采计数且过后不补。
        extra_delay = threading.Event()
        state = {"calls": 0}

        def sleeper():
            # 复刻默认对齐睡眠，并在第 3 拍注入 0.35s 额外延迟。
            state["calls"] += 1
            extra_delay.clear()
            now_ns = time.monotonic_ns()
            next_tick_ns = (
                -((-now_ns) // TICK_NS) + 1
            ) * TICK_NS
            timeout = max(0.0, (next_tick_ns - now_ns)) / 1e9
            if state["calls"] == 3:
                timeout += 0.35
            extra_delay.wait(timeout)

        sampler = Sampler(target_ident=1, sleeper=sleeper)
        sampler.start()
        sampler.start_session("m", duration_s=1.2, interval_ms=100)
        time.sleep(2.0)
        sampler.shutdown(timeout=2.0)
        snap = sampler.get_session("m")
        self.assertTrue(snap["finalized"])
        # 注入的额外延迟保证至少产生漏采（精确漏采数由假时钟测试覆盖，
        # 真实调度的抖动使绝对数值因运行环境而异）。
        self.assertGreaterEqual(snap["missed"], 2)
        self.assertGreaterEqual(snap["collected"], 1)
        # 守恒：漏采 + 实采 = 计划拍数，漏采不会被补拍。
        self.assertEqual(
            snap["planned_samples"], snap["collected"] + snap["missed"]
        )
        # 真实取栈次数严格小于「应到点拍数」，且等于该任务实采数（单任务）。
        self.assertLess(sampler.total_captures, snap["planned_samples"])
        self.assertEqual(sampler.total_captures, snap["collected"])


if __name__ == "__main__":
    unittest.main()
