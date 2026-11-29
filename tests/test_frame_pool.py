"""帧文本驻留与慢查询语义测试。

覆盖本次压缩改造的核心承诺：
* 同一段帧文本跨调用栈、跨报告在常驻内存中只保留一份（对象身份级验证）；
* 各报告仍按完整调用栈独立计数，字段、排序与定稿规则不变；
* 定稿报告与运行中报告共用同一批常驻帧字符串；
* /api/state 的取栈总数与各任务快照来自同一采样进度瞬间；
* 锁外渲染（慢查询）期间，采样线程仍可持续取栈、开单与取消；
* 常驻帧文本的 UTF-8 字节数按去重后的文本统计。
"""

import threading
import time
import unittest
from unittest import mock

from app.sampler import TICK_NS, Sampler


class FakeClock:
    def __init__(self, start_ns: int = 10 * TICK_NS):
        self.ns = start_ns

    def monotonic_ns(self) -> int:
        return self.ns

    def advance_ticks(self, n: int) -> None:
        self.ns += n * TICK_NS


class Harness:
    """假时钟 + 可编排取栈结果的采样器夹具。"""

    def __init__(self, scripted_stacks=None):
        self.clock = FakeClock()
        self.capture_calls = 0
        self._scripted = list(scripted_stacks or [])

        def provider(_ident):
            self.capture_calls += 1
            if self._scripted:
                return list(self._scripted.pop(0))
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
        with self.sampler._cond:
            self.sampler._advance(self.clock.monotonic_ns() // TICK_NS)

    def mark_ready_at(self, start_tick: int) -> None:
        self.sampler._last_processed_tick = start_tick - 1

    def session(self, sid):
        return self.sampler._sessions[sid]


# 取栈脚本：三条调用栈，彼此共享部分帧，且含中文以核对 UTF-8 字节统计。
STACK_A = ["模块/外层.py:10 in 入口()", "模块/中层.py:20 in 处理()", "模块/内层.py:30 in 取数()"]
STACK_B = ["模块/外层.py:10 in 入口()", "模块/中层.py:22 in 校验()", "模块/内层.py:30 in 取数()"]
STACK_C = ["服务/守护.py:8 in 循环()", "模块/中层.py:20 in 处理()"]


class FramePoolInterningTests(unittest.TestCase):
    def test_same_frame_text_kept_once_across_stacks_and_reports(self):
        h = Harness(scripted_stacks=[STACK_A, STACK_B, STACK_C, STACK_A, STACK_B])
        s1 = h.sampler.start_session("a", duration_s=0.5, interval_ms=100)
        s2 = h.sampler.start_session("b", duration_s=0.3, interval_ms=100)
        start = s1.start_tick
        h.mark_ready_at(start)

        h.pump_current()  # 起点拍：两任务共用 STACK_A
        h.pump(2)         # STACK_B、STACK_C
        # b 在 start+3 到期定稿；a 继续两拍：STACK_A、STACK_B
        h.pump(2)

        a, b = h.session("a"), h.session("b")
        self.assertTrue(b.finalized)
        pool = h.sampler.frame_pool

        # 去重后的不同帧文本：A∪B∪C 共 3+3+2-3(共享)=5 段。
        unique_frames = set(STACK_A) | set(STACK_B) | set(STACK_C)
        self.assertEqual(pool.frame_count, len(unique_frames))

        # 运行中任务与定稿任务里，同一帧文本必须是同一个 str 对象。
        def frame_refs(session):
            refs = {}
            for tup in session.stack_counts:
                for text in tup:
                    refs.setdefault(text, text)
            return refs

        a_refs, b_refs = frame_refs(a), frame_refs(b)
        for text in unique_frames:
            self.assertIn(text, a_refs)
            self.assertIn(text, b_refs)
            self.assertIs(a_refs[text], b_refs[text])
            # 与池内常驻对象也是同一个身份。
            self.assertIs(pool._frames[text], a_refs[text])

        # 同一条完整调用栈（STACK_A 出现两次）在池里只驻留一个 tuple。
        a_tuples = list(a.stack_counts)
        stack_a_key = next(t for t in a_tuples if list(t) == STACK_A)
        self.assertEqual(a.stack_counts[stack_a_key], 2)
        self.assertEqual(pool.stack_count, 3)

        # 各报告仍按完整调用栈独立计数，互不串账。
        self.assertEqual(a.collected, 5)
        self.assertEqual(b.collected, 3)
        self.assertEqual(sum(a.stack_counts.values()), 5)
        self.assertEqual(sum(b.stack_counts.values()), 3)

    def test_frame_pool_bytes_count_unique_utf8_once(self):
        h = Harness(scripted_stacks=[STACK_A, STACK_A, STACK_B])
        h.sampler.start_session("a", duration_s=0.3, interval_ms=100)
        start = h.session("a").start_tick
        h.mark_ready_at(start)
        h.pump_current()
        h.pump(2)

        pool = h.sampler.frame_pool
        expected_bytes = sum(
            len(text.encode("utf-8"))
            for text in set(STACK_A) | set(STACK_B)
        )
        # 每段唯一文本只计一次：重复出现的 STACK_A 不会重复累加。
        self.assertEqual(pool.frame_bytes, expected_bytes)
        self.assertEqual(
            pool.frame_count, len(set(STACK_A) | set(STACK_B))
        )

    def test_api_fields_sorting_and_finalization_rules_unchanged(self):
        h = Harness(scripted_stacks=[STACK_A, STACK_B, STACK_A, STACK_C])
        h.sampler.start_session("a", duration_s=0.4, interval_ms=100)
        start = h.session("a").start_tick
        h.mark_ready_at(start)
        h.pump_current()
        h.pump(4)  # 第 4 拍采完，下一拍到达 end_tick 时到期定稿

        report = h.sampler.get_session("a")
        self.assertTrue(report["finalized"])
        self.assertEqual(report["finish_reason"], "completed")
        # 字段集合与旧 API 完全一致。
        self.assertEqual(
            set(report),
            {
                "id", "interval_ms", "duration_s", "start_tick", "end_tick",
                "planned_samples", "collected", "missed", "canceled",
                "finalized", "finish_reason", "created_monotonic_s",
                "finished_monotonic_s", "stacks",
            },
        )
        # STACK_A 两次居首；其余各一次，按栈文本字典序排列。
        stacks = report["stacks"]
        self.assertEqual([s["count"] for s in stacks], [2, 1, 1])
        self.assertEqual(stacks[0]["stack"], STACK_A)
        expected_rest = sorted(
            [STACK_B, STACK_C], key=lambda s: "\n".join(s)
        )
        self.assertEqual([s["stack"] for s in stacks[1:]], expected_rest)
        # 栈以 list[str] 对外暴露，且元素仍是池内常驻对象。
        first_text = stacks[0]["stack"][0]
        self.assertIsInstance(stacks[0]["stack"], list)
        self.assertIs(first_text, h.sampler.frame_pool._frames[first_text])

        # 定稿后再读，返回同一个冻结报告对象。
        self.assertIs(h.sampler.get_session("a"), report)

    def test_empty_stack_placeholder_is_interned_like_real_frames(self):
        h = Harness(scripted_stacks=[[], []])
        h.sampler.start_session("a", duration_s=0.2, interval_ms=100)
        start = h.session("a").start_tick
        h.mark_ready_at(start)
        h.pump_current()
        h.pump(1)
        report = h.sampler.get_session("a")
        self.assertEqual(len(report["stacks"]), 1)
        self.assertEqual(
            report["stacks"][0]["stack"], ["<target thread not found>"]
        )
        self.assertEqual(report["stacks"][0]["count"], 2)
        # 占位文本同样进入常驻帧池，只留一份。
        self.assertEqual(h.sampler.frame_pool.frame_count, 1)


class StateSnapshotConsistencyTests(unittest.TestCase):
    def test_state_snapshot_takes_one_locked_sample_of_progress(self):
        h = Harness()
        s1 = h.sampler.start_session("a", duration_s=1.0, interval_ms=100)
        h.sampler.start_session("b", duration_s=1.0, interval_ms=200)
        start = s1.start_tick
        h.mark_ready_at(start)
        h.pump_current()
        h.pump(3)

        snap = h.sampler.state_snapshot()
        # 同一锁瞬间：草稿里的实采总和与取栈总数守恒可交叉核对。
        total_collected = 0
        for draft in snap["session_drafts"]:
            if draft["finalized"]:
                total_collected += draft["report"]["collected"]
            else:
                total_collected += draft["collected"]
        # 两个任务在每个已处理刻度都到点过的部分共享取栈，
        # 故取栈总数 <= 各任务实采之和，且与草稿来自同一瞬间。
        self.assertEqual(snap["total_captures"], h.sampler.total_captures)
        self.assertLessEqual(snap["total_captures"], total_collected)
        self.assertEqual(len(snap["session_drafts"]), 2)
        self.assertGreaterEqual(snap["frame_pool_bytes"], 0)
        self.assertEqual(
            snap["frame_pool_frames"], h.sampler.frame_pool.frame_count
        )

        # 渲染后的对外视图与草稿计数一致。
        rendered = [
            h.sampler.render_snapshot(d) for d in snap["session_drafts"]
        ]
        self.assertEqual(
            sum(s["collected"] for s in rendered), total_collected
        )


class SlowQueryTests(unittest.TestCase):
    def test_slow_render_does_not_block_capture_start_and_cancel(self):
        # 真实采样线程 + 真实时钟；把锁外渲染人为拖慢，模拟慢查询。
        sampler = Sampler(target_ident=1)
        sampler.start()
        try:
            sid = "slow"
            sampler.start_session(sid, duration_s=30.0, interval_ms=100)
            time.sleep(0.35)  # 先攒几次取栈
            before = sampler.total_captures
            self.assertGreater(before, 0)

            render_entered = threading.Event()
            release_render = threading.Event()

            real_render = sampler.render_snapshot

            def slow_render(draft):
                render_entered.set()
                release_render.wait(timeout=5.0)
                return real_render(draft)

            holder = {}

            def slow_query():
                holder["sessions"] = sampler.list_sessions()

            with mock.patch.object(sampler, "render_snapshot", slow_render):
                t = threading.Thread(target=slow_query)
                t.start()
                self.assertTrue(render_entered.wait(timeout=2.0))

                # 渲染卡在锁外：采样线程必须照常取栈。
                time.sleep(0.35)
                mid = sampler.total_captures
                self.assertGreater(mid, before)

                # 慢查询期间仍可开新单。
                sampler.start_session("mid-session", duration_s=1.0, interval_ms=200)
                self.assertIsNotNone(sampler.get_session("mid-session"))

                # 慢查询期间仍可取消并定稿（取消只在锁内完成，不等渲染）。
                report = sampler.cancel_session(sid)
                self.assertTrue(report["finalized"])
                self.assertEqual(report["finish_reason"], "canceled")

                release_render.set()
                t.join(timeout=2.0)
                self.assertFalse(t.is_alive())

            # 慢查询拿到的是渲染开始前的草稿瞬间：被取消的任务在该视图里
            # 仍呈现草稿时刻的进度（后续变化留待下次读取）。
            self.assertIn("slow", [s["id"] for s in holder["sessions"]])
            # 下一次读取即能看到定稿后的新状态。
            self.assertTrue(sampler.get_session(sid)["finalized"])
            self.assertGreaterEqual(sampler.total_captures, mid)
        finally:
            sampler.shutdown(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
