"""Flask HTTP 层集成测试。

用 Flask 测试客户端驱动真实应用（含真实工作线程与采样器线程），
验证 API 行为、取栈计数与取消守恒。
"""

import time
import unittest

from app import create_app


class ApiIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = create_app()
        cls.client = cls.app.test_client()
        cls.sampler = cls.app.extensions["sampler"]

    @classmethod
    def tearDownClass(cls):
        cls.sampler.shutdown(timeout=2.0)

    def test_state_and_worker(self):
        r = self.client.get("/api/state")
        self.assertEqual(r.status_code, 200)
        data = r.get_json()
        self.assertEqual(data["allowed_intervals_ms"], [100, 200, 400])
        self.assertEqual(data["tick_ms"], 100)
        self.assertTrue(data["worker"]["alive"])
        self.assertGreaterEqual(data["total_captures"], 0)

    def test_index_renders(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("线程栈采样台".encode(), r.data)

    def test_create_validation(self):
        bad = [
            {"duration_s": 1, "interval_ms": 300},
            {"duration_s": 0, "interval_ms": 100},
            {"duration_s": -1, "interval_ms": 100},
        ]
        for body in bad:
            r = self.client.post("/api/sessions", json=body)
            self.assertEqual(r.status_code, 400)
        r = self.client.post("/api/sessions", json={"duration_s": 1})
        self.assertEqual(r.status_code, 400)

    def test_overlap_share_capture_and_cancel_conserves(self):
        # 三份不同间隔的重叠短任务。
        ids = []
        for ms in (100, 200, 400):
            r = self.client.post(
                "/api/sessions", json={"duration_s": 0.6, "interval_ms": ms}
            )
            self.assertEqual(r.status_code, 201)
            ids.append(r.get_json()["id"])

        time.sleep(0.25)
        # 取消中间一份。
        r = self.client.post(f"/api/sessions/{ids[1]}/cancel")
        self.assertEqual(r.status_code, 200)
        canceled = r.get_json()
        self.assertTrue(canceled["finalized"])
        self.assertTrue(canceled["canceled"])
        # 守恒：取消也必须满足 collected + missed == planned。
        self.assertEqual(
            canceled["planned_samples"],
            canceled["collected"] + canceled["missed"],
        )
        # 取消幂等：再次取消返回同一份定稿报告。
        r2 = self.client.post(f"/api/sessions/{ids[1]}/cancel")
        self.assertEqual(r2.get_json(), canceled)

        # 等其余任务自然到期。
        time.sleep(0.7)
        state = self.client.get("/api/state").get_json()
        by_id = {s["id"]: s for s in state["sessions"]}
        for sid in ids:
            s = by_id[sid]
            self.assertTrue(s["finalized"])
            self.assertEqual(
                s["planned_samples"], s["collected"] + s["missed"]
            )
        # 真实取栈总数不超过「各任务实采之和」（同刻共享一次取栈）。
        self.assertLessEqual(
            state["total_captures"],
            sum(s["collected"] for s in state["sessions"]),
        )

    def test_get_unknown_session_404(self):
        r = self.client.get("/api/sessions/does-not-exist")
        self.assertEqual(r.status_code, 404)
        r = self.client.post("/api/sessions/does-not-exist/cancel")
        self.assertEqual(r.status_code, 404)


if __name__ == "__main__":
    unittest.main()
