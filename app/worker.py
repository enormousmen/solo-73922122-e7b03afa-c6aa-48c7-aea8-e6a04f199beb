"""内置 Python 服务的后台工作线程（采样目标）。

为了让采样结果有可读的不同调用栈，工作线程循环执行两类任务，
每类任务都有多层函数调用，并带少量睡眠，方便采样器抓到栈。
"""

from __future__ import annotations

import threading
import time


class BackgroundWorker(threading.Thread):
    """跑固定工作循环的守护线程，线程身份即采样目标。"""

    def __init__(self) -> None:
        super().__init__(name="builtin-service-worker", daemon=True)
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self.jobs_done = 0
        self.cycles_done = 0

    def stop(self) -> None:
        self._stop_event.set()

    def stats(self) -> dict:
        with self._lock:
            return {
                "ident": self.ident,
                "name": self.name,
                "jobs_done": self.jobs_done,
                "cycles_done": self.cycles_done,
                "alive": self.is_alive(),
            }

    # ------------------------------------------------------------ 任务实现
    def _deep_ingest(self, payload: int) -> int:
        # 每轮睡一小段，制造可被采样到的稳定栈帧。
        time.sleep(0.05)
        return payload * 2

    def _ingest_job(self, payload: int) -> None:
        value = self._deep_ingest(payload)
        with self._lock:
            self.jobs_done += 1
        _ = value + 1

    def _aggregate(self) -> int:
        time.sleep(0.03)
        with self._lock:
            total = self.jobs_done
        return total

    def _report_job(self) -> None:
        total = self._aggregate()
        with self._lock:
            self.cycles_done += 1
        _ = total - 1

    def run(self) -> None:
        payload = 1
        while not self._stop_event.is_set():
            self._ingest_job(payload)
            if self._stop_event.is_set():
                break
            self._report_job()
            payload += 1
