"""Flask 线程栈采样页应用。"""

from __future__ import annotations

import uuid
from typing import Tuple

from flask import Flask, jsonify, render_template, request

from .sampler import ALLOWED_INTERVALS_MS, MAX_DURATION_S, Sampler
from .worker import BackgroundWorker


def create_app() -> Flask:
    app = Flask(__name__)

    # 内置 Python 服务的工作线程：先创建再启动，拿到稳定的线程身份。
    worker = BackgroundWorker()
    worker.start()

    # 采样器后台线程针对该工作线程取栈。
    sampler = Sampler(target_ident=worker.ident)
    sampler.start()

    app.extensions["worker"] = worker
    app.extensions["sampler"] = sampler

    @app.get("/")
    def index() -> str:
        return render_template(
            "index.html",
            intervals=ALLOWED_INTERVALS_MS,
            max_duration=MAX_DURATION_S,
        )

    @app.get("/api/state")
    def get_state():
        # 一次加锁取齐采样进度：取栈总数与各任务快照反映同一瞬间，
        # 帧文本的列表还原在锁外完成，不阻塞采样线程的取栈/开单/取消。
        snap = sampler.state_snapshot()
        sessions = [sampler.render_snapshot(d) for d in snap["session_drafts"]]
        return jsonify(
            {
                "total_captures": snap["total_captures"],
                "tick_ms": 100,
                "allowed_intervals_ms": ALLOWED_INTERVALS_MS,
                # 常驻帧池：相同帧文本全局只留一份，这里给出其规模与
                # UTF-8 字节占用（每段唯一帧文本只计一次）。
                "frame_pool_frames": snap["frame_pool_frames"],
                "frame_pool_stacks": snap["frame_pool_stacks"],
                "frame_pool_bytes": snap["frame_pool_bytes"],
                "sessions": sessions,
                "worker": worker.stats(),
            }
        )

    @app.post("/api/sessions")
    def create_session():
        data = request.get_json(silent=True) or {}
        try:
            interval_ms = int(data["interval_ms"])
            duration_s = float(data["duration_s"])
        except (KeyError, TypeError, ValueError):
            return jsonify({
                "error": "需要数值字段 interval_ms 和 duration_s",
            }), 400
        if interval_ms not in ALLOWED_INTERVALS_MS:
            return jsonify({
                "error": f"interval_ms 只能取 {ALLOWED_INTERVALS_MS}",
            }), 400
        if duration_s <= 0 or duration_s > MAX_DURATION_S:
            return jsonify({
                "error": f"duration_s 必须在 (0, {MAX_DURATION_S}] 之间",
            }), 400
        session_id = uuid.uuid4().hex[:12]
        sampler.start_session(
            session_id, duration_s=duration_s, interval_ms=interval_ms
        )
        return jsonify(sampler.get_session(session_id)), 201

    @app.post("/api/sessions/<session_id>/cancel")
    def cancel_session(session_id: str):
        try:
            report = sampler.cancel_session(session_id)
        except KeyError:
            return jsonify({"error": "采样任务不存在"}), 404
        return jsonify(report)

    @app.get("/api/sessions/<session_id>")
    def get_session(session_id: str):
        snapshot = sampler.get_session(session_id)
        if snapshot is None:
            return jsonify({"error": "采样任务不存在"}), 404
        return jsonify(snapshot)

    @app.errorhandler(404)
    def not_found(_err) -> Tuple:  # pragma: no cover - 静态资源兜底
        return jsonify({"error": "not found"}), 404

    return app


app = create_app()
