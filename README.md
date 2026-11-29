# 线程栈采样台（Flask + Docker Compose）

为内置 Python 服务的**同一工作线程**同时开启多份线程栈采样的值班页面。
采样器用一条后台线程、按单调时钟的 100ms 刻度驱动所有任务。

## 语义约定

- 每份采样独立设置**时长**，间隔只能选 **100 / 200 / 400 毫秒**，
  且都对齐到 `time.monotonic_ns()` 的 **100ms 刻度**。
- 同一刻度上若有多份任务到点，**只做一次真实取栈**
  （一次 `sys._current_frames()`），结果分发给每个到点任务；
  没有任何任务到点的刻度直接跳过、不取栈。
- 采样线程睡过头错过的拍，每份任务各记一次**漏采（missed）**，
  过后**不补采**，后续仍按原计划继续。
- 取消一份采样不影响其他任务；取消/到期后报告**定稿**，内容不再变化。
  取消或关停时未来不再执行的计划拍计入漏采，
  因此始终满足 `实采 collected + 漏采 missed == 计划拍数 planned`。
- 页面顶部显示采样器进程生命周期内的**实际取栈总数**。

## 目录结构

```
app/
  __init__.py      Flask 应用与 HTTP API
  sampler.py       采样器核心（刻度、共用取栈、漏采、定稿）
  worker.py        内置 Python 服务的后台工作线程（采样目标）
  templates/index.html  值班页面
tests/             unittest 测试（假时钟确定性测试 + 真实线程集成测试）
Dockerfile
docker-compose.yml
requirements.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

容器以单进程多线程 gunicorn 运行（`--workers 1 --threads 8`），
保证工作线程、采样器线程与 Flask 处于同一进程。

## 本地直接运行（无 Docker 时）

```bash
python3 -m pip install -r requirements.txt
python3 -m gunicorn --bind 127.0.0.1:8000 --workers 1 --threads 8 app:app
# 或开发模式：flask --app app run
```

## 测试

```bash
python3 -m unittest discover -s tests -v
```

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET  | `/` | 值班页面 |
| GET  | `/api/state` | 取栈总数、全部任务快照、工作线程状态 |
| POST | `/api/sessions` | 新建采样，body：`{"duration_s": 2.0, "interval_ms": 100}` |
| POST | `/api/sessions/<id>/cancel` | 取消一份并定稿 |
| GET  | `/api/sessions/<id>` | 单份任务快照/定稿报告 |
