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

## 常驻帧池（帧文本去重）

采样台长期运行时，同一段帧文本会在不同调用栈、不同报告里反复出现。
所有取到的帧文本都会进入采样器内的常驻帧池（`FramePool`）做驻留：

- 同一段帧文本在常驻内存里只保留一个 `str` 对象；同一条完整调用栈的
  帧元组同样驻留，跨任务复用同一个 tuple。
- 运行中报告与定稿报告共用同一批常驻字符串：定稿只是把计数冻结成
  快照，不再复制帧文本。
- 各报告仍按**完整调用栈**独立计数，API 的字段、排序（次数降序、
  同次数按栈文本升序）与定稿规则保持不变。
- `/api/state` 额外返回帧池规模：
  - `frame_pool_frames`：常驻的不同帧文本条数；
  - `frame_pool_stacks`：常驻的不同调用栈条数；
  - `frame_pool_bytes`：全部常驻帧文本的 **UTF-8 字节数**，每段唯一
    文本只计一次。页面顶部同步展示该字节数。

### 慢查询不阻塞采样

对外快照分两阶段生成：锁内只收集轻量草稿（计数与驻留对象引用），
锁外再把帧元组还原成 API 需要的列表结构。因此即使 HTTP 响应很慢，
采样线程仍可继续取栈、接收新开的采样任务与取消请求；查询进行期间
发生的变化不会回填到本次响应，留待下一次读取体现。
`/api/state` 中的取栈总数、帧池统计与各任务快照来自同一次加锁，
反映同一个采样进度瞬间。

## 目录结构

```
app/
  __init__.py      Flask 应用与 HTTP API
  sampler.py       采样器核心（刻度、共用取栈、漏采、定稿、常驻帧池）
  worker.py        内置 Python 服务的后台工作线程（采样目标）
  templates/index.html  值班页面（可展开报告 + 帧池 UTF-8 字节占用）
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
| GET  | `/api/state` | 取栈总数、常驻帧池规模（含 UTF-8 字节数）、全部任务快照、工作线程状态 |
| POST | `/api/sessions` | 新建采样，body：`{"duration_s": 2.0, "interval_ms": 100}` |
| POST | `/api/sessions/<id>/cancel` | 取消一份并定稿 |
| GET  | `/api/sessions/<id>` | 单份任务快照/定稿报告 |
