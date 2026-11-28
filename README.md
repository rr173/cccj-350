# HTTP 素材网关（带持久化字节缓存）+ 本地上游模拟器

剪辑工作台反复试听同一首长录音的小片段。这个项目提供两个只监听回环地址、
完全不访问公网的服务：

| 组件 | 模块 | 端口默认 | 职责 |
| --- | --- | --- | --- |
| 上游模拟器 | `upstream_sim` | 8081 | 资源有固定长度和**强 ETag**，可原位换版；可注入截断/断连/换版故障 |
| 素材网关 | `gateway` | 8080 | FastAPI + SQLite + 本地文件，缓存**真实字节**，按 ETag 隔离版本 |

所有测试数据在运行时由两种不同花纹的确定性字节生成器产生
（`src/upstream_sim/patterns.py`），仓库不提交大音频；资源可以远大于内存。

## 运行

依赖：Python 3.11、FastAPI、uvicorn（模拟器与测试仅用标准库）。

```bash
pip install -r requirements.txt

# 一键复跑：单元测试 + 集成测试 + 端到端演示
bash tests/run_all.sh

# 或手动起两个服务
PYTHONPATH=src python3 -m upstream_sim --port 8081 --state-dir runtime/up
PYTHONPATH=src python3 -m gateway --port 8080 --upstream-port 8081 \
    --db runtime/gw/cache.sqlite3 --blob-dir runtime/gw/blobs
```

演示每次写入 `runtime/demo-<时间戳>/`，包含两个服务的日志、SQLite 库、
缓存块文件，可直接检查。

## 上游模拟器接口

- `POST /control/resources/{rid}` body `{"variant":1|2,"length":N}`：
  原位（重）建资源，每次生成新的强 ETag；旧版本文件保留。
- `GET  /control/resources/{rid}`：当前长度、ETag、content-type。
- `HEAD /audio/{rid}`：当前 `ETag`、`Content-Length`。
- `GET  /audio/{rid}`，带 `If-Match: "<etag>"` 与单个
  `Range: bytes=a-b`：按指定 ETag 读闭区间；ETag 已不是当前版本 → **412**
  并在响应头给出当前 ETag。单次读取上限 1 MiB，超出返回 413。
- `POST /control/fault`：一次性故障注入
  - `{"rid":...,"mode":"swap","swap_variant":2,"swap_length":N}`：下一次
    读取前换版（因此下一次带旧 ETag 的读取收到 412）；
  - `{"rid":...,"mode":"truncate","truncate_bytes":K}`：承诺完整 206，
    只发 K 字节就断连；
  - `{"rid":...,"mode":"disconnect"}`：接受请求后直接断开，不发响应。
- `GET /control/fault`、`DELETE /control/fault`：查看/清除待触发故障。
- `GET /control/log`：上游观察到的每次请求（含 206 区间、412、故障事件）。

## 网关客户端语义

- 完整读取 → `200`；单段 → `206` + `Content-Range`；多段 →
  `206` + `multipart/byteranges`，每段各自带 `Content-Range`，重复/相交
  区间按请求顺序原样返回。
- 支持闭区间 `a-b`、开放尾区间 `a-`、末尾 N 字节 `-N`；区间按当前长度
  裁切。合法但全部越界 → `416` + `Content-Range: bytes */<总长>`；
  语法错误 → `400`，二者严格区分。
- `If-None-Match` 命中 → 无正文 `304`；`If-Range` 不等于当前强 ETag 时
  忽略全部区间，按完整读取返回 `200`。每个响应都带采用版本的 `ETag`。
- `HEAD` 固定版本并返回正确头，但**不抓取正文**。

## 关键正确性保证（均有自动化验证）

1. **同一请求只来自同一版**：发正文前先确定版本并补齐该 ETag 的全部缺口，
   之后只向上游读取该 ETag。未发正文时收到 412 可以重选版本（按新长度
   重新裁切区间）；已发正文后失败只能中断传输，不混版、不用短响应掩盖。
2. **缓存是真实字节**：每段抓取写入独立 `.part`，`fsync` 后原子改名，
   最后才在 SQLite 登记覆盖区间。短响应/长度不符一律丢弃，绝不登记成命中；
   不同 ETag 的覆盖证明互不复用。
3. **只补缺口**：同 ETag 已确认覆盖的字节不再请求上游；缺口按 ≤1 MiB
   分段抓取。并发请求同一缺口允许重复抓取，但唯一文件名 + 原子改名使它们
   不会互相覆盖。
4. **崩溃恢复**：重启时删除所有 `.part`，清除指向缺失文件的行和非当前
   版本的残留；只有"文件完整落盘且数据库已提交"的段才是命中。
   演示用 `SIGKILL` 在写缓存中途杀死网关进程验证这一点。
5. **缓冲预算**：字节以 64 KiB 块在磁盘与套接字间流动；信号量把并发正文
   传输的总正文缓冲限制在 4 MiB 以内（`GET /control/metrics` 可观测峰值）。
6. **可识别的中断**：网关声明准确的 `Content-Length`，中途中断时连接提前
   结束，测试客户端会报告 `complete=False` 而不是拿到一份"正常"短响应。

## 目录

```
src/upstream_sim/   上游模拟器（patterns.py 花纹 + server.py HTTP/故障）
src/gateway/        ranges.py 语法/裁切, cache.py 持久化缓存,
                    upstream.py 严格上游客户端, service.py 编排, app.py FastAPI
tests/              test_units.py / test_integration.py / demo.py / 辅助库
```
