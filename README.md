# HTTP 素材网关（带持久化字节缓存）+ 本地上游模拟器

剪辑工作台反复试听同一首长录音的小片段。这个项目提供两个只监听回环地址、
完全不访问公网的服务：

| 组件 | 模块 | 端口默认 | 职责 |
| --- | --- | --- | --- |
| 上游模拟器 | `upstream_sim` | 8081 | 资源有固定长度和**强 ETag**，可原位换版；可注入截断/断连/换版故障 |
| 素材网关 | `gateway` | 8080 | FastAPI + SQLite + 本地文件，缓存**真实字节**，按 ETag 隔离版本；后台制作可离线下载的交接卷 |

所有测试数据在运行时由两种不同花纹的确定性字节生成器产生
（`src/upstream_sim/patterns.py`），仓库不提交大音频；资源可以远大于内存。

## 运行

依赖：Python 3.11、FastAPI、uvicorn（模拟器与测试仅用标准库）。

```bash
pip install -r requirements.txt

# 一键复跑：单元测试 + 集成测试 + 交接卷测试 + 端到端演示
bash tests/run_all.sh

# 或手动起两个服务
PYTHONPATH=src python3 -m upstream_sim --port 8081 --state-dir runtime/up
PYTHONPATH=src python3 -m gateway --port 8080 --upstream-port 8081 \
    --db runtime/gw/cache.sqlite3 --blob-dir runtime/gw/blobs
```

交接卷状态默认落在 `--db` 同目录的 `volumes.sqlite3` 与 `volumes/`；可用
`--volume-db` / `--volume-dir` 指定，`--project-quota` 设置每个项目的默认
成品留存额度（字节，默认 1 GiB，建项目后也可用 API 调整）。

演示每次写入 `runtime/demo-<时间戳>/`，包含两个服务的日志、SQLite 库、
缓存块文件与成品文件，可直接检查。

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

## 交接卷（后台制作 + 离线下载）

一个**项目**可用任意多个具名的**卷**；每个卷名对外只暴露一个已发布
**成品版本**。成品是提交清单里各片段（素材 ID + 预期强 ETag + 起始字节 +
正整数长度）的原始字节按顺序拼接，重复片段照常计入。

### HTTP 接口

| 方法与路径 | 作用 |
| --- | --- |
| `POST /projects/{p}/volumes/{v}/productions` | 提交制作；返回作业。新受理 `202`，同键同内容重送 `200`（返回原作业） |
| `GET  /projects/{p}/jobs/{id}` | 作业状态：`queued/running/done/failed/cancelled`、`persisted_bytes`（已持久保存的连续前缀）、`total_bytes`、`product_version` |
| `POST /projects/{p}/jobs/{id}/cancel` | 取消未结束作业 |
| `GET/HEAD /projects/{p}/volumes/{v}/download` | 下载当前已发布成品：准确 `Content-Length`、`X-Product-Version`、版本化 `ETag` |
| `GET  /projects/{p}/volumes` | 列表 + 额度占用；`PUT /projects/{p}/quota {"quota":N}` 调整额度 |

提交体：

```json
{"base_version": null, "request_key": "hr-42",
 "items": [{"rid": "rec-a", "etag": "rec-a-v1-3", "start": 700000, "length": 2500000},
           {"rid": "rec-b", "etag": "rec-b-v2-7", "start": 0, "length": 900000}]}
```

- **受理前**校验每个片段落在上游当前指定版本内：ETag 不符 → `412`，
  越界 → `422`，基础版本不是当前已发布版本 → `409`，卷已有未结束作业 →
  `409`，超出项目留存额度 → `409`。
- `base_version` 首次留空；之后必须等于当前已发布版本，避免覆盖别人的新版本。
- **请求键幂等**：同项目 + 同请求键 + 同内容始终返回原作业，即使它早已结束
  或素材已换版；同键异内容 → `409`。幂等判定先于素材与状态检查。

### 正确性保证

1. **受理即占额度，并发不超额**：占用由实时状态推导——
   有未结束作业的卷按 `max(旧成品长度, 待制长度)` 计，空闲卷按已发布长度计；
   受理、取消、发布都在单个 `BEGIN IMMEDIATE` 事务内完成，因此不同卷的占用
   正确相加，并发提交不能越过额度。额度限制的是留存成品与制作承诺，与临时
   文件的物理大小无关。
2. **后台制作、流式处理**：受理后立即返回作业 ID；worker 以 ≤1 MiB 的上游
   读取向暂存文件追加，成品与下载都以 64 KiB 块流动，卷可远大于内存。
3. **可恢复进度**：每完成一次读取（≤1 MiB）就 `fsync` 暂存文件再提交
   `persisted_bytes`；报告过的前缀绝不会再向上游请求。崩溃只可能丢失"尚未
   报告"的尾部，重启时截断丢弃。
4. **崩溃自动续做**：重启扫描未结束作业，校验其落盘前缀后重新排队；
   若全部正文已持久保存，发布**完全不依赖上游**。
5. **原子发布、可中断**：完整成品先落盘并 `fsync`，再用一个事务切换卷的
   已发布指针；版本号按卷单调递增，因为每卷同时只有一个未结束作业，发布
   顺序必然与受理顺序一致。制作期间旧成品照常下载；失败/取消不影响旧卷；
   取消与发布竞争时由同一数据库锁串行化，只有一个生效。
6. **下载版本固定**：下载在选择版本时对成品行加租约，响应始终读取同一文件
   句柄，即使同时换版也完整收到所选版本；新下载使用发布后的版本。退役成品
   在最后一个租约释放后回收，失败/取消的半成品随作业清理。
7. **明确失败**：源版本不再提供（`412`/`404`）、越界、协议错误或不可恢复
   的读错都会让作业进入 `failed` 并释放预留；瞬时截断/断连会重试。旧卷成品
   保持可下载。

`POST/GET/DELETE /control/production-pause`、`/control/publish-pause` 是
演示/测试专用的确定性暂停钩子（与原有 `/control/abort` 同类），用于在
"已有持久前缀"或"全部字节就绪、尚未发布"处 `SIGKILL` 网关验证恢复语义。

## 目录

```
src/upstream_sim/   上游模拟器（patterns.py 花纹 + server.py HTTP/故障）
src/gateway/        ranges.py 语法/裁切, cache.py 持久化缓存,
                    upstream.py 严格上游客户端, service.py 编排, app.py FastAPI,
                    volumes.py 交接卷/后台制作/额度/租约, errors.py 共享错误
tests/              test_units.py / test_integration.py / test_volumes.py /
                    demo.py / 辅助库
```
