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

## 项目级交付召回

交班后若发现某段录音不能对外交付，可在**项目级**登记一条持续生效的禁发
规则。规则只认素材 ID、强 ETag 和一个半开字节区间 `[start, start+length)`，
与上游当前是否在线、是否已换版无关；规则有独立 ID，可列出、可按 ID 解除。

### 命中判定

一条规则命中一个清单项，当且仅当：**同项目**、**同素材 ID**、**同强
ETag**，且两个半开字节区间**实际共享至少一个字节**。首尾相接
（一个在另一个开始处恰好结束）不算重叠。不同项目、不同素材或不同 ETag
之间互不影响；同一段字节上的独立规则要分别解除。

### HTTP 接口

| 方法与路径 | 作用 |
| --- | --- |
| `POST /projects/{p}/recall-rules` | 登记规则，body `{"rid","etag","start","length"}`；返回 `201` 与规则（含 `rule_id`） |
| `GET  /projects/{p}/recall-rules?include_revoked=true` | 列出规则（默认含已解除，传 `false` 只看生效中） |
| `DELETE /projects/{p}/recall-rules/{id}` | 按 ID 解除一条规则；重复解除或未知 ID → `404` |

### 正确性保证

1. **整卷暂停、版本与留存不变**：当前已发布版本只要含命中片段，整卷下载即
   暂停（`409`，响应头 `X-Recall-Rules` 给出命中的规则 ID；卷列表与单卷状态
   的 `recall_rule_ids`/`delivery_blocked` 同样可见）。卷仍保留当前发布版本和
   原留存占用，编辑可基于该版本提交一份不含命中字节的干净替换。解除规则后，
   仍为当前版本且不再命中其他规则的卷恢复下载；同段的独立规则需分别解除。
2. **内部试听不受影响**：`/audio/{rid}` 的素材试听/缓存路径不查询召回规则，
   召回只约束交接卷下载与卷制作。
3. **新制作受理前拦截**：清单含命中片段的制作请求在受理前直接拒绝（`409`），
   不占额度。请求键幂等先于召回判定，原请求键重送仍返回原作业。
4. **登记即召回在途作业**：登记规则时，同项目所有未结束作业（`queued`/
   `running`）中清单命中的，进入终态 `recalled` 并释放预留与暂存文件——即使
   正文已全部完成但尚未发布。干净作业（含替换被召回卷的作业）照常执行。若
   发布先于召回生效，成品按已发布卷处理（被规则挡住下载，但作业保持 `done`）。
   解除规则不会重启已召回的作业。
5. **在途下载实时中断**：召回同样约束正在下载的实际版本，即便该版本已被干净
   的新版本替换。登记成功返回后，命中的旧响应不得再向 HTTP 层交出新的正文块，
   未完成的响应提前结束，客户端凭未满足的 `Content-Length` 识别为不完整；已经
   交给 HTTP 发送层的数据可能仍会到达。检查只在内存索引上进行，慢客户端拖不住
   规则生效；随后解除规则也不会让已被召回的响应继续发送。未命中的下载与普通
   换版照常完成。
6. **重启持续生效**：规则持久化在卷数据库，重启后继续生效。升级前制作的卷通过
   `products.job_id` 回填到原始作业清单，因此同样受规则约束；重启恢复扫描时，
   清单命中生效规则的未结束作业直接进入 `recalled`，不会被重新排队。

## 项目级交付包

交接给**外部审片方**时，可以把同一项目的多个卷作为**一个交付包**一次性交付，
避免审片方拿到的各卷来自不同时点。包有唯一名字，草稿阶段可增删项目内已有卷；
封存后生成不可变清单，逐项固定卷名、成品版本与长度。

### HTTP 接口

| 方法与路径 | 作用 |
| --- | --- |
| `POST /projects/{p}/packages/{name}` | 用 `{"request_key","volumes":[...]}` 创建草稿；新建 `201`，同键同内容重送 `200`（返回原包），同键异内容 `409` |
| `GET  /projects/{p}/packages` | 列出项目交付包及状态 |
| `GET  /projects/{p}/packages/{name}` | 查看包（含草稿内容）；`?deliverer=ID` 时附带该交付方的领取进度 |
| `POST /projects/{p}/packages/{name}/volumes` | 草稿增卷，body `{"volumes":[...]}` |
| `DELETE /projects/{p}/packages/{name}/volumes/{v}` | 草稿移除一卷 |
| `POST /projects/{p}/packages/{name}/seal` | 封存；只有每个卷都有当前已发布且未被召回的成品时才成功 |
| `POST /projects/{p}/packages/{name}/claim` | 交付方领取，body `{"deliverer":"ID"}`；返回包状态与每卷固定版本 |
| `GET  /projects/{p}/packages/{name}/deliveries?deliverer=ID` | 查询该交付方尚未完成 / 已完成的清单项 |
| `GET/HEAD /projects/{p}/packages/{name}/items/{v}?deliverer=ID` | 按清单项下载固定版本成品；也接受 `X-Deliverer` 头 |

### 正确性保证

1. **封存清单不可变、版本固定**：封存把每一项钉在**当时的成品行**（`product_id`），
   此后卷的普通换版、上游换版、退役与留存回收都不改变清单，也不会用当前版本
   替代清单中的版本；包项下载始终读取清单固定的那一份字节。
2. **领取幂等、一次领取一条记录**：每个（包、交付方、清单项）只有一条持久交付
   记录。重复领取或重试只复用该记录并把 `attempts` 加一，绝不新建第二条。
3. **只有完整传输才算已交付**：响应体逐块计数，只有把清单项的**全部**字节交给
   HTTP 发送层、且期间未被召回打断，才把该记录置为 `completed`。客户端断开、
   召回中断或服务端异常都只留下 **pending** 记录，重试可补完，但未完成的传输
   绝不会被算作完成。
4. **整包完成才 `completed`**：只有某个交付方把清单中的每一项都交付完成，包才
   从 `sealed` 进入 `completed`；`deliveries` 接口分别给出未完成项与已完成项。
5. **召回只影响命中项**：封存后若某卷被召回，包状态在 `recall.affected_volumes`
   与 `recall.rule_ids` 指出受影响的卷和规则；受影响项拒绝发送新的正文（`409`
   + `X-Recall-Rules`），在途传输立即中断，已完成的其他项保留记录。解除召回
   不会把已中断的传输标为完成，也不会自动替换版本。
6. **重启全部保持**：包、封存清单、固定版本、交付记录、召回状态都落在卷数据库；
   重启时被清单固定的退役成品不会被回收，因此重启后审片方仍能取到同样的字节。
   普通卷下载、未受影响的包项与 `/audio` 素材试听照常工作。

## 目录

```
src/upstream_sim/   上游模拟器（patterns.py 花纹 + server.py HTTP/故障）
src/gateway/        ranges.py 语法/裁切, cache.py 持久化缓存,
                    upstream.py 严格上游客户端, service.py 编排, app.py FastAPI,
                    volumes.py 交接卷/后台制作/额度/租约/交付召回/交付包, errors.py 共享错误
tests/              test_units.py / test_integration.py / test_volumes.py /
                    test_recall.py / test_packages.py / demo.py / 辅助库
```
