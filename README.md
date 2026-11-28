# 持久化刷新队列 (refresh queue)

一个从零实现的、可持久化、可多进程协作的索引刷新队列。上游把**可按版本读取**的源数据放在本地
（`<source>/<shard>/v<version>/*.jsonl`），然后向队列投递刷新通知。任何进程都可以领取分片、
续租、生成索引并提交；队列保证同一分片同时最多有一份有效租约、过期提交被拒绝、
进程崩溃后状态可从磁盘恢复。

实现使用 **Python 3.11 标准库**，无第三方依赖。持久化用 **SQLite (WAL)**，索引文件按块写出。

---

## 1. 快速开始

```bash
# 一次性：生成夹具源数据
python3 fixtures/make_fixtures.py --root /tmp/rq-demo

# 启动队列服务（端口 0 表示随机端口，ready 文件里写真实地址）
python3 -m refresh_queue serve \
    --db /tmp/rq-demo/state/queue.db \
    --published /tmp/rq-demo/published \
    --staging /tmp/rq-demo/staging \
    --capacity 4 --lease-ttl-ms 3000 \
    --ready-file /tmp/rq-demo/ready.json &

URL=$(python3 -c "import json;print(json.load(open('/tmp/rq-demo/ready.json'))['url'])")

# 投递刷新通知（同一 request_id 重放幂等）
python3 -m refresh_queue submit --url "$URL" --request-id r1 --shard shard-a --version 2

# 启动工作进程（可同时启动多个独立进程）
python3 -m refresh_queue worker --url "$URL" --source /tmp/rq-demo/source \
    --staging /tmp/rq-demo/staging --chunk-size 512 --drain

# 查询当前已发布版本，并完整下载索引
python3 -m refresh_queue query --url "$URL" --shard shard-a --download /tmp/rq-demo/shard-a.idx

# 值班排障：按分片查看每次构建尝试的阶段时间线（--after 用上一次的 next_after 续读）
python3 -m refresh_queue timeline --url "$URL" --shard shard-a --follow
python3 -m refresh_queue timeline --url "$URL" --shard shard-a --after 8 --limit 100
```

## 2. 运行测试（可重跑，80 秒预算）

```bash
python3 tests/test_multiprocess.py
```

一条命令跑完所有多进程场景，输出每条断言的可读结果与总耗时（本机约 14 秒，远低于 80 秒）。
每次运行使用新的临时目录，可反复重跑；从任意工作目录执行均可。任何失败或总耗时超过 80 秒
都会返回非零退出码。快速语义单测：

```bash
python3 -m unittest discover -s tests -p 'test_unit.py' -v
```

## 3. 组件

| 文件 | 作用 |
|------|------|
| `refresh_queue/store.py` | SQLite 持久层：WAL、`BEGIN IMMEDIATE` 写事务、每线程连接、fork 保护 |
| `refresh_queue/core.py` | 队列语义：受理、容量、领取/续租/提交、过期拒绝、发布、查询 |
| `refresh_queue/index_builder.py` | 有界内存索引构建：分块排序落盘、多路归并、分块文件格式与读取器 |
| `refresh_queue/server.py` | 线程化 HTTP 前端（每个请求独立连接，互不阻塞） |
| `refresh_queue/worker.py` | 工作进程：领取 → 心跳续租 → 构建 → 提交；暂停与丢失处理；阶段时间线异步上报 |
| `refresh_queue/client.py` | HTTP 客户端（含索引流式下载、事件上报、时间线游标拉取） |
| `refresh_queue/cli.py` | `serve` / `worker` / `submit` / `query` / `stats` / `timeline` 子命令 |
| `fixtures/harness.py` | 确定性源数据生成、参考实现、进程编排 |
| `fixtures/make_fixtures.py` | 生成演示源数据 |
| `tests/test_unit.py` | 28 个快速语义单测（无子进程） |
| `tests/test_multiprocess.py` | 8 个多进程端到端场景 |

## 4. 核心语义

### 受理与幂等
- `submit(request_id, shard_id, version)`。`request_id` 是幂等键：重放/重复通知不会产生额外工作，
  返回最初的结果。
- 分片只追到**已受理的最高版本**。乱序或更旧的版本通知不会降低目标（`accepted_version = max(...)`）。
- 已被**已发布版本**覆盖的请求直接视为 `satisfied`，不占名额、不产生租约。
- 结果 `status`：`accepted`（需要重建）或 `satisfied`（已由某已发布版本覆盖，附带 `satisfied_by`）。

### 容量
- 名额 = **尚未达到目标（`published < accepted`）的分片数**。已领取的分片仍处于该状态，因此也占名额。
- 新分片需要新名额；满载时返回 `429` 并附 `retry_after_ms`，客户端可稍后重试。
- **已占名额的分片仍可提高目标**（不需要新名额）。若一个已达目标的分片要重新入队，则需要新名额。

### 租约
- `claim(worker_id)` 原子地领取一个“欠更新且无有效租约”的分片，**固定本次重建版本**
  （`accepted_version` 快照）。
- 同一分片同时最多一份有效租约（`leases.shard_id` 主键）。
- 构建期间收到更高版本：仍发布本次固定版本的结果，分片因 `published < accepted` 继续欠更新，
  之后可再次被领取追赶。
- `renew(token)` 续租；`release(token)` 主动释放。
- 租约到期后可被其他进程接手；**过期或已被接手的提交一律拒绝（HTTP 410）**，其暂存产物被删除。
- 提交时校验在事务内二次进行，防止读取与写入之间的接管竞争；旧版本提交永不覆盖已发布的更新版本
  （返回 `superseded`）。
- 提交只接受**属于本租约**的暂存文件：文件名必须以租约 token 前缀开头，且必须位于 staging 目录内，
  否则返回 `422`。因此一个进程无法发布别人的或过期尝试的产物。

### 查询
- `GET /v1/shards/{shard}` 返回当前已发布版本、文件路径、大小、`sha256`。
- `GET /v1/shards/{shard}/index` 流式返回**完整**索引（分块写出，不整块载入内存），响应头携带
  `X-Published-Version` / `X-Index-Size` / `X-Index-SHA256`。

### 崩溃恢复
- 所有状态（目标、发布指针、请求、租约、meta、尝试时间线）都在 SQLite 中，队列进程被强杀后重启即可恢复。
- 重启只继续派发“仍欠更新且当前无有效租约”的分片；重启后仍有效的租约可继续续租并提交。
- 启动时清理 staging 中无对应有效租约的孤儿临时文件；已发布索引不受影响。领取时也会回收过期租约
  留下的暂存文件。

### 构建尝试时间线（值班排障）
每次 `claim` 都会开启一个**构建尝试（attempt，id 即租约 token）**，其生命周期与事件落在两张
SQLite 表中：`attempts`（尝试及队列权威终态）和 `attempt_events`（追加事件日志，`seq` 为持久
自增游标）。值班可按分片、按尝试查询每次构建实际进入的读源（`read_source`）、归并（`merge`）、
写块（`write_blocks`）阶段，以及构建报错、租约到期接手、队列确认发布等事件。

- **终态由队列权威维护**，worker 上报只追加历史：`running` → `published` / `rejected` /
  `superseded` / `expired` / `released`。已结束尝试的终态不会被任何迟到事件改写；当前状态以
  队列确认的发布与租约结果为准。
- **阶段上报与心跳/构建/提交解耦**：worker 用独立守护线程 + 有界本地缓冲上报。上报通道卡住时
  （队列宕机或 HTTP 挂起），续租、发布和接下一单都不受影响；事件带原始时间戳留在本地，通道
  恢复后补报，队列按 `event_ms`（发生时刻）与 `recorded_ms`（入库时刻）落库，可识别迟到补报。
- **重启续读**：`seq` 是持久 AUTOINCREMENT，队列重启后查询端用上次返回的 `next_after` 游标即可
  读到后续全部事件（含停机期间补报的阶段），不丢不重。
- 事件类型：队列侧 `attempt_started` / `lease_expired` / `lease_released` / `commit_rejected` /
  `commit_superseded` / `index_published`；worker 侧 `stage_enter` / `stage_exit`（payload 带
  `stage`）/ `build_failed`。

## 5. HTTP 接口

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET`  | `/health` | 健康检查；返回 `lease_ttl_ms`、`capacity` |
| `POST` | `/v1/requests` | 受理通知 `{request_id, shard_id, version}` |
| `POST` | `/v1/leases/claim` | 领取一个分片 `{worker_id}` → `{lease}`（无工作则 `null`） |
| `POST` | `/v1/leases/{token}/renew` | 续租 |
| `POST` | `/v1/leases/{token}/release` | 主动释放 |
| `POST` | `/v1/leases/{token}/commit` | 提交暂存索引 `{staged_path}` |
| `POST` | `/v1/attempts/{token}/events` | 追加 worker 阶段事件 `{events:[{event_type,event_ms,payload}]}` |
| `GET`  | `/v1/shards/{shard}` | 当前已发布版本与元数据 |
| `GET`  | `/v1/shards/{shard}/state` | 目标版本、发布版本、当前租约 |
| `GET`  | `/v1/shards/{shard}/timeline?after=&limit=&attempt=` | 构建尝试时间线（游标续读，可按尝试过滤） |
| `GET`  | `/v1/shards/{shard}/index` | 完整索引（流式） |
| `GET`  | `/v1/pending` | 仍欠更新的分片 |
| `GET`  | `/v1/stats` | 分片数、欠更新数、有效租约数、名额占用 |

错误响应统一为 `{"error": {"code", "message", ...}}`。关键码：
`capacity_exhausted`(429，含 `retry_after_ms`)、`lease_lost`(410)、`not_found`(404)、
`invalid_artifact`(422)、`conflict`(409)。

提交请求体示例与响应：

```jsonc
// POST /v1/requests
{"request_id": "r1", "shard_id": "shard-a", "version": 3}
// 200 accepted
{"request_id":"r1","shard_id":"shard-a","version":3,"status":"accepted",
 "satisfied_by":null,"accepted_version":3}
```

## 6. 索引文件格式

`RQIDX1` 魔数 + 若干块 + JSON footer + 16 字节尾指针。每块最多 `chunk_size` 条有序 posting
（`[term, doc_id, freq]`）。构建器将 posting 缓冲上限固定为 `chunk_size`：满则排序落盘成 run，
最后多路归并（扇入上限 16，必要时多轮）。读取器按 footer 的块目录逐块流式读取完整索引。

## 7. 可调参数

`serve`：`--capacity`（名额上限，默认 4）、`--lease-ttl-ms`（租约时长，默认 5000）、
`--port`（默认 0 = 随机）、`--ready-file`（就绪握手文件）。

`worker`：`--chunk-size`（构建缓冲/块大小）、`--jobs`（最多处理数）、`--drain`（无活即退出）、
`--idle-timeout`（空闲退出秒数）、`--pause-dir`（出现 `<shard>.pause` 即暂停写产物但继续续租）、
`--build-delay-ms`（模拟慢构建）、`--report-file`（原子写出的 JSON 报告）、
`--url-file`（从 ready 文件重新解析队列地址，队列换端口重启后自动跟随）。

## 8. 测试覆盖

`tests/test_multiprocess.py` 的场景：

1. **重复/乱序通知 + 容量**：幂等重放、目标单调、已覆盖视为满足、满载 429、已占名额可提目标。
2. **多进程构建 + 中途新版**：5 个独立 worker，构建中投递更高版本；最终全部到达目标，发布顺序单调，
   索引与内存参考实现逐条一致。
3. **租约到期 / 接手 / 迟到提交**：强杀 worker → 租约到期 → 其他进程接手发布；过期提交返回 410 且不发布。
4. **暂停隔离**：一个 worker 暂停写产物时，其他进程照常领取并发布；暂停者持续续租，恢复后完成。
5. **队列强杀 + 重启**：恢复目标、已发布索引（sha256 一致）与未到期租约；只派发仍欠更新且可领取的分片；
   飞行中的租约在重启后仍可提交。
6. **大索引**：块数 > 100、构建缓冲 ≤ chunk、HTTP 完整下载且校验和/内容与参考一致。
7. **时间线补报 + 重启游标续读**：构建中强杀队列，worker 继续构建/缓冲阶段事件；同 URL 重启后在原
   尝试上补报全部读源/归并/写块阶段并完成发布，`seq` 无空洞、游标续读不丢不重，补报事件
   `recorded_ms > event_ms`。
8. **接手 / 构建报错 / 终态不可变**：慢 worker 被强杀后租约到期、新尝试接手；过期提交 410 并留
   `commit_rejected`；迟到阶段只补历史、不改已结束尝试的终态；`build_failed` 与权威终态可区分；
   非法事件 409、未知尝试 404。

另含 28 个单测覆盖受理、容量、租约令牌唯一、过期拒绝、覆盖竞态、恢复、有界缓冲，以及时间线
尝试生命周期、游标续读、终态不可变、事件校验和上报线程隔离（上报卡死不阻塞构建）。
