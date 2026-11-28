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
```

## 2. 运行测试（可重跑，80 秒预算）

```bash
python3 tests/test_multiprocess.py
```

一条命令跑完所有多进程场景，输出每条断言的可读结果与总耗时（本机约 5–6 秒，远低于 80 秒）。
每次运行使用新的临时目录，可反复重跑；从任意工作目录执行均可。任何失败或总耗时超过 80 秒
都会返回非零退出码。提交幂等 / 重发 / 强杀恢复的专项验证（同样一条命令、80 秒预算）：

```bash
python3 tests/test_commit_idempotency.py
```

快速语义单测：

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
| `refresh_queue/worker.py` | 工作进程：领取 → 心跳续租 → 构建 → 提交；暂停与丢失处理 |
| `refresh_queue/client.py` | HTTP 客户端（含索引流式下载） |
| `refresh_queue/cli.py` | `serve` / `worker` / `submit` / `query` / `stats` 子命令 |
| `fixtures/harness.py` | 确定性源数据生成、参考实现、进程编排 |
| `fixtures/make_fixtures.py` | 生成演示源数据 |
| `tests/test_unit.py` | 26 个快速语义单测（无子进程） |
| `tests/test_multiprocess.py` | 6 个多进程端到端场景 |
| `tests/test_commit_idempotency.py` | 5 个提交幂等 / 重发 / 强杀恢复端到端场景 |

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
- **提交按租约幂等**：整个提交（查重 → 校验 → 移动产物 → 更新分片 → 记录结果）在一个写事务内完成。
  多份产物同时提交同一租约时只有第一份生效，后续请求返回已记录的结果，**不会覆盖或删除已发布的索引**。
- 提交结果记录在 `commits` 表（SQLite，随队列持久化）。响应丢失后 worker 用**原提交**重发即可确认结果
  ——即使队列已重启、或同一分片已发布更新版本，重发仍返回最初的结果；从未生效且租约已过期的提交
  依旧返回 410。
- 提交生效前强杀队列：数据库从未指向未完成的产物，重启后旧索引仍可完整下载；租约仍有效时可用
  原暂存产物重试（若产物在崩溃前已被移动、事务未提交，重试会认领该已移动文件并完成提交）。
- 提交时校验在事务内进行；旧版本提交永不覆盖已发布的更新版本（返回 `superseded`，同样被记录，
  重发得到相同答案）。
- 提交只接受**属于本租约**的暂存文件：文件名必须以租约 token 前缀开头，且必须位于 staging 目录内，
  否则返回 `422`。因此一个进程无法发布别人的或过期尝试的产物。

### 查询
- `GET /v1/shards/{shard}` 返回当前已发布版本、文件路径、大小、`sha256`。
- `GET /v1/shards/{shard}/index` 流式返回**完整**索引（分块写出，不整块载入内存），响应头携带
  `X-Published-Version` / `X-Index-Size` / `X-Index-SHA256`。

### 崩溃恢复
- 所有状态（目标、发布指针、请求、租约、meta）都在 SQLite 中，队列进程被强杀后重启即可恢复。
- 重启只继续派发“仍欠更新且当前无有效租约”的分片；重启后仍有效的租约可继续续租并提交。
- 启动时清理 staging 中无对应有效租约的孤儿临时文件；已发布索引不受影响。领取时也会回收过期租约
  留下的暂存文件。

## 5. HTTP 接口

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET`  | `/health` | 健康检查；返回 `lease_ttl_ms`、`capacity` |
| `POST` | `/v1/requests` | 受理通知 `{request_id, shard_id, version}` |
| `POST` | `/v1/leases/claim` | 领取一个分片 `{worker_id}` → `{lease}`（无工作则 `null`） |
| `POST` | `/v1/leases/{token}/renew` | 续租 |
| `POST` | `/v1/leases/{token}/release` | 主动释放 |
| `POST` | `/v1/leases/{token}/commit` | 提交暂存索引 `{staged_path}` |
| `GET`  | `/v1/shards/{shard}` | 当前已发布版本与元数据 |
| `GET`  | `/v1/shards/{shard}/state` | 目标版本、发布版本、当前租约 |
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
`--commit-retry-s`（提交响应丢失后重发原提交的时长预算，默认 20 秒）。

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

另含 26 个单测覆盖受理、容量、租约令牌唯一、过期拒绝、覆盖竞态、提交幂等（并发重复提交、
重发确认、跨重启/跨新版确认、崩溃后产物认领、过期重发仍拒）、恢复与有界缓冲。

`tests/test_commit_idempotency.py` 的场景（`python3 tests/test_commit_idempotency.py`，80 秒预算）：

1. **同一租约的重复提交**：两份不同产物并发提交同一租约，只有一份生效；两者得到相同的结果，
   已发布索引不被覆盖或删除，重发原提交返回相同结果。
2. **响应丢失**：人为让首个提交响应超时（写锁阻塞服务端提交），重发后确认原结果；目标升高时
   仍发布领取时确定的版本，分片随后追赶；发布新版后、队列重启后重发仍确认原结果且新版不受影响。
3. **worker 重发跨强杀**：worker 提交在飞行中时 SIGKILL 队列，同地址重启后 worker 自动重发原提交
   并成功发布。
4. **提交生效前强杀**：重启后旧索引完整可下载（sha256 一致），租约有效时用原产物重试成功；
   准备提交期间其他分片可正常领取与续租。
5. **过期未成功提交**：返回 410，重发仍是 410，之后其他进程可正常接手发布。
