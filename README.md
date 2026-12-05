# NFSv3 写回演练（单文件导出，带暂写缓存上限）

用 FastAPI 模拟"虚拟机集中启动写 NFS 共享盘"的场景：服务端以**一个本地文件**作为磁盘，
客户端按定长块 `WRITE(UNSTABLE)` 暂写到内存脏块缓存，再用块号区间 `COMMIT` 刷盘。
本版在原始"重启丢未落盘写入"演练之外，加入**暂写缓存块数上限的在线管理**：
值班员可在集中启动时限流，缓存满了仍能写（先刷旧块腾位或直接落盘新块），
并通过 `/stats` 实时查看上限与用量。

## 实现（`app/main.py`）

### 服务端状态

| 概念 | 实现 |
| --- | --- |
| 磁盘 | 单个本地文件（`DATA_FILE`，默认 `data/export.bin`，容器内 `/data/export.bin`） |
| 块 | 定长 `BLOCK_SIZE` 字节（默认 128），块号即偏移 `block_no * BLOCK_SIZE` |
| 暂写缓存 | `dirty: {块号: {data, verifier}}`，按块号去重——同一块反复暂写只占一格（覆盖旧内容） |
| 已落盘索引 | `persisted: {块号: 该内容落盘时的写验证值}`，用于 COMMIT 确认提前落盘/重复确认 |
| 缓存上限 | `effective_limit`（生效值）+ `desired_limit`（待生效的调低目标），初始值取环境变量 `CACHE_LIMIT`（默认 64） |
| 写验证值 | writeverf3，8 字节随机 hex；重启重新生成 |
| 落盘故障开关 | `flush_fault`，由 `POST /admin/fault` 注入，模拟磁盘写失败 |
| 锁 | 一把 `threading.Lock` 串行化所有写/提交/调额，保证并发下上限不被突破 |

### 缓存满了怎么写（`POST /nfs/write`）

- 同一块再次暂写：直接覆盖那一格，**不新增占用**，并使该块此前的"已确认"失效。
- 新块且缓存未满：进缓存，回 `committed=UNSTABLE`。
- 新块但缓存已满：**先把最旧的脏块刷盘腾位（eviction，LRU 取字典首项）**，新块本身仍落缓存；
  回包在 `evicted_to_disk` 里回报被驱逐落盘的旧块。因此缓存上限永远不会被突破。
- 上限为 0 时：新块进缓存后立即被自身驱逐，等价于**直接落盘新块**，回 `committed=FILE_SYNC`。
- `DATA_SYNC`/`FILE_SYNC`：绕过缓存直写盘并 fsync。
- WRITE 回包按**实际落盘状态**回报：`committed`（UNSTABLE / FILE_SYNC）+ `evicted_to_disk` + 当前 `cache{limit,desired_limit,used}`。

### 在线调额（`POST /nfs/cache-limit`）

请求体 `{"cache_limit": n, "drain": true|false}`（`drain` 默认 **false**）：

- `n >= 当前用量`：立即生效，`status="effective"`。
- `n < 当前用量`：先登记 `desired_limit=n`。
  - `drain=false`：不主动刷盘，保持 `status="pending_until_usage_drops"`；
    待后续 COMMIT 或写驱逐把用量降到 `n` 以内，上限才自动生效（`_apply_due_limit`）。
  - `drain=true`：立即刷掉足够多的最旧脏块把用量压到 `n`，随即生效；
    若刷盘报错，**整次调额失败**，清掉待生效值、沿用旧上限，已在缓存里的块不受影响。

### COMMIT 语义（`POST /nfs/commit`）

- 把区间 `[from_block, to_block)` 内的脏块一次性写盘并 fsync，移出缓存、记入 `persisted`。
- `persisted` 回包确认区间内**所有最新内容已在当前写验证值下落盘**的块，包括：
  本次刚刷的、此前因满额被提前驱逐的、stable 直写的、以及上次 COMMIT 已确认的——
  所以**同一验证值下重发 COMMIT 仍能确认同一批块（幂等）**。
- 同一块后来又收到暂写：该块从 `persisted` 移除，**须等最新内容再次落盘才会被确认**。
- 重启会换写验证值并清空 `persisted`，旧验证值下的确认不再成立（配合客户端补写）。

### 落盘故障契约（`POST /admin/fault`）

- 打开 `fail_flush` 后，任何需要真实 I/O 的操作（满额写的驱逐、stable 直写、COMMIT 刷盘、drain 调额）
  抛 `DiskFlushError`，接口返回 **500**。
- **本次新写/调额失败且不留副作用**：满额写失败会回滚本次插入，缓存与上限保持原样。
- **原先已在缓存、未刷的块仍在**，故障关闭后照常可以 COMMIT（见实测）。
- 不需要 I/O 的纯暂写（缓存还有空位）在故障期间仍可成功。

### `/stats` 返回的上限与用量

`cache_limit`（生效上限）、`cache_desired_limit`（待生效值，无则 null）、`cache_used`（当前占用块数），
另有 `dirty_blocks`、`persisted_blocks`、累计 `evictions`、`limit_adjustments`、`syncs` 等。

### 接口一览

| 方法 路径 | 作用 |
| --- | --- |
| `POST /nfs/write` | 写块（UNSTABLE 暂写 / DATA_SYNC、FILE_SYNC 直写），回报实际落盘状态与驱逐列表 |
| `POST /nfs/commit` | 按区间刷盘并确认（含提前落盘块，可幂等重发） |
| `GET  /nfs/read` | 只读盘上文件，未写尾部补零 |
| `POST /nfs/cache-limit` | 在线调整暂写块数上限（drain 控制是否立即刷盘收缩） |
| `GET  /stats` | 上限、待生效值、用量及各项计数 |
| `POST /admin/fault` | 注入/解除落盘故障 |
| `POST /admin/restart` | 模拟重启：丢未落盘块、换写验证值 |
| `POST /admin/reset` | 格盘并清空缓存（计数器保留，便于按差值核对） |
| `POST /exercise/run` | 原始演练：写 `/docs` → 重启 → 两段刷盘补写 → 读回校验 |
| `POST /exercise/cache` | 缓存演练：满额写入、调低上限、幂等确认、故障恢复，内置 30 项断言 |

## 在 /docs 演示满额写入与调低上限

服务起来后打开 `http://127.0.0.1:8000/docs`（Swagger UI，每个请求体都带示例，可直接 "Try it out"）：

1. `POST /admin/reset` 清场；`POST /nfs/cache-limit`  body `{"cache_limit": 3}` 把上限定为 3。
2. 连续 `POST /nfs/write` 写块 0..4（UNSTABLE）：前 3 块进缓存，写块 3、4 时回包
   `evicted_to_disk` 分别为 `[0]`、`[1]`——**满额后刷旧块腾位，新块照样写入**；`GET /stats` 见
   `cache_used=3`、`dirty_blocks=[2,3,4]`、`persisted_blocks=[0,1]`。
3. `POST /nfs/cache-limit` body `{"cache_limit":1,"drain":false}`：回
   `status="pending_until_usage_drops"`、`cache_limit` 仍为 3、`desired_limit=1`——**调低上限待生效**。
4. 此时脏块为 `[2,3,4]`（0、1 已提前驱逐落盘）。`POST /nfs/commit` body
   `{"from_block":2,"to_block":4}` 刷掉脏块 2、3，`cache_used` 由 3 降到 1，回包 `cache.limit` 变为 1、
   `desired_limit=null`——**待刷块数进到新上限以内，调额自动生效**（注意：只 COMMIT 那些早已
   提前落盘的块不会降低 `used`，也就不会触发待生效上限；必须真的刷掉在缓存里的脏块）。
5. （可选）`POST /admin/fault` body `{"fail_flush":true}` 后再写一个需要驱逐的新块，得到 500；
   再 `{"fail_flush":false}` 解除，原来挂着的脏块仍可 COMMIT。

也可一键跑内置演练（自带断言）：`POST /exercise/cache`，回包 `all_checks_passed=true` 即全部通过。

## 运行（Docker Compose）

```bash
docker compose up -d --build
curl http://127.0.0.1:8000/stats | python3 -m json.tool
curl -X POST http://127.0.0.1:8000/exercise/cache | python3 -m json.tool   # 缓存上限演练
curl -X POST http://127.0.0.1:8000/exercise/run   | python3 -m json.tool   # 重启+两段刷盘演练
./scripts/selftest.sh        # 触发两套演练并断言，外加手工故障-再提交场景
docker compose down          # 数据在命名卷 nfsdata 中，down 后仍在
```

`CACHE_LIMIT` 已在 `Dockerfile`/`docker-compose.yml` 暴露为环境变量（默认 64），可按需覆盖。
`docker compose restart nfsdrill` 即一次真实重启：进程内存里的脏块丢失、写验证值重新生成，
与 `/admin/restart` 语义一致；卷上导出文件保留。

本地无 Docker 时等价跑法：

```bash
python3 -m pip install -r app/requirements.txt
DATA_FILE=data/export.bin BLOCK_SIZE=128 CACHE_LIMIT=64 \
  python3 -m uvicorn main:app --app-dir app --port 8000 &
./scripts/selftest.sh
```

## 实测

本环境无 Docker，以下为 uvicorn 直跑（Python 3.11.2，fastapi 0.165.1 / pydantic 2.14.4 /
httpx 0.29.0 / uvicorn 0.55.0）的真实输出；Compose 文件仅做了 YAML/配置校验，未实际构建，属待补验证。

### 满额写入（上限 3，写块 0..4）

```text
block 0 -> UNSTABLE evicted []      cache {limit:3, used:1}
block 1 -> UNSTABLE evicted []      cache {limit:3, used:2}
block 2 -> UNSTABLE evicted []      cache {limit:3, used:3}
block 3 -> UNSTABLE evicted [0]     cache {limit:3, used:3}
block 4 -> UNSTABLE evicted [1]     cache {limit:3, used:3}
stats: limit=3 used=3 desired=None dirty=[2,3,4] persisted=[0,1]
```

同一块（块 2）连续再写 3 次，`cache_used` 始终为 3、`dirty_blocks` 仍为 `[2,3,4]`——反复暂写只占一格。

### 调低上限待生效（drain=false）与自动生效

```text
POST cache-limit {cache_limit:1, drain:false}   # 此时 dirty=[2,3,4]，used=3
 -> {cache_limit:3, desired_limit:1, cache_used:3, status:"pending_until_usage_drops"}
POST commit {from_block:2, to_block:4}          # 真刷掉脏块2、3，used 3->1
 -> {persisted:[2,3], cache:{limit:1, desired_limit:null, used:1}}   # 进到新上限，调额生效
```

`drain=true` 时则立即刷旧块收缩：上限 5、占用 5 调到 2，返回 `status=effective`、
`dirty=[3,4]`、`persisted=[0,1,2]`。上限调 0 后新块直接落盘（`committed=FILE_SYNC`、`used=0`）。

### COMMIT 确认提前落盘块、幂等、再写失效

- 上限 3 写 5 块后 `COMMIT [0,5)`：`persisted=[0,1,2,3,4]`（含提前驱逐的 0、1）；
  **原样重发一次 COMMIT，仍回 `persisted=[0,1,2,3,4]`**。
- 块 1 再暂写后，`COMMIT [0,1)` 只确认 `[0]`（块 1 为脏不确认）；`COMMIT [1,2)` 刷盘后才确认 `[1]`。

### 落盘失败后再次提交（重点自测）

```text
上限1，块5被驱逐落盘、块6在缓存；打开 fail_flush：
  满额写块7            -> 500 {"detail":"disk flush failed: simulated disk flush failure"}
  drain 调额到 0       -> 500 {"detail":"cap adjustment failed, previous cap retained: ..."}
  stats（故障中）       -> dirty=[6] limit=1 desired=None flush_fault=true   # 新写失败无副作用，旧块6仍在
  stable 直写块30      -> 500
关闭 fail_flush 后：
  COMMIT [6,7)         -> persisted=[6]                                  # 原先未刷的块仍可提交
  重发同一 COMMIT       -> persisted=[6]                                  # 幂等
```

`./scripts/selftest.sh` 全绿（连续多轮稳定，断言按计数器差值编写，可重复执行）：

```text
SELFTEST OK: restart survived, two-segment flush rewrote and persisted all blocks
SELFTEST OK: bounded-cache drill passed all 30 checks
SELFTEST OK: flush failure failed the new write, old dirty block recommitted
ALL SELFTESTS PASSED
```

并发补充验证：上限 2 下 4 个线程各写 10 个不同新块（共 40 块），无请求失败，
`cache_used` 始终 ≤ 2，最终 40 个块号恰好分布在 `dirty(2)+persisted(38)`，无丢失、无超上限。

原始 `/exercise/run`（`/docs` 1063 字节 → 9 块）回归正常：24 个请求（18 写 + 4 COMMIT + 1 读回，
多出的 1 个请求来自演练开头显式把上限设回 `MAX_BLOCKS`），`syncs=4`（无驱逐，仅 4 次 COMMIT 的 fsync），
读回与 `/docs` 逐字节一致，重启后两段刷盘补写、验证值轮换逻辑保持不变。参数校验：非定长块、
非法 hex、非法 stable_how、区间颠倒、负上限、缺字段均返回 422。

## 待补项

- 本环境无 Docker，`docker compose up --build` 路径未实际执行，仅校验了 compose/Dockerfile 配置；
  需在有 Docker 的机器上验证构建、卷挂载与 `CACHE_LIMIT` 注入。
- COMMIT 一次刷多块并非原子：未模拟"写到一半掉电"的部分落盘；故障注入是整批前置开关，
  不能表达单块级别的瞬时 I/O 错误。
- 驱逐策略固定为最旧块（字典插入序的 LRU 近似），未做访问时间/热度等更复杂策略，也未持久化缓存索引。
- 指标为进程内计数，真实重启后归零（演练用差值断言规避），未做持久化或 Prometheus 导出。
- 未实现 NFSv3 真实的 offset/count 语义、文件句柄/属性、`GETATTR`/`FSINFO` 等协议面；
  验证值仅按重启轮换，未与稳定性级别联动。
- 客户端重试无超时/退避，网络分区、补写中途再次重启（需按块循环直到确认）未演练。
