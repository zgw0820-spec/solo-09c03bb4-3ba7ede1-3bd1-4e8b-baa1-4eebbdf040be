# 压力表封签换签（双工位）

检定员的封签撕坏了，从封签盒里取一张预印封签换上。本系统提供双工位换签页，
用一条 WAL（预写日志）记录保证“作废旧号 + 绑定新号”一起生效、落盘后才回执。

## 快速开始

```bash
docker compose up --build     # 打开 http://localhost:8080
```

本地裸跑（开发/自测）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --port 8000
```

预置数据在 `seed/preset.json`：5 台仪表（PG-001~005，绑定 SL-1001~1005）、
封签盒 10 张预印号（SL-2001~2010）。首次启动自动播种进 WAL，之后全部状态由 WAL 重放推导。

## 网页能试什么

- **两工位各自换签**：填旧封签号 + 换签单号。
- **两工位并发换同一旧号**：一键同时提交 A、B 两单，只准一单成功；
  另一单收到 `already_replaced`，响应里带换出的新号和胜出的单号。
- **凭原单重试**：同一单号同一旧号重发，取回当次的新号（哪怕该号后来又换过），
  且不产生新的 WAL 同步。
- **换签并模拟回执丢失**：服务端 WAL 落盘后立刻崩溃，回执永远送不到；
  Docker `restart` 策略拉起后，页面自动凭单号查到盘上记录。
- **重启服务**：演示重启后续办，盘上完整换签全部找回。
- **模拟半写退出**：WAL 尾部留半条帧后崩溃，重启时截断丢弃，可继续换签。
- **应急查单（班长查入账）**：暂停 WAL 同步制造“换签回执迟迟不回”，在**原进程**
  打开应急模式，正在等的查单和新查单都在同步放行前秒回，无需重发；
  页面显示服务 PID、查单耗时、在途换签数。
- 顶栏实时显示：WAL 有效记录数、**本进程实际 fsync 次数**、文件大小、
  上次启动重放条数 / 丢弃半写字节数；每单结果显示**等锁耗时、全程耗时、本单 WAL 同步次数**。

## 规则与对应实现

| 规则 | 实现 |
|---|---|
| 新号从未用过的号里取 | 封签盒按序取第一张 `unused` |
| 作废旧号+绑定新号一起生效 | 二者写进**同一条** WAL 记录，一次 fsync 落盘 |
| 落盘后才回执 | 先 `write+fsync` WAL，再改内存、再回响应 |
| 盒里没余号保留原绑定 | 不写 WAL、不改状态、单号不消耗，返回 `no_stock` |
| 两工位同旧号只准一单 | 进程内全局锁串行化临界区；后到单查 `voided` 得 `already_replaced`+新号 |
| 原单重试取回当次新号 | 台账按单号幂等，命中直接返回历史记录 |
| 旧单改填另一个封签号退回 | 单号已存在但旧号不符 → `409 order_mismatch` |
| 重启找回完整换签（含回执没送到的） | 启动时重放 WAL 全部有效帧 |
| 丢弃半写尾记录后继续 | 逐帧校验长度+CRC32，第一个坏帧处 `ftruncate` |

## 应急查单（回执迟迟未到，班长查入账）

当 WAL 同步受阻（磁盘卡顿等），换签线程停在“写 WAL 帧 → **fsync**”之间并一直
持有业务全局锁，普通查单会阻塞在等锁的 `futex` 上（strace 实测见
`samples/sync-pause/README.md`）。应急机制在**同一个进程**内解决，不重启：

1. **暂停 WAL 同步**（`POST /admin/sync/pause {"paused":true}`）：
   门闩 `sync_gate` 在 fsync 前拦住换签线程。帧虽已 write，但未 fsync 不 apply、
   不进内存/快照，等价于“尚未入账”；在途登记在 `in_flight`。
2. **打开应急模式**（`POST /admin/emergency {"on":true}`）：
   查单/状态接口不再抢全局锁，改读每次落盘后发布的**不可变快照** `snapshot`。
   正在锁上等待的查单靠 50ms 轮询发现开关后，当场转快照返回，**无需重发**；
   新查单同样秒回（实测服务端 0.01ms 量级）。
3. **恢复同步**（`{"paused":false}`）：门闩放行，原换签线程自动继续
   fsync → apply → 发成功回执，客户端那个一直挂着的请求自己拿到 200，**无需重发**。
4. 恢复后工位凭成功回执立即查到该单；**切回普通模式后结果一致**——两种模式
   读的是同一份已 fsync 的状态，响应带同一个 `snapshot_version`。

查单响应始终给两项并以同一份已落盘状态为准：当次新签 `new_seal` 与
仪表当前封签 `current_seal`（同一 `snapshot_version` 下取值）。
还在等同步的单返回 HTTP 200 + `status=not_posted`、`waiting_sync=true`；
换签落盘后才变为 `posted`，即“换签落盘才回成功”。

> 注意：应急模式只放行**查**。暂停期间新提交的换签一样会卡在 fsync 前，
> 不会因为应急模式而提前生效或提前回执。

## WAL 格式

`wal.log` 由帧组成：`[4B 小端 payload 长度][4B crc32(payload)][payload(JSON)]`。
记录类型：`instrument` / `pool_seal`（播种）、`replace`（换签）。
只有换签成功才写 WAL，因此幂等重试、冲突退回、缺号保留的 `wal_synced` 都是 0。
每 apply 一条已 fsync 的记录就发布一次不可变快照（版本号=WAL 有效记录数），
应急查单读的就是这份与落盘状态严格一致的快照。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/replace` | 换签。体：`{order_no, old_seal, simulate_crash?}` |
| GET | `/api/orders/{order_no}` | 查换签单（含重启找回的）；带查单耗时 `query_ms`、PID、模式与快照版本 |
| GET | `/api/seals/{seal_no}` | 封签溯源：当前绑定 / 作废去向 / 盒中未用 |
| GET | `/api/state` | 仪表、封签盒、台账、WAL 统计（应急模式走快照） |
| GET | `/api/health` | 健康检查（含 pid，用于判断重启） |
| POST | `/admin/sync/pause` | 暂停/恢复 WAL 同步门闩，体：`{paused}` |
| POST | `/admin/emergency` | 开/关应急查单模式，体：`{on}` |
| GET | `/admin/control` | 应急开关、同步暂停、在途换签、应急查单次数、PID |
| POST | `/admin/kill` | 进程退出（重启续办演示） |
| POST | `/admin/torn` | 写半条帧后退出（半写恢复演示） |

## 半写退出样例

`samples/torn-wal/wal.log` 是预生成的现场：播种 + 两笔完整换签 + 尾部半条帧。
把它复制为 `data/wal.log` 再启动即可看到恢复过程，详见 `samples/torn-wal/README.md`。
重新生成：`python3 scripts/make_torn_sample.py`。

## 自测

```bash
python3 tests/selftest.py        # 原有 20 项：换签规则、并发、崩溃/半写恢复
python3 tests/emergency_test.py  # 应急 21 项：暂停→应急→恢复全流程、无重发、两模式一致、同 PID
```

起真实 uvicorn 子进程跑断言。应急专项覆盖：同步暂停后换签无回执且未入账、
普通查单被锁挡住、应急开关后在途查单与新查单均秒回、恢复后原请求自行成功、
恢复后立即查到且两签同快照版本、切回普通模式结果一致、全程 PID 不变。

## 目录

```
app/main.py            FastAPI 端点（同步端点 + 线程池 + 全局锁 + 应急管理面）
app/store.py           WAL 引擎、换签规则、同步门闩、应急快照查单
app/static/index.html  双工位换签页 + 应急查单卡（PID/耗时/在途数）
seed/preset.json       预置仪表与封签号
samples/torn-wal/      半写退出样例
samples/sync-pause/    可暂停 WAL 同步样例 + strace 实测脚本与证据
scripts/make_torn_sample.py
tests/selftest.py      端到端自测（20 项）
tests/emergency_test.py 应急查单端到端自测（21 项）
Dockerfile / docker-compose.yml
```

说明：单进程单实例设计（双工位共用后端）。若要多实例横向扩展，
需要把锁和 WAL 换成外部存储（如 PostgreSQL 事务），不在本演示范围内。
