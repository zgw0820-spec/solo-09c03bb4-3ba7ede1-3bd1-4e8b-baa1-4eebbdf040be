# 可暂停 WAL 同步的本地样例（应急查单 + strace 实测）

模拟“换签迟迟没有回执，班长要查这张单有没有入账”的现场，并实测普通查单卡在哪里。

## 文件

| 文件 | 作用 |
|---|---|
| `emergency_demo.py` | 一键裸跑演练：暂停 → 换签卡住 → 普通查单被挡 → 开应急 → 秒回未入账 → 恢复 → 成功入账 |
| `strace_trace.sh` | 用 strace 起服务，跑两组实验并保存 trace 证据（setsid 隔离，结束自动清理） |
| `trace-evidence/` | 2026-12-08 实测保存的关键 trace 片段与 HTTP 响应（脚本可随时复现覆盖） |

## 一键演练（不需要 strace）

```bash
pip install -r requirements.txt
python3 samples/sync-pause/emergency_demo.py
```

预期输出要点（实测节选）：

```
① 暂停 WAL 同步            -> {'sync_paused': True, ...}
② 后台提交换签             -> 1 秒后回执仍未返回，在途列表含该单
③ 普通查单（1s 超时）       -> TimeoutError，耗时 1001ms（被全局锁挡住）
④ 打开应急模式后应急查单    -> 1.6ms 返回 not_posted / waiting_sync=true
⑤ 恢复 WAL 同步            -> 原换签请求自行返回 200，new_seal=SL-2001（未重发）
⑥ 恢复后立即查单           -> posted，当次新签=仪表当前封签=SL-2001，同一快照版本
⑦ 切回普通模式再查         -> 结果一致
```

## strace 实测：普通查单卡在哪里

```bash
bash samples/sync-pause/strace_trace.sh
```

### 实验 A：应用门闩暂停 WAL 同步

换签线程先把 WAL 帧 `write` 进文件句柄，随后阻塞在门闩
`threading.Event` 对应的 futex 上；恢复时被 `FUTEX_WAKE` 唤醒，**之后**才调用
`fsync`（实测见 `trace-evidence/A-gate-replace-thread.txt`）：

```
837 22:25:09.710470 write(3, "...{\"type\":\"replace\",\"order..."..., 144) = 144
837 22:25:13.246490 futex(0xa563d4, FUTEX_WAIT_BITSET_PRIVATE, ...) <unfinished ...>
837 22:25:13.247187 fsync(3 <unfinished ...>
837 22:25:13.247572 <... fsync resumed>) = 0
```

普通查单线程拿不到换签线程持有的业务全局锁，每 50ms
（`LOCK_POLL_SECONDS`）在锁的 futex 上超时一次，直到客户端 2 秒超时
（见 `trace-evidence/A-gate-query-thread.txt`）：

```
843 22:25:11.212939 futex(0x290a3740, FUTEX_WAIT_BITSET_PRIVATE, ...) = -1 ETIMEDOUT
843 22:25:11.263141 futex(0x290a3740, FUTEX_WAIT_BITSET_PRIVATE, ...) = -1 ETIMEDOUT
...（每 50ms 一次，与换签持锁窗口完全重合）
```

结论：**普通查单卡在等业务全局锁的 `futex(FUTEX_WAIT)` 上**，不是卡在网络或
WAL 文件 IO；根因是换签临界区覆盖了“写 WAL + fsync”，同步受阻时锁一直不释放。

### 实验 B：strace 故障注入让真实 fsync 阻塞 3 秒

不依赖应用门闩，直接用 strace 给 `fsync` 注入 3 秒延迟
（`-e inject=fsync:delay_enter=3000000`，单位微秒），模拟磁盘卡顿
（见 `trace-evidence/B-inject-fsync.txt`）：

```
1017 22:26:00.737616 fsync(3 <unfinished ...>
1017 22:26:03.743302 <... fsync resumed>) = 0 (DELAYED)
```

这 3 秒里换签线程停在内核 `fsync()` 中、仍持业务锁；普通查单线程同样在锁
futex 上轮询超时（见 `B-inject-query-thread.txt`），客户端 2.5 秒超时
（HTTP=000，见 `trace-evidence/http-responses.txt`）。
说明即使阻塞点是真实的磁盘 fsync，普通查单的表现与实验 A 完全一致。

### 应急模式为什么不卡

打开应急模式后，查单不再尝试获取业务锁，直接读最近一次已落盘状态发布的
不可变快照（`Store.snapshot`），所以上述 futex 等待整条路径都不会进入，
实测服务端耗时 0.01ms 量级。等待中的查单靠 `_read_lock` 的 50ms 轮询发现
应急开关后自行转快照返回，**请求无需重发**。
