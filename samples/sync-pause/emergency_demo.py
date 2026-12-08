#!/usr/bin/env python3
"""本地应急查单演练编排（裸跑，无需 Docker）。

在临时目录起真实 uvicorn 服务，自动走一遍：
  1. 暂停 WAL 同步（/admin/sync/pause）
  2. 后台发一笔换签（线程阻塞在 fsync 前，回执迟迟不回）
  3. 普通查单实测：请求卡在等全局锁（可用 strace 看到 futex）
  4. 原进程打开应急模式：在途查单与新查单都立刻返回“未入账”
  5. 恢复同步：原换签线程自动 fsync 并成功回执，无需重发
  6. 再查该单：已入账，当次新签与仪表当前封签一致

strace 实测见同目录 README.md。用法：
  python3 samples/sync-pause/emergency_demo.py
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PORT = int(os.environ.get("DEMO_PORT", "8793"))
BASE = f"http://127.0.0.1:{PORT}"


def api(method, path, body=None, timeout=15):
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read()), (time.perf_counter() - t0) * 1000
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read()), (time.perf_counter() - t0) * 1000
    except Exception as e:
        return None, {"error": type(e).__name__}, (time.perf_counter() - t0) * 1000


def main():
    tmp = tempfile.mkdtemp(prefix="emg-demo-")
    data_dir = os.path.join(tmp, "data")
    log_path = os.path.join(tmp, "server.log")
    env = dict(os.environ, DATA_DIR=data_dir,
               PRESET=os.path.join(ROOT, "seed", "preset.json"))
    print(f"[demo] 临时数据目录 {data_dir}，端口 {PORT}")
    logf = open(log_path, "ab")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=ROOT, env=env, stdout=logf, stderr=subprocess.STDOUT)
    try:
        for _ in range(150):
            s, b, _ = api("GET", "/api/health", timeout=2)
            if s == 200:
                pid = b["pid"]
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"服务未启动，见 {log_path}")
        print(f"[demo] 服务已启动，PID={pid}（全程不重启）")

        order = "JD-EMG-0001"
        old_seal = "SL-1001"

        print("\n① 暂停 WAL 同步")
        print("  ", api("POST", "/admin/sync/pause", {"paused": True})[1])

        print("\n② 后台提交换签（预期：回执迟迟不回，线程卡在 fsync 前）")
        box = {}

        def worker():
            box["r"] = api("POST", "/api/replace",
                           {"order_no": order, "old_seal": old_seal}, timeout=30)

        th = threading.Thread(target=worker)
        th.start()
        time.sleep(1.0)
        print("   1 秒后换签回执：", "仍未返回（在途）" if "r" not in box else box["r"])
        print("   在途列表：", api("GET", "/admin/control")[1]["in_flight"])

        print("\n③ 普通查单实测（预期：被全局锁挡住，1 秒超时）")
        s, b, ms = api("GET", f"/api/orders/{order}", timeout=1)
        print(f"   结果 status={s} body={b} 耗时={ms:.0f}ms（超时即证明卡在锁上）")

        print("\n④ 原进程打开应急模式")
        print("  ", api("POST", "/admin/emergency", {"on": True})[1])
        time.sleep(0.15)  # 等③中卡住的查单轮询到应急开关并自行返回
        s, b, ms = api("GET", f"/api/orders/{order}")
        print(f"   应急查单（在途单）：status={s} 耗时={ms:.1f}ms")
        print("  ", json.dumps(b, ensure_ascii=False))
        s, b, ms = api("GET", "/api/orders/JD-NEVER-EXIST")
        print(f"   应急查单（不存在单）：status={s} 耗时={ms:.1f}ms body={b}")

        print("\n⑤ 恢复 WAL 同步（预期：原换签线程自动继续，无需重发）")
        print("  ", api("POST", "/admin/sync/pause", {"paused": False})[1])
        th.join(timeout=15)
        s, b, ms = box["r"]
        print(f"   原换签请求自行返回：status={s} 耗时={ms:.0f}ms new_seal={b.get('new_seal')}")

        print("\n⑥ 恢复后立即查单（应急模式仍开着）")
        s, b, ms = api("GET", f"/api/orders/{order}")
        print(f"   status={s} 耗时={ms:.1f}ms")
        print("  ", json.dumps(b, ensure_ascii=False))
        assert b["new_seal"] == b["current_seal"], "当次新签与仪表当前封签必须一致"

        print("\n⑦ 切回普通模式再查，结果一致")
        api("POST", "/admin/emergency", {"on": False})
        s, b, ms = api("GET", f"/api/orders/{order}")
        print("  ", json.dumps(b, ensure_ascii=False))
        st = api("GET", "/api/state")[1]
        print(f"\n[demo] 完成。fsync 总次数={st['wal']['sync_count']}，"
              f"应急查单次数={st['emergency_queries']}，PID 仍为 {st['pid']}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
