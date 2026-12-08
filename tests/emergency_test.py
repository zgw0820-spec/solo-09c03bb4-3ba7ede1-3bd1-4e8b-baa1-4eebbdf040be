#!/usr/bin/env python3
"""应急查单端到端自测：起真实 uvicorn 子进程，覆盖“同步暂停→应急→恢复”全流程。

用法：  python3 tests/emergency_test.py
覆盖：
  E1 暂停 WAL 同步后换签请求阻塞，无成功回执、未入账
  E2 暂停期间普通查单（走全局锁）被卡住
  E3 原进程打开应急模式：正在等待的查单无需重发即返回“未入账”
  E4 应急模式下新查单同样秒回，且带在途标志
  E5 恢复同步：原换签请求自动成功返回（无需重发），fsync 计数 +1
  E6 恢复后工位立即查到该单：当次新签与仪表当前封签来自同一快照版本
  E7 切回普通模式结果一致，快照版本相同
  E8 暂停前已落盘的单，应急模式下显示已入账且两签一致
  E9 全程同一 PID（不重启进程）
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

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = 8792
BASE = f"http://127.0.0.1:{PORT}"

passed, failed = [], []


def check(name, cond, detail=""):
    (passed if cond else failed).append(name)
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  | {detail}" if detail else ""))


def api(method, path, body=None, timeout=10):
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def start_server(data_dir, log_path):
    env = dict(os.environ, DATA_DIR=data_dir,
               PRESET=os.path.join(ROOT, "tests", "preset_test.json"))
    logf = open(log_path, "ab")
    p = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=ROOT, env=env, stdout=logf, stderr=subprocess.STDOUT)
    for _ in range(150):
        if p.poll() is not None:
            raise RuntimeError(f"server exited early, see {log_path}")
        try:
            s, b = api("GET", "/api/health")
            if s == 200:
                return p, b["pid"]
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"server did not start, see {log_path}")


def stop_server(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def main():
    tmp = tempfile.mkdtemp(prefix="emgtest-")
    data_dir = os.path.join(tmp, "data")
    log_path = os.path.join(tmp, "server.log")
    print(f"[emergency-test] data_dir={data_dir}")
    p, pid = start_server(data_dir, log_path)
    try:
        # E0：先做一笔正常换签，作为“暂停前已入账”的对照单
        s, b = api("POST", "/api/replace", {"order_no": "E-DONE", "old_seal": "SL-1001"})
        check("E0 准备：暂停前一笔换签已落盘", s == 200 and b["new_seal"] == "SL-2001",
              json.dumps(b, ensure_ascii=False))
        syncs0 = api("GET", "/api/state")[1]["wal"]["sync_count"]

        print("-- E1 暂停 WAL 同步，换签应阻塞且无回执、未入账")
        api("POST", "/admin/sync/pause", {"paused": True})
        replace_result = {}

        def fire_replace():
            replace_result["t0"] = time.perf_counter()
            try:
                replace_result["resp"] = api(
                    "POST", "/api/replace",
                    {"order_no": "E-WAIT", "old_seal": "SL-1002"}, timeout=30)
            except Exception as e:  # 超时等
                replace_result["resp"] = ("EXC", str(e))
            replace_result["elapsed"] = time.perf_counter() - replace_result["t0"]

        th = threading.Thread(target=fire_replace)
        th.start()
        time.sleep(1.2)  # 等请求进入服务端并卡在门闩上
        check("E1 换签请求 1.2s 内无回执（仍在等同步）",
              "resp" not in replace_result)
        ctrl = api("GET", "/admin/control")[1]
        check("E1 在途列表含 E-WAIT",
              any(x["order_no"] == "E-WAIT" for x in ctrl["in_flight"]),
              json.dumps(ctrl["in_flight"]))
        # 普通模式下 /api/state 走全局锁，此时应被挡住（短超时即证）
        try:
            api("GET", "/api/state", timeout=0.8)
            state_blocked = False
        except Exception:
            state_blocked = True
        check("E1 普通模式状态查询同样被全局锁挡住（应急模式才能绕过）", state_blocked)

        print("-- E2 普通查单走全局锁，应被持锁的换签线程挡住")
        qbox = {}

        def fire_normal_query(order):
            t0 = time.perf_counter()
            try:
                qbox[order] = ("resp", api("GET", f"/api/orders/{order}", timeout=30),
                               time.perf_counter() - t0)
            except Exception as e:
                qbox[order] = ("exc", str(e), time.perf_counter() - t0)

        qt = threading.Thread(target=fire_normal_query, args=("E-WAIT",))
        qt.start()
        time.sleep(1.0)
        check("E2 普通查单 1s 内未返回（卡在全局锁）", "E-WAIT" not in qbox)

        print("-- E3 原进程打开应急模式：等待中的查单无需重发即返回未入账")
        t_emg = time.perf_counter()
        api("POST", "/admin/emergency", {"on": True})
        qt.join(timeout=5)
        switch_to_return = time.perf_counter() - t_emg
        got = qbox.get("E-WAIT")
        check("E3 等待中的查单在应急开关后 5s 内自行返回（未重发）",
              got is not None and got[0] == "resp", str(got)[:200])
        if got and got[0] == "resp":
            (st, body), elapsed = got[1], got[2]
            check("E3 返回未入账+在途等同步",
                  st == 200 and body["status"] == "not_posted"
                  and body["waiting_sync"] is True and body["posted"] is False,
                  json.dumps(body, ensure_ascii=False))
            check("E3 应急开关打开后请求即刻转快照返回（<0.5s，未等同步放行）",
                  switch_to_return < 0.5,
                  f"开关到返回 {switch_to_return*1000:.0f}ms；请求总耗时 {elapsed*1000:.0f}ms "
                  f"（含开关前锁等待 {body['query_ms']}ms）")

        print("-- E4 应急模式下新查单（含另一线程新开的）同样秒回")
        s, b4 = api("GET", "/api/orders/E-WAIT")
        check("E4 新查单未入账", s == 200 and b4["status"] == "not_posted"
              and b4["mode"] == "emergency", json.dumps(b4, ensure_ascii=False))
        s, bd = api("GET", "/api/orders/E-DONE")
        check("E4 暂停前已落盘的单显示已入账",
              s == 200 and bd["status"] == "posted" and bd["new_seal"] == "SL-2001",
              json.dumps(bd, ensure_ascii=False))
        check("E4 已入账单两签以同一快照版本为准（新签=当前封签）",
              bd["new_seal"] == bd["current_seal"] and bd["snapshot_version"] == bd["order"]["seq"],
              f"new={bd['new_seal']} cur={bd['current_seal']} ver={bd['snapshot_version']}")

        print("-- E5 恢复同步：原换签线程自动继续，无需重发即拿到成功回执")
        api("POST", "/admin/sync/pause", {"paused": False})
        th.join(timeout=10)
        check("E5 原换签请求自行返回成功（未重发）",
              "resp" in replace_result and replace_result["resp"][0] == 200
              and replace_result["resp"][1]["status"] == "ok",
              json.dumps(replace_result.get("resp"), ensure_ascii=False))
        check("E5 实际 fsync 次数 +1",
              api("GET", "/api/state")[1]["wal"]["sync_count"] == syncs0 + 1)

        print("-- E6 恢复后应急模式立即查到该单，两签来自同一份已落盘状态")
        s, b6 = api("GET", "/api/orders/E-WAIT")
        check("E6 已入账，当次新签 SL-2002",
              s == 200 and b6["status"] == "posted" and b6["new_seal"] == "SL-2002",
              json.dumps(b6, ensure_ascii=False))
        check("E6 仪表 PG-T02 当前封签同为 SL-2002，且快照版本一致",
              b6["current_seal"] == "SL-2002" and b6["snapshot_version"] == b6["order"]["seq"],
              f"cur={b6['current_seal']} ver={b6['snapshot_version']} seq={b6['order']['seq']}")

        print("-- E7 切回普通模式，结果一致")
        api("POST", "/admin/emergency", {"on": False})
        s, b7 = api("GET", "/api/orders/E-WAIT")
        check("E7 普通模式仍查到该单且内容一致",
              s == 200 and b7["status"] == "ok" and b7["new_seal"] == "SL-2002"
              and b7["current_seal"] == "SL-2002", json.dumps(b7, ensure_ascii=False))
        check("E7 两模式快照版本一致（同一份落盘状态）",
              b7["snapshot_version"] == b6["snapshot_version"],
              f"{b7['snapshot_version']} vs {b6['snapshot_version']}")
        s, b7n = api("GET", "/api/orders/E-NOPE")
        check("E7 普通模式未知单仍为 404 not_found",
              s == 404 and b7n["status"] == "not_found", json.dumps(b7n, ensure_ascii=False))

        print("-- E8 应急模式再开：已入账单两签一致、未入账单语义不变")
        api("POST", "/admin/emergency", {"on": True})
        s, b8 = api("GET", "/api/orders/E-DONE")
        check("E8 E-DONE 已入账且新签=当前封签",
              b8["status"] == "posted" and b8["new_seal"] == b8["current_seal"] == "SL-2001")
        s, b8n = api("GET", "/api/orders/E-NEVER")
        check("E8 从不存在的单按未入账处理（非在途）",
              b8n["status"] == "not_posted" and b8n["waiting_sync"] is False)
        api("POST", "/admin/emergency", {"on": False})

        print("-- E9 全程同一 PID（应急模式在原进程内生效）")
        pid_now = api("GET", "/api/health")[1]["pid"]
        check("E9 PID 未变化", pid_now == pid, f"{pid} -> {pid_now}")

        stop_server(p)
    finally:
        stop_server(p)
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n[emergency-test] 通过 {len(passed)} 项，失败 {len(failed)} 项")
    if failed:
        print("失败项:", ", ".join(failed))
        sys.exit(1)


if __name__ == "__main__":
    main()
