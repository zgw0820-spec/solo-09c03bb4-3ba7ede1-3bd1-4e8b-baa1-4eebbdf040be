"""换签存储引擎：WAL（预写日志）+ 内存状态。

wal.log 由一串帧组成，每帧格式：
    [4 字节小端 payload 长度][4 字节 crc32(payload)][payload(JSON)]

启动恢复时逐帧校验，遇到半写/校验失败的尾记录即截断丢弃，
已落盘的完整换签记录全部重放回来（包括回执没来得及送到的）。

只有真正改变状态的“换签成功”才写 WAL 并 fsync；
幂等重放、冲突退回、缺号保留均不产生新的 WAL 同步。

应急查单（班长查单）
--------------------
- sync_gate：WAL 同步门闩。置为暂停后，换签线程在 write 之后、fsync 之前
  阻塞；未 fsync 的记录不 apply、不进内存，等价于“换签尚未入账”。
- emergency_mode：应急模式开关。开启后查单/状态查询不再争抢全局写锁，
  改为读取最近一次已落盘状态发布的不可变快照（snapshot），
  因此正在等同步放行的查单与新开的查单都能立刻返回，无需重发。
- 快照与已 fsync 的 WAL 严格一致：每 apply 一条已落盘记录才发布一次快照。
"""
from __future__ import annotations

import contextlib
import json
import os
import struct
import threading
import time
import zlib
from pathlib import Path

FRAME_HEADER = struct.Struct("<II")  # (payload_len, crc32)
MAX_PAYLOAD = 1_000_000
# 普通模式下等全局锁时，每隔该间隔看一眼应急模式是否开启，
# 以便“正在等待的查单”在应急开关打开后立刻转只读快照返回。
LOCK_POLL_SECONDS = 0.05


class _EmergencyBypass(Exception):
    """等全局锁期间应急模式被打开：放弃抢锁，转只读快照路径。"""


class Store:
    def __init__(self, data_dir: str, preset_path: str):
        self.lock = threading.Lock()
        self.data_dir = Path(data_dir)
        self.wal_path = self.data_dir / "wal.log"
        # 内存状态（全部由 WAL 重放/新写入推导）
        self.instruments: dict[str, dict] = {}  # 仪表号 -> {"seal","model"}
        self.seal_index: dict[str, str] = {}    # 当前绑定封签 -> 仪表号
        self.pool: dict[str, str] = {}          # 预印封签 -> "unused" | "used"
        self.orders: dict[str, dict] = {}       # 换签单号 -> 换签记录（不可变历史）
        self.voided: dict[str, dict] = {}       # 已作废旧签 -> {"by_order","new_seal","ts"}
        # 统计
        self.wal_records = 0                    # WAL 中有效记录总数（含重放）
        self.sync_count = 0                     # 本进程实际 fsync 次数
        self.recovery = {"applied": 0, "discarded_bytes": 0, "torn": False, "seeded": False}
        # WAL 同步门闩：默认放行；clear() 后换签在 fsync 前阻塞，set() 放行
        self.sync_gate = threading.Event()
        self.sync_gate.set()
        self.ctrl_lock = threading.Lock()  # 仅保护下面的控制标志，与业务全局锁独立
        self.sync_paused = False                # 门闩暂停标志（ctrl_lock 保护）
        self.in_flight: dict[str, dict] = {}    # 已 write 未 fsync 的换签（受 lock 保护）
        # 应急查单开关 + 最近一次已落盘状态的不可变快照
        self.emergency_mode = False
        self.snapshot: dict = self._empty_snapshot()
        # 应急查单统计
        self.emergency_queries = 0
        self._open(preset_path)

    @staticmethod
    def _empty_snapshot() -> dict:
        return {"version": 0, "instruments": {}, "orders": {}, "seal_index": {},
                "pool": {}, "voided": {}, "wal_records": 0}

    # ---------------- 持久化 ----------------

    def _open(self, preset_path: str) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if self.wal_path.exists() and self.wal_path.stat().st_size > 0:
            self._replay()
            self._wal = open(self.wal_path, "ab", buffering=0)
        else:
            self._wal = open(self.wal_path, "wb", buffering=0)
            self._seed(preset_path)

    def _replay(self) -> None:
        """重放完整帧；第一个坏帧处截断，丢弃半写尾记录。"""
        size = self.wal_path.stat().st_size
        good_end = 0
        torn = False
        with open(self.wal_path, "rb") as f:
            while True:
                header = f.read(FRAME_HEADER.size)
                if len(header) == 0:
                    break  # 正好读到帧边界，干净结束
                if len(header) < FRAME_HEADER.size:
                    torn = True
                    break
                length, crc = FRAME_HEADER.unpack(header)
                if not (0 < length <= MAX_PAYLOAD):
                    torn = True
                    break
                payload = f.read(length)
                if len(payload) < length or (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                    torn = True
                    break
                self.wal_records += 1
                self._apply(json.loads(payload.decode("utf-8")))
                self.recovery["applied"] += 1
                good_end = f.tell()
        if torn and good_end < size:
            with open(self.wal_path, "r+b") as f:
                f.truncate(good_end)
            self.recovery["torn"] = True
            self.recovery["discarded_bytes"] = size - good_end

    def _seed(self, preset_path: str) -> None:
        preset = json.loads(Path(preset_path).read_text(encoding="utf-8"))
        for inst in preset["instruments"]:
            self._apply(self._append({"type": "instrument", "code": inst["code"],
                                      "seal": inst["seal"], "model": inst.get("model", "")}))
        for seal in preset["pool"]:
            self._apply(self._append({"type": "pool_seal", "seal": seal}))
        self.recovery["seeded"] = True

    @staticmethod
    def _encode(rec: dict) -> bytes:
        payload = json.dumps(rec, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return FRAME_HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload

    def _append(self, rec: dict) -> dict:
        """写 WAL 并 fsync，落盘成功后才算数。调用方须持锁。

        WAL 同步被暂停时（sync_gate 未放行），本线程阻塞在 fsync 之前：
        帧已 write 进文件句柄但既未 fsync 也未 apply，内存/快照都看不到它，
        等价于“换签尚未落盘入账”；门闩放行后立刻 fsync 并返回。
        """
        self.wal_records += 1
        rec = dict(rec)
        rec["seq"] = self.wal_records
        frame = self._encode(rec)
        # 登记在途换签（应急查单可提示“等待同步、未入账”）；播种记录无单号
        if rec.get("type") == "replace":
            self.in_flight[rec["order_no"]] = {"seq": rec["seq"], "since": time.time()}
        self._wal.write(frame)
        # 门闩：暂停期间一直等，恢复后自动通过，无需客户端重发
        self.sync_gate.wait()
        os.fsync(self._wal.fileno())
        self.sync_count += 1
        self.in_flight.pop(rec.get("order_no", ""), None)
        return rec

    def _publish_snapshot_locked(self) -> None:
        """发布一份与当前内存（=已 fsync 的 WAL）一致的不可变快照。

        调用方须持锁。快照内的容器全部新建，发布后与后续写入互不影响，
        应急查单无需加锁即可安全读取。
        """
        self.snapshot = {
            "version": self.wal_records,
            "instruments": {c: dict(d) for c, d in self.instruments.items()},
            "orders": {k: dict(v) for k, v in self.orders.items()},
            "seal_index": dict(self.seal_index),
            "pool": dict(self.pool),
            "voided": {k: dict(v) for k, v in self.voided.items()},
            "wal_records": self.wal_records,
        }

    def _apply(self, rec: dict) -> None:
        t = rec["type"]
        if t == "instrument":
            self.instruments[rec["code"]] = {"seal": rec["seal"], "model": rec.get("model", "")}
            self.seal_index[rec["seal"]] = rec["code"]
        elif t == "pool_seal":
            self.pool.setdefault(rec["seal"], "unused")
        elif t == "replace":
            inst, old, new = rec["instrument"], rec["old_seal"], rec["new_seal"]
            self.pool[new] = "used"
            self.seal_index.pop(old, None)
            self.seal_index[new] = inst
            if inst in self.instruments:
                self.instruments[inst]["seal"] = new
            self.voided[old] = {"by_order": rec["order_no"], "new_seal": new, "ts": rec["ts"]}
            self.orders[rec["order_no"]] = rec
        self._publish_snapshot_locked()

    # ---------------- 业务操作 ----------------

    def replace(self, order_no: str, old_seal: str, t0: float) -> tuple[int, dict]:
        """换签主流程。返回 (HTTP 状态码, 响应体)。"""
        with self.lock:
            wait_ms = (time.perf_counter() - t0) * 1000
            base = {"order_no": order_no, "old_seal": old_seal, "wait_ms": round(wait_ms, 2)}

            # 1) 单号幂等：原单重试 -> 取回当次新号（哪怕该号后来又换过）
            existing = self.orders.get(order_no)
            if existing is not None:
                if existing["old_seal"] != old_seal:
                    return 409, {**base, "status": "order_mismatch", "wal_synced": 0,
                                 "message": "该换签单已用于另一个封签号，退回",
                                 "existing": {"old_seal": existing["old_seal"],
                                              "new_seal": existing["new_seal"]}}
                return 200, {**base, "status": "ok", "replayed": True, "wal_synced": 0,
                             "instrument": existing["instrument"],
                             "new_seal": existing["new_seal"],
                             "message": "原单重试，取回当次的新号"}

            # 2) 旧签必须还是某台仪表的当前绑定
            inst = self.seal_index.get(old_seal)
            if inst is None:
                v = self.voided.get(old_seal)
                if v is not None:
                    # 另一工位已抢先换过：本单不成功，但能查到换出的号
                    return 409, {**base, "status": "already_replaced", "wal_synced": 0,
                                 "message": "该旧封签已被其他换签单换过",
                                 "replaced_by": v["by_order"], "new_seal": v["new_seal"]}
                return 404, {**base, "status": "unknown_seal", "wal_synced": 0,
                             "message": "旧封签号不在任何仪表的当前绑定上"}

            # 3) 盒里没余号 -> 保留原绑定，不写 WAL，单号不消耗
            new_seal = next((s for s, st in self.pool.items() if st == "unused"), None)
            if new_seal is None:
                return 409, {**base, "status": "no_stock", "wal_synced": 0,
                             "message": "盒里没余号，保留原绑定", "instrument": inst}

            # 4) 作废旧号 + 绑定新号：同一条 WAL 记录，一次落盘，一起生效
            rec = self._append({"type": "replace", "order_no": order_no, "instrument": inst,
                                "old_seal": old_seal, "new_seal": new_seal, "ts": time.time()})
            self._apply(rec)
            return 200, {**base, "status": "ok", "replayed": False, "wal_synced": 1,
                         "instrument": inst, "new_seal": new_seal, "seq": rec["seq"]}

    # ---------------- 查询 ----------------

    @contextlib.contextmanager
    def _read_lock(self):
        """读路径取全局锁；等待期间不断检查应急开关。

        应急模式一旦开启，立刻放弃抢锁转只读快照路径——
        因此“正在等待的查单”无需重发也能在同步放行前返回。
        """
        if not self.lock.acquire(timeout=LOCK_POLL_SECONDS):
            while True:
                if self.emergency_mode:
                    raise _EmergencyBypass
                if self.lock.acquire(timeout=LOCK_POLL_SECONDS):
                    break
        try:
            yield
        finally:
            self.lock.release()

    def get_order(self, order_no: str) -> tuple[int, dict]:
        # 应急模式：完全不碰全局锁，直接读已落盘快照
        if self.emergency_mode:
            return self._get_order_emergency(order_no)
        try:
            with self._read_lock():
                rec = self.orders.get(order_no)
                if rec is None:
                    return 404, {"order_no": order_no, "status": "not_found"}
                # 同一份已落盘状态：当次新签 + 该仪表当前封签
                current_seal = self.instruments.get(rec["instrument"], {}).get("seal")
                return 200, {"status": "ok", "mode": "normal",
                             "snapshot_version": self.wal_records,
                             "order": rec, "new_seal": rec["new_seal"],
                             "instrument": rec["instrument"],
                             "current_seal": current_seal}
        except _EmergencyBypass:
            return self._get_order_emergency(order_no)

    def _get_order_emergency(self, order_no: str) -> tuple[int, dict]:
        """应急查单：只读快照，无锁，永远快速返回。"""
        self.emergency_queries += 1
        snap = self.snapshot  # 一次取引用，整次查询基于同一份不可变快照
        base = {"order_no": order_no, "mode": "emergency",
                "snapshot_version": snap["version"]}
        rec = snap["orders"].get(order_no)
        if rec is not None:
            # 两项以同一份已落盘状态为准：当次新签 + 仪表当前封签
            current_seal = snap["instruments"].get(rec["instrument"], {}).get("seal")
            return 200, {**base, "status": "posted", "posted": True,
                         "order": rec, "new_seal": rec["new_seal"],
                         "instrument": rec["instrument"],
                         "current_seal": current_seal,
                         "message": "应急模式：该单已落盘入账（以已同步 WAL 为准）"}
        # 快照里没有：在途（已 write 未 fsync）或压根没提交，都按“未入账”处理。
        # 不抢业务锁（换签线程可能正持锁等门闩），仅做一次原子成员判断。
        if order_no in self.in_flight:
            return 200, {**base, "status": "not_posted", "posted": False,
                         "waiting_sync": True,
                         "message": "应急模式：换签仍在等待 WAL 同步，尚未入账；同步放行后才有成功回执"}
        return 200, {**base, "status": "not_posted", "posted": False,
                     "waiting_sync": False,
                     "message": "应急模式：已落盘台账中无此单，按未入账处理"}

    def seal_info(self, seal: str) -> tuple[int, dict]:
        if self.emergency_mode:
            return self._seal_info_emergency(seal)
        try:
            with self._read_lock():
                if seal in self.seal_index:
                    return 200, {"seal": seal, "where": "bound",
                                 "instrument": self.seal_index[seal]}
                if seal in self.voided:
                    return 200, {"seal": seal, "where": "voided", "void": self.voided[seal]}
                if seal in self.pool:
                    return 200, {"seal": seal, "where": "pool_unused"}
                return 404, {"seal": seal, "where": "unknown"}
        except _EmergencyBypass:
            return self._seal_info_emergency(seal)

    def _seal_info_emergency(self, seal: str) -> tuple[int, dict]:
        self.emergency_queries += 1
        snap = self.snapshot
        if seal in snap["seal_index"]:
            return 200, {"seal": seal, "where": "bound", "mode": "emergency",
                         "instrument": snap["seal_index"][seal]}
        if seal in snap["voided"]:
            return 200, {"seal": seal, "where": "voided", "mode": "emergency",
                         "void": snap["voided"][seal]}
        if seal in snap["pool"]:
            return 200, {"seal": seal, "where": "pool_unused", "mode": "emergency"}
        return 404, {"seal": seal, "where": "unknown", "mode": "emergency"}

    def stats(self) -> dict:
        if self.emergency_mode:
            return self._stats_emergency()
        try:
            with self._read_lock():
                return self._stats_locked("normal")
        except _EmergencyBypass:
            return self._stats_emergency()

    def _stats_locked(self, mode: str) -> dict:
        return {
            "pid": os.getpid(),
            "mode": mode,
            "emergency_mode": self.emergency_mode,
            "sync_paused": self.sync_paused,
            "in_flight": [dict(v, order_no=k) for k, v in self.in_flight.items()],
            "emergency_queries": self.emergency_queries,
            "instruments": [{"code": c, "seal": d["seal"], "model": d["model"]}
                            for c, d in self.instruments.items()],
            "pool": [{"seal": s, "status": st} for s, st in self.pool.items()],
            "pool_remaining": sum(1 for st in self.pool.values() if st == "unused"),
            "orders": [dict(o) for o in self.orders.values()],
            "wal": {"records": self.wal_records,
                    "sync_count": self.sync_count,
                    "size_bytes": self.wal_path.stat().st_size,
                    "recovery": dict(self.recovery)},
        }

    def _stats_emergency(self) -> dict:
        """应急模式状态查询：基于快照，无锁，同步暂停时也能返回。"""
        self.emergency_queries += 1
        snap = self.snapshot
        # 不抢业务锁（换签线程可能正持锁等门闩）：布尔/引用读取在 CPython 下原子，
        # dict 仅做整体读取不遍历，避免与持锁线程的写入相互干扰。
        paused = self.sync_paused
        in_flight = [dict(v, order_no=k) for k, v in list(self.in_flight.items())]
        sync_count = self.sync_count
        return {
            "pid": os.getpid(),
            "mode": "emergency",
            "emergency_mode": True,
            "sync_paused": paused,
            "in_flight": in_flight,
            "emergency_queries": self.emergency_queries,
            "snapshot_version": snap["version"],
            "instruments": [{"code": c, "seal": d["seal"], "model": d["model"]}
                            for c, d in snap["instruments"].items()],
            "pool": [{"seal": s, "status": st} for s, st in snap["pool"].items()],
            "pool_remaining": sum(1 for st in snap["pool"].values() if st == "unused"),
            "orders": [dict(o) for o in snap["orders"].values()],
            "wal": {"records": snap["wal_records"],
                    "sync_count": sync_count,
                    "size_bytes": self.wal_path.stat().st_size,
                    "recovery": dict(self.recovery)},
        }

    # ---------------- 应急模式 / WAL 同步门闩（管理面） ----------------

    def set_emergency(self, on: bool) -> dict:
        """开关应急查单模式。不经过全局锁：换签线程可能正持锁等同步。"""
        self.emergency_mode = bool(on)
        return {"emergency_mode": self.emergency_mode,
                "sync_paused": self.sync_paused, "pid": os.getpid()}

    def set_sync_paused(self, paused: bool) -> dict:
        """暂停/恢复 WAL 同步。不经过业务全局锁，保证同步停住时仍可操作。"""
        with self.ctrl_lock:
            self.sync_paused = bool(paused)
        if paused:
            self.sync_gate.clear()
        else:
            self.sync_gate.set()  # 放行后，阻塞中的换签线程继续 fsync → apply → 回执
        return {"sync_paused": self.sync_paused,
                "emergency_mode": self.emergency_mode, "pid": os.getpid()}

    def control_state(self) -> dict:
        return {"emergency_mode": self.emergency_mode,
                "sync_paused": self.sync_paused,
                "in_flight": [dict(v, order_no=k)
                              for k, v in list(self.in_flight.items())],
                "emergency_queries": self.emergency_queries,
                "pid": os.getpid()}

    # ---------------- 故障演练 ----------------

    def hard_crash(self) -> None:
        """已落盘后立刻崩溃：回执永远送不到客户端。"""
        os._exit(1)

    def torn_exit(self) -> None:
        """模拟半写退出：写半条帧并 fsync 后崩溃，留给恢复流程截断。"""
        ghost = {"type": "replace", "order_no": "GHOST-NEVER-COMMITTED",
                 "instrument": "PG-XXX", "old_seal": "SL-9999",
                 "new_seal": "SL-9998", "ts": time.time()}
        frame = self._encode(ghost)
        half = frame[:FRAME_HEADER.size + len(frame) // 3]  # 头完整、payload 只写了一半
        with self.lock:
            self._wal.write(half)
            self.sync_gate.wait()  # 同步暂停期间连故障演练也不越过门闩
            os.fsync(self._wal.fileno())
        os._exit(1)
