#!/usr/bin/env bash
# strace 实测：普通查单在 WAL 同步受阻时卡在哪里
#
# 两个实验：
#   A) 应用门闩暂停 WAL 同步（/admin/sync/pause）
#      —— 换签线程停在门闩 Event 的 futex 上，普通查单停在业务锁的 futex 上
#   B) strace 故障注入让真实 fsync 阻塞 3 秒
#      —— 换签线程停在内核 fsync() 里，普通查单仍停在业务锁的 futex 上
#
# 用法：
#   bash samples/sync-pause/strace_trace.sh
# 依赖：strace（Debian: apt install strace）；Python 依赖见 requirements.txt
# 结果输出到 /tmp/strace-demo-*/，关键片段同时落到本目录 trace-evidence/
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PORT_A=8796
PORT_B=8797
OUT_ROOT="$(mktemp -d -t strace-demo-XXXXXX)"
EVIDENCE="$ROOT/samples/sync-pause/trace-evidence"
mkdir -p "$EVIDENCE"

# 允许通过环境变量指定 strace / 动态库 / PYTHONPATH（本机依赖装在自定义目录时用）
STRACE_BIN="${STRACE_BIN:-strace}"
export PYTHONPATH="${PYTHONPATH:-}"

echo "[strace-demo] 输出目录 $OUT_ROOT"
echo "[strace-demo] strace: $($STRACE_BIN --version | head -1)"

# setsid 新会话启动，进程组完全脱离当前 shell 作业，结束时按组杀
# 位置参数：_ ROOT STRACE_BIN DATA TRACE [额外 strace 参数...] PORT
run_server() {  # $1=port $2=datadir $3=tracefile $4..=extra strace args
  local port="$1" data="$2" trace="$3"; shift 3
  mkdir -p "$data"
  setsid bash -c '
    root="$1"; sb="$2"; data="$3"; trace="$4"; port="${!#}"
    shift 4
    extras=("${@:1:$#-1}")
    cd "$root" || exit 1
    DATA_DIR="$data" PRESET="$root/seed/preset.json" \
      exec "$sb" -f -tt -e trace=futex,fsync,write "${extras[@]}" -o "$trace" \
      python3 -m uvicorn app.main:app --host 127.0.0.1 --port "$port"
  ' _ "$ROOT" "$STRACE_BIN" "$data" "$trace" "$@" "$port" </dev/null >"$data/server.out" 2>&1 &
  echo $!  # 进程组首进程 pid（setsid 后 pgid == pid）
}

stop_group() { kill -- "-$1" 2>/dev/null || true; }

wait_health() {  # $1=port
  for _ in $(seq 1 90); do
    if curl -s --max-time 2 "http://127.0.0.1:$1/api/health" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "服务未启动" >&2; return 1
}

# ---------------- 实验 A：应用门闩暂停 ----------------
echo; echo "=== 实验 A：暂停 WAL 同步（应用门闩）==="
DIR_A="$OUT_ROOT/gate"; TRACE_A="$DIR_A/trace.log"
PGID_A=$(run_server "$PORT_A" "$DIR_A/data" "$TRACE_A")
wait_health "$PORT_A"
B="http://127.0.0.1:$PORT_A"
curl -s -X POST "$B/admin/sync/pause" -H 'Content-Type: application/json' -d '{"paused":true}' >/dev/null
( curl -s -X POST "$B/api/replace" -H 'Content-Type: application/json' \
    -d '{"order_no":"GATE-01","old_seal":"SL-1001"}' >"$DIR_A/replace.out" 2>&1 &)
sleep 1.5
curl -s --max-time 2 "$B/api/orders/GATE-01" >"$DIR_A/normal-query.out" 2>&1 || true
curl -s -X POST "$B/admin/emergency" -H 'Content-Type: application/json' -d '{"on":true}' >/dev/null
curl -s "$B/api/orders/GATE-01" >"$DIR_A/emergency-query.out"
curl -s -X POST "$B/admin/sync/pause" -H 'Content-Type: application/json' -d '{"paused":false}' >/dev/null
sleep 1
stop_group "$PGID_A"
echo "--- 门闩等待 + 恢复后 fsync（换签线程，按 tid 精确提取）---"
RT_A=$(grep -E 'write\(3, ".*replace' "$TRACE_A" | awk '{print $1}' | head -1)
{
  echo "# 实验A（strace 实测，$(date +%F)）：换签线程 tid=$RT_A"
  echo "# write WAL 帧 -> 门闩 Event 的 futex 等待 -> 恢复唤醒后才 fsync"
  awk -v t="$RT_A" '
    $1==t && /write\(3/ && /replace/ {print; cap=1; next}
    cap && $1==t && /FUTEX_WAIT_BITSET_PRIVATE/ && !/CLOCK_REALTIME/ && !gw {print; gw=1; next}
    cap && $1==t && /fsync/ {print}' "$TRACE_A"
} | tee "$EVIDENCE/A-gate-replace-thread.txt"
echo "--- 普通查单线程的锁 futex 轮询（每 50ms ETIMEDOUT）---"
{
  echo "# 实验A：普通查单线程拿不到换签线程持有的业务锁，50ms 轮询超时"
  grep "ETIMEDOUT" "$TRACE_A" | head -6
} | tee "$EVIDENCE/A-gate-query-thread.txt"

# ---------------- 实验 B：strace 注入真实 fsync 阻塞 ----------------
echo; echo "=== 实验 B：strace 注入 fsync 延迟 3 秒 ==="
DIR_B="$OUT_ROOT/inject"; TRACE_B="$DIR_B/trace.log"
PGID_B=$(run_server "$PORT_B" "$DIR_B/data" "$TRACE_B" -e inject=fsync:delay_enter=3000000)
wait_health "$PORT_B"   # 播种期每次 fsync 都被拖 3 秒，启动约需 45s
B="http://127.0.0.1:$PORT_B"
( curl -s -X POST "$B/api/replace" -H 'Content-Type: application/json' \
    -d '{"order_no":"INJ-01","old_seal":"SL-1001"}' >"$DIR_B/replace.out" 2>&1 &)
sleep 0.5
curl -s --max-time 2.5 -w "普通查单 HTTP=%{http_code} 耗时=%{time_total}s\n" \
  "$B/api/orders/INJ-01" >"$DIR_B/normal-query.out" 2>&1 || true
sleep 4
stop_group "$PGID_B"
echo "--- 被注入拖住的 fsync（DELAYED，3 秒，按 tid 配对）---"
FT_B=$(grep 'fsync(3 <unfinished' "$TRACE_B" | tail -1 | awk '{print $1}')
{
  echo "# 实验B（strace 实测，$(date +%F)）：换签线程 tid=$FT_B，真实 fsync 被注入拖 3 秒"
  grep -E "^$FT_B .*fsync" "$TRACE_B"
} | tee "$EVIDENCE/B-inject-fsync.txt"
echo "--- fsync 阻塞窗口内查单线程的锁 futex 轮询 ---"
{
  echo "# 实验B：fsync 阻塞期间查单线程仍在业务锁 futex 上 50ms 轮询超时"
  grep "ETIMEDOUT" "$TRACE_B" | head -6
} | tee "$EVIDENCE/B-inject-query-thread.txt"

echo; echo "[strace-demo] 完整 trace 与响应保存在 $OUT_ROOT，关键片段在 $EVIDENCE"
