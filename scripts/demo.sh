#!/usr/bin/env bash
# 可复现演示：起夹具 -> 发布 -> 观察 inst-d 启动卡住 -> 暂停/继续 -> 解除故障 -> 回退
# 用法: bash scripts/demo.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PORT="${PORT:-4811}"
URL="http://127.0.0.1:$PORT"
STATE="$(mktemp -d)/demo-state"
CLI="node --import tsx src/cli/relctl.ts"

$CLI fixture --topology topologies/topology.json --port "$PORT" > /tmp/relctl-demo-fixture.log 2>&1 &
FIXTURE_PID=$!
trap 'kill "$FIXTURE_PID" 2>/dev/null || true' EXIT
sleep 1.5

echo "== 初始查询（响应带实际处理实例与生效版本） =="
$CLI query --fixture "$URL" --entry entry-orders

echo "== 发起发布：a/b/c/d -> v2，并行上限 2（inst-d 预置了启动卡住故障） =="
$CLI deploy --fixture "$URL" --targets inst-a,inst-b,inst-c,inst-d \
  --version v2 --parallel 2 --state-dir "$STATE" --no-wait
$CLI worker --state-dir "$STATE" > /tmp/relctl-demo-worker1.log 2>&1 &
WORKER_PID=$!

echo "== 等待其他三台完成、inst-d 卡住 =="
sleep 6
$CLI status --state-dir "$STATE"

echo "== 暂停：不再发起新停服；随后继续 =="
$CLI pause --state-dir "$STATE"
sleep 1
$CLI resume --state-dir "$STATE"

echo "== 解除 inst-d 的启动卡住故障，发布收敛 =="
$CLI fault --fixture "$URL" --instance inst-d --clear
wait "$WORKER_PID" || true
$CLI status --state-dir "$STATE" | head -3

echo "== 回退到各自发布前版本（回退也受并行上限与入口最低可用数约束） =="
$CLI rollback --state-dir "$STATE" > /tmp/relctl-demo-rollback.log 2>&1 || true
grep '阶段=' /tmp/relctl-demo-rollback.log | head -1
$CLI instances --fixture "$URL"

echo "DEMO_OK（状态目录: $STATE）"
