#!/usr/bin/env bash
# 一条命令验证“发布中途回退卡住 / 实例以新版重新接流”的修复：
#   1) 实例启动卡住、尚未就绪时，`rollback --no-wait` 仍能受理；
#   2) 尚未开始切换的目标直接取消；
#   3) 已摘流但还没恢复的实例沿用当前重启进度，第一次接流就用各自发布前版本；
#   4) 已用新版接流的实例按各自原版回退，重新摘流遵守本次发布的并行上限
#      与所属各入口的最低可用数（采样断言）；
#   5) 受理后 worker 退出，新 worker 依据同一份持久化状态接手并完成回退
#      （含真实 CLI 子进程：rollback --no-wait → SIGTERM worker → worker 接手）。
#
# 输出 node:test spec 可读报告；整条命令（含类型检查）要求在 80 秒内完成。
# 用法: bash scripts/verify-midrollback.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

START_TS="$(date +%s)"

echo "======================================================================"
echo " 中途回退修复验证：卡住 × 就绪/回退相遇 × worker 退出与接手"
echo " 仓库: $ROOT"
echo "======================================================================"

echo
echo "== [1/2] 严格 TypeScript 类型检查（含 noUnusedLocals） =="
npx tsc -p tsconfig.json --noEmit
echo "类型检查通过。"

echo
echo "== [2/2] 运行中途回退场景测试（spec 报告，测试进程上限 70s） =="
timeout 70 node --import tsx --test --test-reporter=spec test/rollback-midflight.test.ts

ELAPSED=$(( $(date +%s) - START_TS ))
echo
if (( ELAPSED > 80 )); then
  echo "VERIFY_MIDROLLBACK_FAIL 总用时 ${ELAPSED}s 超过 80s 上限"
  exit 1
fi
echo "VERIFY_MIDROLLBACK_OK 全部验证通过，总用时 ${ELAPSED}s（80s 上限）"
