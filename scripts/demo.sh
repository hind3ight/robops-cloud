#!/usr/bin/env bash
# RoboOps Cloud 一键演示（替代原方案的 `make demo`）
# 用途：起依赖 -> 跑模拟器 -> 提示大屏地址。组件未实现时给出明确提示。
set -euo pipefail

cd "$(dirname "$0")/.."
ROOT="$PWD"

echo "==> RoboOps Cloud demo"
echo "    工作目录: $ROOT"

# 0. 前置检查
command -v docker >/dev/null 2>&1 || { echo "[ERROR] 未找到 docker，请先安装 Docker Desktop 并启动 daemon。"; exit 1; }
command -v go    >/dev/null 2>&1 || { echo "[ERROR] 未找到 go，请先安装 Go 1.22+。"; exit 1; }

COMPOSE_FILE=""
for f in deploy/docker-compose.yml docker-compose.yml; do
  [ -f "$f" ] && COMPOSE_FILE="$f" && break
done

if [ -z "$COMPOSE_FILE" ]; then
  echo "[提示] 尚未找到 docker-compose.yml（第 1 周交付物）。"
  echo "       请先按 docs/plan.md 第 5 节创建 deploy/docker-compose.yml："
  echo "       需要 EMQX / PostgreSQL / Redis / VictoriaMetrics / MinIO 五个服务。"
  exit 1
fi

# 1. 起依赖
echo "==> 启动依赖: docker compose -f $COMPOSE_FILE up -d"
docker compose -f "$COMPOSE_FILE" up -d

# 2. 跑模拟器
if [ -d cmd/sim ]; then
  echo "==> 启动 50 台虚拟机器人: go run ./cmd/sim --n=50"
  go run ./cmd/sim --n=50 &
  SIM_PID=$!
  echo "    模拟器 PID: $SIM_PID（Ctrl+C 退出）"
else
  echo "[提示] cmd/sim 尚未实现（P0-1，第 1 周）。"
  echo "       实现后本脚本会自动运行: go run ./cmd/sim --n=50"
  echo "       验收标准见 docs/plan.md 第 3 节 P0-1。"
fi

# 3. 提示
echo ""
echo "==> 完成。打开大屏: http://localhost:3000"
echo "    停止服务: bash scripts/down.sh"
echo "    故障注入与告警闭环: 第 3 周实现（P0-5）"
