#!/usr/bin/env bash
# RoboOps Cloud 停止依赖（替代原方案的 `make down`）
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE_FILE=""
for f in deploy/docker-compose.yml docker-compose.yml; do
  [ -f "$f" ] && COMPOSE_FILE="$f" && break
done

if [ -z "$COMPOSE_FILE" ]; then
  echo "[提示] 未找到 docker-compose.yml，无需停止。"
  exit 0
fi

echo "==> 停止并移除资源: docker compose -f $COMPOSE_FILE down"
docker compose -f "$COMPOSE_FILE" down
echo "==> 已停止。"
