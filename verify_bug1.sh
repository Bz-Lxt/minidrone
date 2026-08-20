#!/usr/bin/env bash
set -uo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$ROOT/docker-compose.yml}"
# 并发脚本互不抢同一 compose 项目；不要写死 --platform，跟宿主 arch 走。
PROJECT="gogo-verify-1-$$"
BASE="http://127.0.0.1:18135"

cleanup() {
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

# 段1 用仓库自带 compose 起服务。构建/启动失败必须 exit 2，不能当成 bug 复现。
# 镜像是官方多架构 golang，禁止 --platform linux/amd64 或 linux/arm64。
if ! docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d --wait; then
  echo "[EXPECT] docker compose up succeeded"
  echo "[ACTUAL] compose up failed"
  exit 2
fi

command -v curl >/dev/null 2>&1 || {
  echo "[EXPECT] curl available on host"
  echo "[ACTUAL] curl missing"
  exit 2
}

# 等待健康探针就绪。
ready=0
for _ in $(seq 1 60); do
  if curl -sf "$BASE/health" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.5
done
if [[ "$ready" -ne 1 ]]; then
  echo "[EXPECT] /health reachable"
  echo "[ACTUAL] /health not reachable"
  exit 2
fi

# 段2 走容器对外入口复现：注册流水线，连续触发 3 次构建。
pipeline_yaml='name: repro
stages:
  - name: s
    steps:
      - name: x
        image: alpine
        commands: ["true"]
'

reg=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/pipelines" \
  --data-binary "$pipeline_yaml" || true)
if [[ "$reg" != "201" ]]; then
  echo "[EXPECT] POST /api/pipelines returns 201"
  echo "[ACTUAL] HTTP $reg"
  exit 2
fi

for i in 1 2 3; do
  rc=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/pipelines/repro/run" || true)
  if [[ "$rc" != "202" ]]; then
    echo "[EXPECT] POST /api/pipelines/repro/run returns 202"
    echo "[ACTUAL] HTTP $rc (attempt $i)"
    exit 2
  fi
done

# 段3 对外部可观测量断言：构建列表里 number 字段必须唯一递增。
body=$(curl -s "$BASE/api/builds" || true)
nums=$(printf '%s' "$body" | grep -oE '"number"[[:space:]]*:[[:space:]]*[0-9]+' | grep -oE '[0-9]+$' | sort -n | uniq)
distinct=$(printf '%s\n' "$nums" | grep -c .)

echo "[EXPECT] 3 builds with distinct numbers (1,2,3)"
echo "[ACTUAL] distinct=$distinct values=$(printf '%s,' $nums)"

# 复现到 bug（编号重复） -> exit 1
# 未复现（编号唯一递增，已修复或 main 干净） -> exit 0
# 环境失败（没拉到构建） -> exit 2
if [[ "$distinct" -eq 3 ]]; then
  exit 0
fi
if [[ "$distinct" -ge 1 ]]; then
  exit 1
fi
exit 2
