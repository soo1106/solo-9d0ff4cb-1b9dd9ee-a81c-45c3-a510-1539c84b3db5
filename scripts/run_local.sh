#!/usr/bin/env bash
# 无 Docker 环境下的本地启动脚本：生成数据 + 起 4 个 uvicorn 进程。
# 用法: scripts/run_local.sh start|stop|status|logs
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
if [ -d "$ROOT/.pylibs" ]; then
  export PYTHONUSERBASE="$ROOT/.pylibs"
  PATH="$ROOT/.pylibs/bin:$PATH"
fi
DATA_DIR="$ROOT/data"
RUN_DIR="$ROOT/.run"
mkdir -p "$RUN_DIR"

start() {
  python3 scripts/generate_data.py --data-dir "$DATA_DIR"
  REGISTRY_DATA_DIR="$DATA_DIR/registry" \
    python3 -m uvicorn app.registry:app --host 127.0.0.1 --port 8000 \
    >"$RUN_DIR/registry.log" 2>&1 &
  echo $! >"$RUN_DIR/registry.pid"

  SHARD_ID=dc-1 SHARD_LOG_PATH="$DATA_DIR/logs/dc-1.log.jsonl" \
    BLOOM_DIR="$DATA_DIR/bloom" BLOOM_BUILD_DELAY="${BLOOM_BUILD_DELAY:-8}" \
    python3 -m uvicorn app.shard:app --host 127.0.0.1 --port 8010 \
    >"$RUN_DIR/shard-dc1.log" 2>&1 &
  echo $! >"$RUN_DIR/shard-dc1.pid"

  SHARD_ID=dc-2 SHARD_LOG_PATH="$DATA_DIR/logs/dc-2.log.jsonl" \
    BLOOM_DIR="$DATA_DIR/bloom" BLOOM_BUILD_DELAY="${BLOOM_BUILD_DELAY:-8}" \
    python3 -m uvicorn app.shard:app --host 127.0.0.1 --port 8011 \
    >"$RUN_DIR/shard-dc2.log" 2>&1 &
  echo $! >"$RUN_DIR/shard-dc2.pid"

  REGISTRY_URL=http://127.0.0.1:8000 \
    SHARD_URLS=http://127.0.0.1:8010,http://127.0.0.1:8011 \
    SHARD_IDS=dc-1,dc-2 COORDINATOR_TIMEOUT=20 \
    python3 -m uvicorn app.coordinator:app --host 127.0.0.1 --port 8020 \
    >"$RUN_DIR/coordinator.log" 2>&1 &
  echo $! >"$RUN_DIR/coordinator.pid"

  for i in $(seq 1 30); do
    if curl -sf http://127.0.0.1:8020/health >/dev/null; then
      echo "全部服务已就绪:"
      curl -s http://127.0.0.1:8020/health | python3 -m json.tool
      return 0
    fi
    sleep 1
  done
  echo "启动超时，请查看 $RUN_DIR/*.log" >&2
  stop || true
  return 1
}

stop() {
  for name in coordinator shard-dc2 shard-dc1 registry; do
    pidfile="$RUN_DIR/$name.pid"
    if [ -f "$pidfile" ]; then
      kill "$(cat "$pidfile")" 2>/dev/null || true
      rm -f "$pidfile"
    fi
  done
  echo "已停止本地服务"
}

status() {
  for port in 8000 8010 8011 8020; do
    if curl -sf "http://127.0.0.1:$port/health" >/dev/null; then
      echo "port $port: UP"
    else
      echo "port $port: DOWN"
    fi
  done
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  logs) tail -f "$RUN_DIR"/*.log ;;
  *) echo "用法: $0 start|stop|status|logs" >&2; exit 2 ;;
esac
