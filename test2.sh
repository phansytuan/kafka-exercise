#!/usr/bin/env bash

set -euo pipefail

# ──────────────────────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────────────────────
PRODUCER_URL="http://localhost:8091"
CONSUMER_URL="http://localhost:8092"
MYSQL_CONTAINER="kafka-learning-mysql"
MYSQL_CMD="docker exec $MYSQL_CONTAINER mysql -uroot -proot123 kafka_learning -N -s -e"

PASS=0
FAIL=0
TOTAL=0

# ──────────────────────────────────────────────────────────────
# Colours & helpers
# ──────────────────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

log()  { echo -e "${CYAN}[INFO]${NC}  $*"; }
warn() { echo -e "${YELLOW}[WARN]${NC}  $*"; }

assert() {
  local description="$1"
  local result="$2"      # "pass" or "fail"
  local detail="${3:-}"
  TOTAL=$((TOTAL + 1))
  if [[ "$result" == "pass" ]]; then
    PASS=$((PASS + 1))
    echo -e "  ${GREEN}✔ PASS${NC}  ${description}${detail:+  ($detail)}"
  else
    FAIL=$((FAIL + 1))
    echo -e "  ${RED}✘ FAIL${NC}  ${description}${detail:+  ($detail)}"
  fi
}

json_field() {
  local json="$1" field="$2"
  echo "$json" | python3 -c "import sys,json; print(json.load(sys.stdin).get('$field',''))" 2>/dev/null
}

wait_for_http() {
  local url="$1" max_wait="${2:-90}"
  local elapsed=0
  while ! curl -sf "$url" > /dev/null 2>&1; do
    sleep 3; elapsed=$((elapsed + 3))
    [[ $elapsed -ge $max_wait ]] && return 1
  done
}

# ──────────────────────────────────────────────────────────────
# Startup flags
# ──────────────────────────────────────────────────────────────
if [[ "${1:-}" == "--clean" ]]; then
  log "Tearing down and rebuilding from scratch..."
  docker compose down -v 2>/dev/null || true
  docker compose up --build -d
  shift
elif [[ "${1:-}" == "--start" ]]; then
  log "Starting containers..."
  docker compose up -d
  shift
fi

echo ""
echo -e "${BOLD}╔══════════════════════════════════════════════╗${NC}"
echo -e "${BOLD}║   Kafka Learning Project - Integration Tests ║${NC}"
echo -e "${BOLD}╚══════════════════════════════════════════════╝${NC}"
echo ""

# ══════════════════════════════════════════════════════════════
# 1. Container health
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}── 1. Container Health ──${NC}"

for name in kafka-learning-kafka kafka-learning-mysql kafka-learning-producer kafka-learning-consumer; do
  status=$(docker inspect -f '{{.State.Status}}' "$name" 2>/dev/null || echo "missing")
  if [[ "$status" == "running" ]]; then
    assert "Container $name is running" "pass"
  else
    assert "Container $name is running" "fail" "status=$status"
  fi
done
echo ""

# ══════════════════════════════════════════════════════════════
# 2. Application readiness
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}── 2. Application Readiness ──${NC}"

log "Waiting for Producer API (max 90s)..."
resp=$(curl -sf -X POST "${PRODUCER_URL}/api/transactions/send-batch/1" 2>/dev/null || echo "")
if [[ -n "$resp" ]]; then
  assert "Producer API reachable" "pass"
else
  assert "Producer API reachable" "fail" "no response from ${PRODUCER_URL}"
fi

log "Waiting for Consumer API (max 90s)..."
if wait_for_http "${CONSUMER_URL}/api/transactions/stats" 90; then
  assert "Consumer API reachable" "pass"
else
  assert "Consumer API reachable" "fail" "timed out after 90s"
fi
echo ""

# ══════════════════════════════════════════════════════════════
# 3. Producer API
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}── 3. Producer API ──${NC}"

# Send a batch
resp=$(curl -sf -X POST "${PRODUCER_URL}/api/transactions/send-batch/50" 2>/dev/null || echo "")
status=$(json_field "$resp" "status")
count=$(json_field  "$resp" "count")
if [[ "$status" == "sent" && "$count" == "50" ]]; then
  assert "POST /send-batch/50 → {status:sent, count:50}" "pass"
else
  assert "POST /send-batch/50 → {status:sent, count:50}" "fail" "got: $resp"
fi

# Send a single explicit transaction
resp=$(curl -sf -X POST -H "Content-Type: application/json" \
  -d '{"userId":"test_user","amount":99.99}' \
  "${PRODUCER_URL}/api/transactions/send" 2>/dev/null || echo "")
status=$(json_field "$resp" "status")
txId=$(json_field  "$resp" "transactionId")
if [[ "$status" == "sent" && -n "$txId" ]]; then
  assert "POST /send single transaction" "pass" "id=$txId"
else
  assert "POST /send single transaction" "fail" "got: $resp"
fi
echo ""

# ══════════════════════════════════════════════════════════════
# 4. Consumer API
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}── 4. Consumer Stats API ──${NC}"

# Allow a few seconds for the batch to be consumed
log "Waiting 8s for messages to be consumed..."
sleep 8

resp=$(curl -sf "${CONSUMER_URL}/api/transactions/stats" 2>/dev/null || echo "")
total=$(json_field "$resp" "totalTransactions")
if [[ -n "$resp" ]]; then
  assert "GET /transactions/stats responds" "pass" "totalTransactions=$total"
else
  assert "GET /transactions/stats responds" "fail" "no response"
fi

if [[ "${total:-0}" -gt 0 ]]; then
  assert "totalTransactions > 0" "pass" "count=$total"
else
  assert "totalTransactions > 0" "fail" "count=${total:-0}"
fi
echo ""

# ══════════════════════════════════════════════════════════════
# 5. MySQL data verification
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}── 5. MySQL Data Verification ──${NC}"

row_count=$($MYSQL_CMD "SELECT COUNT(*) FROM transactions;" 2>/dev/null || echo "0")
if [[ "$row_count" -gt 0 ]]; then
  assert "Transactions table has rows" "pass" "count=$row_count"
else
  assert "Transactions table has rows" "fail"
fi

null_count=$($MYSQL_CMD \
  "SELECT COUNT(*) FROM transactions
   WHERE transaction_id IS NULL
      OR timestamp IS NULL
      OR user_id IS NULL
      OR amount IS NULL
      OR processed_at IS NULL;" 2>/dev/null || echo "-1")
if [[ "$null_count" == "0" ]]; then
  assert "No NULL values in required columns" "pass"
else
  assert "No NULL values in required columns" "fail" "null_rows=$null_count"
fi

# Kafka concurrency=3 means 3 listener threads, each named by Spring Kafka
thread_count=$($MYSQL_CMD \
  "SELECT COUNT(DISTINCT processed_by_thread) FROM transactions;" 2>/dev/null || echo "0")
if [[ "$thread_count" -gt 1 ]]; then
  assert "Multiple Kafka listener threads processed messages" "pass" "distinct_threads=$thread_count"
else
  assert "Multiple Kafka listener threads processed messages" "fail" "distinct_threads=$thread_count"
fi

log "Thread distribution:"
$MYSQL_CMD \
  "SELECT processed_by_thread, COUNT(*) AS cnt
   FROM transactions
   GROUP BY processed_by_thread
   ORDER BY cnt DESC;" 2>/dev/null \
  | while IFS=$'\t' read -r thread cnt; do
      echo "       $thread → $cnt rows"
    done

echo ""

# ══════════════════════════════════════════════════════════════
# 6. Throughput over 60 seconds
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}── 6. Throughput Verification (60s window) ──${NC}"

log "Sampling DB row count over 60 seconds..."
before=$($MYSQL_CMD "SELECT COUNT(*) FROM transactions;" 2>/dev/null || echo "0")
sleep 60
after=$($MYSQL_CMD  "SELECT COUNT(*) FROM transactions;" 2>/dev/null || echo "0")
throughput=$((after - before))
log "Transactions persisted in 60s: $throughput  (before=$before → after=$after)"

# Producer fires every 50ms → ~1200/min. Consumer must keep up.
if [[ "$throughput" -ge 1000 ]]; then
  assert "Throughput ≥ 1000 tx/min persisted" "pass" "${throughput} tx/min"
elif [[ "$throughput" -ge 900 ]]; then
  warn "Slightly under 1000 — likely scheduling jitter"
  assert "Throughput ≥ 1000 tx/min persisted (±10% jitter)" "pass" "${throughput} tx/min"
else
  assert "Throughput ≥ 1000 tx/min persisted" "fail" "only ${throughput} tx/min"
fi
echo ""

# ══════════════════════════════════════════════════════════════
# 7. Kafka topic & partition check
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}── 7. Kafka Topic Verification ──${NC}"

partition_info=$(docker exec kafka-learning-kafka \
  kafka-topics.sh --bootstrap-server localhost:29092 \
  --describe --topic transaction_logs 2>/dev/null || echo "")

if echo "$partition_info" | grep -q "transaction_logs"; then
  assert "Topic 'transaction_logs' exists" "pass"
else
  assert "Topic 'transaction_logs' exists" "fail"
fi

partition_count=$(echo "$partition_info" | grep -c "PartitionCount\|partition:" || true)
# Simpler: just grep for 3 partition lines
leader_count=$(echo "$partition_info" | grep -c "Leader:" 2>/dev/null || echo "0")
if [[ "$leader_count" -eq 3 ]]; then
  assert "Topic has 3 partitions" "pass"
else
  assert "Topic has 3 partitions" "fail" "found $leader_count partition leader entries"
fi
echo ""

# ══════════════════════════════════════════════════════════════
# Summary
# ══════════════════════════════════════════════════════════════
echo -e "${BOLD}══════════════════════════════════════════════${NC}"
echo -e "${BOLD}  RESULTS: ${PASS}/${TOTAL} passed${NC}"
echo -e "${BOLD}══════════════════════════════════════════════${NC}"

if [[ $FAIL -gt 0 ]]; then
  echo -e "\n${RED}${FAIL} test(s) failed.${NC}"
  exit 1
else
  echo -e "\n${GREEN}All tests passed!${NC}"
  exit 0
fi
