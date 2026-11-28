#!/usr/bin/env bash
# Start the GDELT realtime pipeline from this directory.
#
# What this script does:
#   1. docker compose up -d kafka mongo   Kafka on localhost:9092, MongoDB on localhost:27017
#   2. python -m venv .venv && pip        installs gdelt and kafka-python for the producer
#   3. python producer.py                 background; log at logs/producer.log
#   4. docker compose up --build spark    Spark in Docker; Ctrl-C stops Spark and the producer
#
# Cleanup (containers, volumes, local state/logs/checkpoints):
#   ./run.sh cleanup
#
# Requirements: Docker and Python 3.9+.
#
# Run the same steps by hand:
#   docker compose up -d kafka mongo
#   python3 -m venv .venv
#   .venv/bin/pip install -r requirements.txt
#   .venv/bin/python producer.py
#   docker compose up --build spark
#
# After events land:
#   mongosh --eval 'db.getSiblingDB("gdelt").events.countDocuments()'

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT}"

PRODUCER_PID=""

cleanup_pipeline() {
  echo "Stopping producer processes..."
  pkill -f "${ROOT}/.venv/bin/python producer.py" >/dev/null 2>&1 || true
  if [[ -n "${PRODUCER_PID}" ]]; then
    kill "${PRODUCER_PID}" >/dev/null 2>&1 || true
    wait "${PRODUCER_PID}" >/dev/null 2>&1 || true
  fi

  echo "Stopping Docker services and removing volumes..."
  docker compose down --volumes --remove-orphans

  echo "Removing local runtime files..."
  rm -rf "${ROOT}/state" "${ROOT}/logs" "${ROOT}/checkpoints" "${ROOT}/spark-warehouse" "${ROOT}/metastore_db"
  rm -f "${ROOT}/derby.log"

  echo "Cleanup complete."
}

if [[ "${1:-}" == "cleanup" ]]; then
  if ! command -v docker >/dev/null 2>&1; then
    echo "Docker is required for cleanup."
    exit 1
  fi
  cleanup_pipeline
  exit 0
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "Docker is required to run Kafka, MongoDB, and Spark."
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required."
  exit 1
fi

echo "Starting Kafka and MongoDB..."
docker compose up -d kafka mongo

echo "Waiting until Kafka and MongoDB accept connections..."
ready=0
for _ in $(seq 1 60); do
  kafka_ok=0
  mongo_ok=0
  # The Kafka image does not put /opt/kafka/bin on PATH for docker exec.
  if docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092 >/dev/null 2>&1; then
    kafka_ok=1
  fi
  if docker compose exec -T mongo mongosh --quiet --eval "db.runCommand({ ping: 1 }).ok" 2>/dev/null | grep -q 1; then
    mongo_ok=1
  fi
  if [[ "${kafka_ok}" -eq 1 && "${mongo_ok}" -eq 1 ]]; then
    ready=1
    break
  fi
  sleep 2
done

if [[ "${ready}" -ne 1 ]]; then
  echo "Kafka or MongoDB did not become ready. Check: docker compose logs"
  exit 1
fi

if [[ ! -d .venv ]]; then
  python3 -m venv .venv
fi

echo "Installing Python dependencies..."
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt

mkdir -p logs
export PYTHONUNBUFFERED=1

on_exit() {
  if [[ -n "${PRODUCER_PID}" ]]; then
    kill "${PRODUCER_PID}" >/dev/null 2>&1 || true
    wait "${PRODUCER_PID}" >/dev/null 2>&1 || true
  fi
  docker compose stop spark >/dev/null 2>&1 || true
}
trap on_exit EXIT INT TERM

echo "Creating Kafka topic gdelt.events if it is missing..."
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic gdelt.events \
  --partitions 1 \
  --replication-factor 1

echo "Starting producer (logs/producer.log)..."
.venv/bin/python producer.py > logs/producer.log 2>&1 &
PRODUCER_PID=$!

sleep 2
if ! kill -0 "${PRODUCER_PID}" >/dev/null 2>&1; then
  echo "Producer exited immediately. See logs/producer.log"
  exit 1
fi

echo "Starting Spark streaming in Docker. Ctrl-C stops Spark and the producer."
echo "Tail the producer with: tail -f logs/producer.log"
echo "Full cleanup later with: ./run.sh cleanup"
docker compose up --build --force-recreate spark
