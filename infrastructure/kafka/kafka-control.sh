#!/usr/bin/env bash
set -Eeuo pipefail

# Manage the Kafka KRaft broker and Kafka Web UI via Docker Compose.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${KAFKA_COMPOSE_FILE:-${SCRIPT_DIR}/docker-compose.yml}"
CONTAINER_NAME="${KAFKA_CONTAINER_NAME:-marketpulse-kafka}"
UI_CONTAINER_NAME="${KAFKA_UI_CONTAINER_NAME:-marketpulse-kafka-ui}"
HOST_PORT="${KAFKA_PORT:-9092}"
UI_PORT="${KAFKA_UI_PORT:-8081}"
KAFKA_BIN="/opt/kafka/bin"

usage() {
	cat <<'USAGE'
Usage: kafka-control.sh <command> [arguments]

Commands:
	up [--wait|--no-wait]       Start Kafka and Kafka UI (waits for readiness by default)
	down                        Stop and remove containers (keeps data volume)
	restart                     Restart Kafka and Kafka UI
	status                      Show container and broker status
	logs [-f|--follow] [SVC]    Show service logs (kafka or kafka-ui)
	topics                      List topics
	create-topic NAME [OPTIONS] Create a topic (extra options go to kafka-topics.sh)
	describe-topic NAME         Describe a topic
	delete-topic NAME           Delete a topic
	brokers                     Show broker API versions
	produce TOPIC               Produce messages from stdin
	consume TOPIC [OPTIONS]     Consume messages (extra options go to kafka-console-consumer.sh)
	shell                       Open a shell in the Kafka container

Host clients connect to localhost:${KAFKA_PORT:-9092}; containers on the Docker
network connect to kafka:29092; Kafka Web UI runs at http://localhost:${KAFKA_UI_PORT:-8081}.
USAGE
}

require_docker() {
	command -v docker >/dev/null 2>&1 || { echo "Error: docker is required." >&2; exit 1; }
	docker info >/dev/null 2>&1 || { echo "Error: Docker daemon is unavailable." >&2; exit 1; }
	if docker compose version >/dev/null 2>&1; then
		COMPOSE=(docker compose)
	elif command -v docker-compose >/dev/null 2>&1; then
		COMPOSE=(docker-compose)
	else
		echo "Error: Docker Compose is required." >&2
		exit 1
	fi
	[[ -f "$COMPOSE_FILE" ]] || { echo "Error: Compose file not found: $COMPOSE_FILE" >&2; exit 1; }
}

compose() {
	"${COMPOSE[@]}" -f "$COMPOSE_FILE" "$@"
}

container_running() {
	[[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null || true)" == true ]]
}

ensure_up() {
	container_running || { echo "Error: Kafka is not running. Start it with '$0 up'." >&2; exit 1; }
}

wait_for_kafka() {
	local attempt
	for attempt in {1..60}; do
		if docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" \
			--bootstrap-server localhost:9092 >/dev/null 2>&1; then
			echo "Kafka broker ready at localhost:${HOST_PORT} (Docker network: kafka:29092)."
			echo "Kafka Web UI available at http://localhost:${UI_PORT}"
			return 0
		fi
		sleep 2
	done
	echo "Error: Kafka did not become ready. Check logs with '$0 logs'." >&2
	return 1
}

up() {
	local wait=true
	case "${1:-}" in
		""|--wait) ;;
		--no-wait) wait=false ;;
		*) echo "Unknown up option: $1" >&2; usage; exit 2 ;;
	esac

	# Replace standalone non-Compose container if present so Compose can manage both services cleanly.
	if docker container inspect "$CONTAINER_NAME" >/dev/null 2>&1 && \
		[[ -z "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$CONTAINER_NAME" 2>/dev/null || true)" ]]; then
		docker rm -f "$CONTAINER_NAME" >/dev/null
	fi

	compose up -d
	[[ "$wait" == false ]] || wait_for_kafka
}

require_docker
command_name="${1:-help}"
if [[ $# -gt 0 ]]; then shift; fi

case "$command_name" in
	up) up "$@" ;;
	down)
		compose down
		;;
	restart)
		compose restart
		wait_for_kafka
		;;
	status)
		compose ps
		if container_running; then
			docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 2>/dev/null | head -n 1 || true
		fi
		;;
	logs) compose logs "$@" ;;
	topics) ensure_up; docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server localhost:9092 --list ;;
	create-topic)
		[[ $# -ge 1 ]] || { echo "Usage: $0 create-topic NAME [OPTIONS]" >&2; exit 2; }
		topic=$1; shift; ensure_up
		docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server localhost:9092 --create --topic "$topic" "$@"
		;;
	describe-topic)
		[[ $# -eq 1 ]] || { echo "Usage: $0 describe-topic NAME" >&2; exit 2; }
		ensure_up; docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server localhost:9092 --describe --topic "$1"
		;;
	delete-topic)
		[[ $# -eq 1 ]] || { echo "Usage: $0 delete-topic NAME" >&2; exit 2; }
		ensure_up; docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server localhost:9092 --delete --topic "$1"
		;;
	brokers) ensure_up; docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 ;;
	produce)
		[[ $# -eq 1 ]] || { echo "Usage: $0 produce TOPIC (messages are read from stdin)" >&2; exit 2; }
		ensure_up; docker exec -i "$CONTAINER_NAME" "$KAFKA_BIN/kafka-console-producer.sh" --bootstrap-server localhost:9092 --topic "$1"
		;;
	consume)
		[[ $# -ge 1 ]] || { echo "Usage: $0 consume TOPIC [OPTIONS]" >&2; exit 2; }
		topic=$1; shift; ensure_up
		docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-console-consumer.sh" --bootstrap-server localhost:9092 --topic "$topic" --from-beginning "$@"
		;;
	shell) ensure_up; docker exec -it "$CONTAINER_NAME" /bin/bash ;;
	help|-h|--help) usage ;;
	*) echo "Unknown command: $command_name" >&2; usage >&2; exit 2 ;;
esac
