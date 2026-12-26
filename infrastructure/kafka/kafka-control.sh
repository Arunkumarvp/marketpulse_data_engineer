#!/usr/bin/env bash
set -Eeuo pipefail

# Manage a single-node Kafka KRaft broker in Docker.
CONTAINER_NAME="${KAFKA_CONTAINER_NAME:-marketpulse-kafka}"
IMAGE="${KAFKA_IMAGE:-apache/kafka:3.9.0}"
NETWORK="${KAFKA_NETWORK:-marketpulse-kafka}"
VOLUME="${KAFKA_VOLUME:-marketpulse-kafka-data}"
HOST_PORT="${KAFKA_PORT:-9092}"
CONTROLLER_PORT="${KAFKA_CONTROLLER_PORT:-9093}"
CLUSTER_ID="${KAFKA_CLUSTER_ID:-MkU3OEVBNTcwNTJENDM2Qk}"
KAFKA_BIN="/opt/kafka/bin"

usage() {
	cat <<'USAGE'
Usage: kafka-control.sh <command> [arguments]

Commands:
	up [--wait]                 Create and start Kafka (waits for readiness by default)
	down                        Stop and remove the container (keeps data)
	restart                     Restart the container
	status                      Show container and broker status
	logs [-f|--follow]          Show container logs
	topics                      List topics
	create-topic NAME [OPTIONS] Create a topic (extra options go to kafka-topics.sh)
	describe-topic NAME         Describe a topic
	delete-topic NAME           Delete a topic
	brokers                     Show broker API versions
	produce TOPIC               Produce messages from stdin
	consume TOPIC [OPTIONS]     Consume messages (extra options go to kafka-console-consumer.sh)
	shell                       Open a shell in the Kafka container

Host clients connect to localhost:${KAFKA_PORT:-9092}; containers on the Docker
network connect to kafka:29092. Set KAFKA_PORT, KAFKA_IMAGE, or the KAFKA_* names
to customize the container, network, volume, and ports.
USAGE
}

require_docker() {
	command -v docker >/dev/null 2>&1 || { echo "Error: docker is required." >&2; exit 1; }
	docker info >/dev/null 2>&1 || { echo "Error: Docker daemon is unavailable." >&2; exit 1; }
}

container_exists() { docker container inspect "$CONTAINER_NAME" >/dev/null 2>&1; }
container_running() { [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null || true)" == true ]]; }

ensure_up() {
	container_running || { echo "Error: Kafka is not running. Start it with '$0 up'." >&2; exit 1; }
}

wait_for_kafka() {
	local attempt
	for attempt in {1..60}; do
		if docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" \
			--bootstrap-server localhost:9092 >/dev/null 2>&1; then
			echo "Kafka is ready at localhost:${HOST_PORT} (Docker network: kafka:29092)."
			return 0
		fi
		sleep 2
	done
	echo "Error: Kafka did not become ready. Check logs with '$0 logs'." >&2
	return 1
}

up() {
	local wait=true
	[[ "${1:-}" == "--wait" ]] || [[ -z "${1:-}" ]] || { echo "Unknown up option: $1" >&2; usage; exit 2; }
	if ! container_exists; then
		docker network inspect "$NETWORK" >/dev/null 2>&1 || docker network create "$NETWORK" >/dev/null
		docker volume inspect "$VOLUME" >/dev/null 2>&1 || docker volume create "$VOLUME" >/dev/null
		docker run -d \
			--name "$CONTAINER_NAME" \
			--network "$NETWORK" --network-alias kafka \
			--restart unless-stopped \
			-p "${HOST_PORT}:9092" -p "${CONTROLLER_PORT}:9093" \
			-v "${VOLUME}:/var/lib/kafka/data" \
			-e KAFKA_NODE_ID=1 \
			-e KAFKA_PROCESS_ROLES=broker,controller \
			-e KAFKA_LISTENERS='PLAINTEXT://:9092,INTERNAL://:29092,CONTROLLER://:9093' \
			-e KAFKA_ADVERTISED_LISTENERS='PLAINTEXT://localhost:'"${HOST_PORT}"',INTERNAL://kafka:29092' \
			-e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP='CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT' \
			-e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
			-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
			-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
			-e KAFKA_LOG_DIRS=/var/lib/kafka/data \
			-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
			-e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
			-e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
			-e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
			-e KAFKA_NUM_PARTITIONS=1 \
			-e CLUSTER_ID="$CLUSTER_ID" \
			"$IMAGE" >/dev/null
		echo "Started Kafka container '$CONTAINER_NAME'."
	elif ! container_running; then
		docker start "$CONTAINER_NAME" >/dev/null
		echo "Started Kafka container '$CONTAINER_NAME'."
	else
		echo "Kafka container '$CONTAINER_NAME' is already running."
	fi
	[[ "$wait" == false ]] || wait_for_kafka
}

require_docker
command_name="${1:-help}"
if [[ $# -gt 0 ]]; then shift; fi

case "$command_name" in
	up) up "$@" ;;
	down)
		if container_exists; then docker rm -f "$CONTAINER_NAME" >/dev/null; echo "Kafka stopped; data remains in volume '$VOLUME'."; else echo "Kafka container does not exist."; fi
		;;
	restart)
		if container_exists; then docker restart "$CONTAINER_NAME" >/dev/null; wait_for_kafka; else up; fi
		;;
	status)
		if container_exists; then
			docker ps -a --filter "name=^/${CONTAINER_NAME}$" --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
			if container_running; then docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 2>/dev/null | head -n 1 || true; fi
		else echo "Kafka container '$CONTAINER_NAME' does not exist."; fi
		;;
	logs) ensure_up; docker logs "$@" "$CONTAINER_NAME" ;;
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
