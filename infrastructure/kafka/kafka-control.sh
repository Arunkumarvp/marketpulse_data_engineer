#!/usr/bin/env bash
set -Eeuo pipefail

# Manage the Kafka KRaft broker and Kafka Web UI via Docker Compose.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${KAFKA_COMPOSE_FILE:-${SCRIPT_DIR}/docker-compose.yml}"
CONTAINER_NAME="${KAFKA_CONTAINER_NAME:-marketpulse-kafka}"
UI_CONTAINER_NAME="${KAFKA_UI_CONTAINER_NAME:-marketpulse-kafka-ui}"
HOST_PORT="${KAFKA_PORT:-9092}"
UI_PORT="${KAFKA_UI_PORT:-8081}"
BOOTSTRAP="${KAFKA_INTERNAL_BOOTSTRAP:-localhost:9092}"
KAFKA_BIN="/opt/kafka/bin"

usage() {
	cat <<'USAGE'
Usage: kafka-control.sh <command> [arguments]

Lifecycle & Monitoring:
	up [--wait|--no-wait]            Start Kafka and Kafka UI (waits for readiness by default)
	down [--volumes|-v]              Stop and remove containers (optionally remove volumes)
	restart [--wait|--no-wait]       Restart Kafka and Kafka UI
	status [--full]                  Show container status and endpoints (--full queries broker API)
	health                           Verify Kafka broker and Kafka UI health
	ui [--open]                      Show (or open) the Kafka Web UI URL
	logs [-f|--follow] [SVC...]      Show service logs (kafka or kafka-ui)
	reset [-y|--yes] [--up]          Wipe Kafka data volume (optional --up to restart clean)

Topics & Offsets:
	topics                           List topics
	create-topic NAME [OPTIONS...]   Create a topic (idempotent; forwards flags to kafka-topics.sh)
	create-topics NAME...            Batch-create multiple topics in one container call
	describe-topic NAME              Describe a topic
	alter-topic NAME OPTIONS...      Alter topic settings (e.g., --partitions 3)
	delete-topic NAME                Delete a topic
	topic-config NAME [OPTIONS...]   Describe or --alter dynamic topic configs
	offsets NAME                     Show earliest and latest offsets per partition

Consumer Groups:
	groups                           List consumer groups
	describe-group GROUP             Describe consumer group lag, offsets, and members
	reset-offsets GROUP TOPIC [OPTS] Reset consumer group offsets (defaults to --dry-run)
	delete-group GROUP               Delete an inactive consumer group

Messaging & Debugging:
	brokers                          Show broker API versions
	produce TOPIC [OPTIONS...]       Produce messages from stdin (forwards flags to producer)
	consume TOPIC [OPTIONS...]       Consume messages (defaults to --from-beginning if offset unset)
	peek TOPIC [N] [OPTIONS...]      Non-blocking read of up to N messages (default: 10)
	shell                            Open an interactive bash shell in the Kafka container
	exec CMD [ARGS...]               Run an arbitrary command inside the Kafka container

Endpoints:
	Host bootstrap:   localhost:${KAFKA_PORT:-9092}
	Docker network:   kafka:29092
	Kafka Web UI:     http://localhost:${KAFKA_UI_PORT:-8081}
USAGE
}

die() {
	echo "Error: $*" >&2
	exit 1
}

init_compose() {
	if [[ -n "${COMPOSE_INITIALIZED:-}" ]]; then
		return 0
	fi
	command -v docker >/dev/null 2>&1 || die "docker is required."
	if docker compose version >/dev/null 2>&1; then
		COMPOSE=(docker compose)
	elif command -v docker-compose >/dev/null 2>&1; then
		COMPOSE=(docker-compose)
	else
		die "Docker Compose is required."
	fi
	[[ -f "$COMPOSE_FILE" ]] || die "Compose file not found: $COMPOSE_FILE"
	COMPOSE_INITIALIZED=1
}

compose() {
	init_compose
	"${COMPOSE[@]}" -f "$COMPOSE_FILE" "$@"
}

container_running() {
	[[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null || true)" == true ]]
}

container_health() {
	docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$1" 2>/dev/null || echo "missing"
}

# Fast path: execute directly in container; only inspect state if execution fails.
kafka_exec() {
	local io_mode="$1"
	shift
	local rc=0
	case "$io_mode" in
		tty)   docker exec -it "$CONTAINER_NAME" "$@" || rc=$? ;;
		stdin) docker exec -i "$CONTAINER_NAME" "$@" || rc=$? ;;
		plain) docker exec "$CONTAINER_NAME" "$@" || rc=$? ;;
	esac
	if ((rc != 0)) && ! container_running; then
		echo "Error: Kafka is not running. Start it with '$0 up'." >&2
	fi
	return "$rc"
}

wait_for_kafka() {
	local attempt health
	for attempt in {1..60}; do
		health="$(container_health "$CONTAINER_NAME")"
		if [[ "$health" == "healthy" ]]; then
			echo "Kafka broker ready at localhost:${HOST_PORT} (Docker network: kafka:29092)."
			echo "Kafka Web UI available at http://localhost:${UI_PORT}"
			return 0
		fi
		if [[ "$health" == "none" ]] && docker exec "$CONTAINER_NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" \
			--bootstrap-server "$BOOTSTRAP" >/dev/null 2>&1; then
			echo "Kafka broker ready at localhost:${HOST_PORT} (Docker network: kafka:29092)."
			echo "Kafka Web UI available at http://localhost:${UI_PORT}"
			return 0
		fi
		sleep 1
	done
	die "Kafka did not become ready. Check logs with '$0 logs kafka'."
}

up() {
	local wait=true
	case "${1:-}" in
		""|--wait) ;;
		--no-wait) wait=false ;;
		*) echo "Unknown up option: $1" >&2; usage >&2; exit 2 ;;
	esac

	init_compose
	# Replace standalone non-Compose container if present so Compose can manage both services cleanly.
	if docker container inspect "$CONTAINER_NAME" >/dev/null 2>&1 && \
		[[ -z "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$CONTAINER_NAME" 2>/dev/null || true)" ]]; then
		docker rm -f "$CONTAINER_NAME" >/dev/null
	fi

	compose up -d
	[[ "$wait" == false ]] || wait_for_kafka
}

restart_stack() {
	local wait=true
	case "${1:-}" in
		""|--wait) ;;
		--no-wait) wait=false ;;
		*) echo "Unknown restart option: $1" >&2; usage >&2; exit 2 ;;
	esac
	compose restart
	[[ "$wait" == false ]] || wait_for_kafka
}

cmd_status() {
	compose ps
	echo "Bootstrap: localhost:${HOST_PORT} (Docker network: kafka:29092) | UI: http://localhost:${UI_PORT}"
	if [[ "${1:-}" == "--full" ]] && container_running; then
		kafka_exec plain "$KAFKA_BIN/kafka-broker-api-versions.sh" --bootstrap-server "$BOOTSTRAP" | head -n 1
	fi
}

cmd_health() {
	local kafka_health ui_health
	kafka_health="$(container_health "$CONTAINER_NAME")"
	ui_health="$(container_health "$UI_CONTAINER_NAME")"
	echo "kafka: ${kafka_health} | kafka-ui: ${ui_health}"

	[[ "$kafka_health" == "healthy" ]] || container_running || die "Kafka container is not running."
	if [[ "$kafka_health" != "healthy" ]]; then
		kafka_exec plain "$KAFKA_BIN/kafka-broker-api-versions.sh" --bootstrap-server "$BOOTSTRAP" >/dev/null
	fi

	if command -v curl >/dev/null 2>&1; then
		curl -fsS "http://localhost:${UI_PORT}/actuator/health" >/dev/null || die "Kafka UI health check failed at http://localhost:${UI_PORT}/actuator/health"
	elif [[ "$ui_health" != "healthy" ]]; then
		die "Kafka UI is not healthy (${ui_health})."
	fi
	echo "All Kafka services are healthy."
}

cmd_ui() {
	local url="http://localhost:${UI_PORT}"
	echo "$url"
	if [[ "${1:-}" == "--open" ]]; then
		if command -v xdg-open >/dev/null 2>&1; then
			xdg-open "$url" >/dev/null 2>&1 &
		elif command -v open >/dev/null 2>&1; then
			open "$url" >/dev/null 2>&1 &
		else
			die "No browser opener (xdg-open/open) found."
		fi
	fi
}

cmd_reset() {
	local confirmed=false
	local restart_after=false
	local arg
	for arg in "$@"; do
		case "$arg" in
			-y|--yes|--force) confirmed=true ;;
			--up) restart_after=true ;;
			*) die "Unknown reset option: $arg" ;;
		esac
	done

	if [[ "$confirmed" == false ]]; then
		read -r -p "This will stop Kafka and DELETE all topic data in the volume. Continue? [y/N] " reply
		[[ "$reply" =~ ^[Yy]([Ee][Ss])?$ ]] || { echo "Aborted."; return 0; }
	fi

	compose down -v
	echo "Kafka containers and data volume removed."
	if [[ "$restart_after" == true ]]; then
		up --wait
	fi
}

cmd_create_topic() {
	[[ $# -ge 1 ]] || { echo "Usage: $0 create-topic NAME [OPTIONS...]" >&2; exit 2; }
	local topic="$1"
	shift
	local has_if_not_exists=false arg
	for arg in "$@"; do
		[[ "$arg" == "--if-not-exists" ]] && has_if_not_exists=true
	done
	local extra=()
	[[ "$has_if_not_exists" == true ]] || extra+=(--if-not-exists)
	kafka_exec plain "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --topic "$topic" "${extra[@]}" "$@"
}

cmd_create_topics() {
	[[ $# -ge 1 ]] || { echo "Usage: $0 create-topics NAME..." >&2; exit 2; }
	kafka_exec plain sh -c '
		bin="$1"; bootstrap="$2"; shift 2
		for topic in "$@"; do
			"$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --create --if-not-exists --topic "$topic"
		done
	' _ "$KAFKA_BIN" "$BOOTSTRAP" "$@"
}

cmd_topic_config() {
	[[ $# -ge 1 ]] || { echo "Usage: $0 topic-config NAME [OPTIONS...]" >&2; exit 2; }
	local topic="$1"
	shift
	local has_action=false arg
	for arg in "$@"; do
		case "$arg" in
			--describe|--alter) has_action=true ;;
		esac
	done
	if [[ "$has_action" == true ]]; then
		kafka_exec plain "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$topic" "$@"
	else
		kafka_exec plain "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$topic" --describe "$@"
	fi
}

cmd_offsets() {
	[[ $# -eq 1 ]] || { echo "Usage: $0 offsets TOPIC" >&2; exit 2; }
	local topic="$1"
	kafka_exec plain sh -c '
		bin="$1"; bootstrap="$2"; topic="$3"
		echo "Earliest offsets:"
		"$bin/kafka-get-offsets.sh" --bootstrap-server "$bootstrap" --topic "$topic" --time -2
		echo "Latest offsets:"
		"$bin/kafka-get-offsets.sh" --bootstrap-server "$bootstrap" --topic "$topic" --time -1
	' _ "$KAFKA_BIN" "$BOOTSTRAP" "$topic"
}

cmd_reset_offsets() {
	[[ $# -ge 2 ]] || { echo "Usage: $0 reset-offsets GROUP TOPIC [OPTIONS...]" >&2; exit 2; }
	local group="$1" topic="$2"
	shift 2
	local has_mode=false arg
	for arg in "$@"; do
		case "$arg" in
			--dry-run|--execute) has_mode=true ;;
		esac
	done
	local mode_args=()
	[[ "$has_mode" == true ]] || mode_args=(--dry-run)
	kafka_exec plain "$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --group "$group" --topic "$topic" --reset-offsets "${mode_args[@]}" "$@"
}

cmd_consume() {
	[[ $# -ge 1 ]] || { echo "Usage: $0 consume TOPIC [OPTIONS...]" >&2; exit 2; }
	local topic="$1"
	shift
	local has_offset=false arg
	for arg in "$@"; do
		case "$arg" in
			--from-beginning|--offset|--offset=*) has_offset=true ;;
		esac
	done
	local offset_args=()
	[[ "$has_offset" == true ]] || offset_args=(--from-beginning)
	kafka_exec plain "$KAFKA_BIN/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP" --topic "$topic" "${offset_args[@]}" "$@"
}

cmd_peek() {
	[[ $# -ge 1 ]] || { echo "Usage: $0 peek TOPIC [MAX_MESSAGES] [OPTIONS...]" >&2; exit 2; }
	local topic="$1"
	shift
	local max_messages=10
	if [[ "${1:-}" =~ ^[0-9]+$ ]]; then
		max_messages="$1"
		shift
	fi
	cmd_consume "$topic" --max-messages "$max_messages" --timeout-ms 1500 "$@"
}

command_name="${1:-help}"
if [[ $# -gt 0 ]]; then
	shift
fi

case "$command_name" in
	help|-h|--help)
		usage
		exit 0
		;;
	up)             up "$@" ;;
	down)           compose down "$@" ;;
	restart)        restart_stack "$@" ;;
	status)         cmd_status "$@" ;;
	health)         cmd_health ;;
	ui)             cmd_ui "$@" ;;
	logs)           compose logs "$@" ;;
	reset)          cmd_reset "$@" ;;
	topics)         kafka_exec plain "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list "$@" ;;
	create-topic)   cmd_create_topic "$@" ;;
	create-topics)  cmd_create_topics "$@" ;;
	describe-topic) [[ $# -eq 1 ]] || { echo "Usage: $0 describe-topic NAME" >&2; exit 2; }; kafka_exec plain "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$1" ;;
	alter-topic)    [[ $# -ge 2 ]] || { echo "Usage: $0 alter-topic NAME OPTIONS..." >&2; exit 2; }; topic="$1"; shift; kafka_exec plain "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --alter --topic "$topic" "$@" ;;
	delete-topic)   [[ $# -eq 1 ]] || { echo "Usage: $0 delete-topic NAME" >&2; exit 2; }; kafka_exec plain "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --delete --topic "$1" ;;
	topic-config)   cmd_topic_config "$@" ;;
	offsets|topic-offsets) cmd_offsets "$@" ;;
	groups)         kafka_exec plain "$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --list "$@" ;;
	describe-group) [[ $# -eq 1 ]] || { echo "Usage: $0 describe-group GROUP" >&2; exit 2; }; kafka_exec plain "$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --describe --group "$1" ;;
	reset-offsets)  cmd_reset_offsets "$@" ;;
	delete-group)   [[ $# -eq 1 ]] || { echo "Usage: $0 delete-group GROUP" >&2; exit 2; }; kafka_exec plain "$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --delete --group "$1" ;;
	brokers)        kafka_exec plain "$KAFKA_BIN/kafka-broker-api-versions.sh" --bootstrap-server "$BOOTSTRAP" ;;
	produce)        [[ $# -ge 1 ]] || { echo "Usage: $0 produce TOPIC [OPTIONS...]" >&2; exit 2; }; topic="$1"; shift; kafka_exec stdin "$KAFKA_BIN/kafka-console-producer.sh" --bootstrap-server "$BOOTSTRAP" --topic "$topic" "$@" ;;
	consume)        cmd_consume "$@" ;;
	peek)           cmd_peek "$@" ;;
	shell)          kafka_exec tty /bin/bash ;;
	exec)           [[ $# -ge 1 ]] || { echo "Usage: $0 exec CMD [ARGS...]" >&2; exit 2; }; kafka_exec plain "$@" ;;
	*)
		echo "Unknown command: $command_name" >&2
		usage >&2
		exit 2
		;;
esac
