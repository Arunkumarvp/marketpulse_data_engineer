#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${AIRFLOW_COMPOSE_FILE:-${SCRIPT_DIR}/docker-compose.yml}"
HEALTH_URL="${AIRFLOW_HEALTH_URL:-http://localhost:8080/health}"
HEALTH_TIMEOUT="${AIRFLOW_HEALTH_TIMEOUT:-120}"
HEALTH_INTERVAL="${AIRFLOW_HEALTH_INTERVAL:-5}"

usage() {
    cat <<'USAGE'
Usage: airflow-control.sh [-f COMPOSE_FILE] COMMAND [ARGS...]

Manage an Airflow deployment defined by a Docker Compose file.

Commands:
  deploy       Build and start services, then wait for Airflow health
  start, up    Start services in the background
  stop, down   Stop and remove containers
  restart      Restart services
  status       Show service status
  logs         Follow service logs (optional service names)
  health       Wait for the Airflow health endpoint
  help         Show this help

Options:
  -f, --file   Use a specific Docker Compose file

Environment:
  AIRFLOW_COMPOSE_FILE   Compose file (default: ./docker-compose.yml beside this script)
  AIRFLOW_HEALTH_URL     Health endpoint (default: http://localhost:8080/health)
  AIRFLOW_HEALTH_TIMEOUT  Seconds to wait for health (default: 120)
  AIRFLOW_HEALTH_INTERVAL Seconds between checks (default: 5)
USAGE
}

fail() {
    printf 'Error: %s\n' "$*" >&2
    exit 1
}

while (($#)); do
    case "$1" in
        -f|--file)
            (($# >= 2)) || fail "Missing value for $1"
            COMPOSE_FILE="$2"
            shift 2
            ;;
        --)
            shift
            break
            ;;
        -*)
            fail "Unknown option: $1"
            ;;
        *)
            break
            ;;
    esac
done

COMMAND="${1:-help}"
if (($#)); then
    shift
fi

if [[ "$COMMAND" == help || "$COMMAND" == --help || "$COMMAND" == -h ]]; then
    usage
    exit 0
fi

command -v docker >/dev/null 2>&1 || fail "Docker is required."
if docker compose version >/dev/null 2>&1; then
    COMPOSE=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
    COMPOSE=(docker-compose)
else
    fail "Docker Compose is required (docker compose or docker-compose)."
fi

[[ -f "$COMPOSE_FILE" ]] || fail "Compose file not found: $COMPOSE_FILE"

compose() {
    "${COMPOSE[@]}" -f "$COMPOSE_FILE" "$@"
}

wait_for_health() {
    [[ "$HEALTH_TIMEOUT" =~ ^[0-9]+$ ]] && ((HEALTH_TIMEOUT > 0)) ||
        fail "AIRFLOW_HEALTH_TIMEOUT must be a positive integer."
    [[ "$HEALTH_INTERVAL" =~ ^[0-9]+$ ]] && ((HEALTH_INTERVAL > 0)) ||
        fail "AIRFLOW_HEALTH_INTERVAL must be a positive integer."
    command -v curl >/dev/null 2>&1 || fail "curl is required for the health check."

    local elapsed=0
    printf 'Waiting up to %s seconds for Airflow at %s...\n' "$HEALTH_TIMEOUT" "$HEALTH_URL"
    while ((elapsed < HEALTH_TIMEOUT)); do
        if curl --fail --silent "$HEALTH_URL" >/dev/null 2>&1; then
            printf 'Airflow is healthy.\n'
            return 0
        fi
        sleep "$HEALTH_INTERVAL"
        elapsed=$((elapsed + HEALTH_INTERVAL))
    done

    fail "Airflow did not become healthy within ${HEALTH_TIMEOUT} seconds."
}

case "$COMMAND" in
    deploy)
        compose up -d --build
        wait_for_health
        ;;
    start|up)
        compose up -d
        ;;
    stop|down)
        compose down
        ;;
    restart)
        compose restart
        ;;
    status)
        compose ps
        ;;
    logs)
        compose logs -f --tail=100 "$@"
        ;;
    health)
        wait_for_health
        ;;
    *)
        usage >&2
        fail "Unknown command: $COMMAND"
        ;;
esac
