#!/usr/bin/env bash
set -Eeuo pipefail

# Manage the Airflow Docker Compose stack and run Airflow DAG/task operations.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"
COMPOSE_FILE="${AIRFLOW_COMPOSE_FILE:-${DEFAULT_COMPOSE_FILE}}"
AIRFLOW_PORT="${AIRFLOW_PORT:-8080}"
HEALTH_URL="${AIRFLOW_HEALTH_URL:-http://localhost:${AIRFLOW_PORT}/health}"
HEALTH_TIMEOUT="${AIRFLOW_HEALTH_TIMEOUT:-120}"
HEALTH_INTERVAL="${AIRFLOW_HEALTH_INTERVAL:-2}"

SCHEDULER_CONTAINER="${AIRFLOW_SCHEDULER_CONTAINER:-marketpulse-airflow-scheduler-1}"
WEBSERVER_CONTAINER="${AIRFLOW_WEBSERVER_CONTAINER:-marketpulse-airflow-webserver-1}"
POSTGRES_CONTAINER="${AIRFLOW_POSTGRES_CONTAINER:-marketpulse-postgres-1}"

usage() {
    cat <<'USAGE'
Usage: airflow-control.sh [-f COMPOSE_FILE] COMMAND [ARGS...]

Lifecycle & Monitoring:
  deploy [--build] [--no-wait]    Create/start stack and wait for Airflow health
  up [--wait]                     Create/update and start services (Docker Compose up -d)
  start [--wait]                  Fast-start stopped containers (skips init when present)
  stop                            Stop services without removing containers (fast restart)
  down [--volumes|-v]             Stop and remove containers (optionally delete volumes)
  restart [--wait] [SVC...]       Restart all or specific services
  status [--full]                 Show container status and Web UI URL (--full checks DB)
  health [--once]                 Check/wait for Airflow webserver and scheduler health
  ui [--open]                     Show (or open) the Airflow Web UI URL
  logs [-f] [--tail N] [SVC...]   Show service logs (default: --tail=100, non-blocking)
  reset [-y|--yes] [--up]         Wipe Postgres/log volumes (optional --up to redeploy)

DAGs & Tasks:
  dags                            List all parsed DAGs
  import-errors, errors           List DAG import/parse errors
  validate [DAG_FILE]             Validate a DAG file inside the container (or all DAGs)
  trigger DAG_ID [OPTIONS...]     Trigger a DAG run (forwards flags like --conf '{...}')
  pause DAG_ID                    Pause a DAG
  unpause DAG_ID                  Unpause a DAG
  runs DAG_ID [OPTIONS...]        List DAG runs for a DAG
  tasks DAG_ID                    List tasks in a DAG
  test-task DAG_ID TASK_ID [DATE] Test a task instance (default DATE: today)
  states DAG_ID RUN_ID            Show task states for a DAG run
  clear DAG_ID [OPTIONS...]       Clear task instances (forwards flags to airflow tasks clear)
  backfill DAG_ID [OPTIONS...]    Backfill a DAG (forwards flags to airflow dags backfill)

Variables, Connections, Users & Shell:
  vars [SUBCOMMAND...]            Manage Airflow Variables (default: list)
  conns [SUBCOMMAND...]           Manage Airflow Connections (default: list)
  users [SUBCOMMAND...]           Manage Airflow Users (default: list)
  db-check                        Verify Airflow metadata DB connection
  db-migrate                      Run Airflow DB schema migrations
  cli, airflow ARGS...            Run any airflow CLI command in the scheduler container
  shell [SERVICE]                 Open a bash shell (default: airflow-scheduler)
  psql                            Open psql shell in the postgres container
  help                            Show this help

Options:
  -f, --file   Use a specific Docker Compose file

Environment:
  AIRFLOW_COMPOSE_FILE    Compose file (default: ./docker-compose.yml beside this script)
  AIRFLOW_PORT            Host webserver port (default: 8080)
  AIRFLOW_HEALTH_URL      Health endpoint (default: http://localhost:8080/health)
  AIRFLOW_HEALTH_TIMEOUT  Seconds to wait for health (default: 120)
  AIRFLOW_HEALTH_INTERVAL Seconds between health polls (default: 2)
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

is_default_compose() {
    [[ "$COMPOSE_FILE" == "$DEFAULT_COMPOSE_FILE" ]]
}

init_compose() {
    if [[ -n "${COMPOSE_INITIALIZED:-}" ]]; then
        return 0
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
    COMPOSE_INITIALIZED=1
}

compose() {
    init_compose
    "${COMPOSE[@]}" -f "$COMPOSE_FILE" "$@"
}

container_running() {
    [[ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null || true)" == true ]]
}

container_health() {
    docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$1" 2>/dev/null || echo "missing"
}

# Fast path: run directly via docker exec when using default stack; fall back to compose exec for custom -f files.
service_exec() {
    local io_mode="$1"
    local service="$2"
    shift 2

    if is_default_compose; then
        local target=""
        case "$service" in
            airflow-scheduler) target="$SCHEDULER_CONTAINER" ;;
            airflow-webserver) target="$WEBSERVER_CONTAINER" ;;
            postgres)          target="$POSTGRES_CONTAINER" ;;
        esac
        if [[ -n "$target" ]]; then
            local rc=0
            case "$io_mode" in
                tty)   docker exec -it "$target" "$@" || rc=$? ;;
                stdin) docker exec -i "$target" "$@" || rc=$? ;;
                plain) docker exec "$target" "$@" || rc=$? ;;
            esac
            if ((rc != 0)) && ! container_running "$target"; then
                printf "Error: %s (%s) is not running. Start it with '%s up'.\n" "$service" "$target" "$0" >&2
            fi
            return "$rc"
        fi
    fi

    if [[ "$io_mode" == "tty" ]]; then
        compose exec "$service" "$@"
    else
        compose exec -T "$service" "$@"
    fi
}

airflow_cli() {
    service_exec plain airflow-scheduler airflow "$@"
}

check_health_once() {
    command -v curl >/dev/null 2>&1 || fail "curl is required for the health check."
    local body
    body="$(curl --fail --silent --max-time 2 "$HEALTH_URL" 2>/dev/null)" || return 1
    printf '%s\n' "$body"
}

wait_for_health() {
    [[ "$HEALTH_TIMEOUT" =~ ^[0-9]+$ ]] && ((HEALTH_TIMEOUT > 0)) ||
        fail "AIRFLOW_HEALTH_TIMEOUT must be a positive integer."
    [[ "$HEALTH_INTERVAL" =~ ^[0-9]+$ ]] && ((HEALTH_INTERVAL > 0)) ||
        fail "AIRFLOW_HEALTH_INTERVAL must be a positive integer."
    command -v curl >/dev/null 2>&1 || fail "curl is required for the health check."

    if is_default_compose && ! container_running "$WEBSERVER_CONTAINER"; then
        fail "Airflow webserver container '$WEBSERVER_CONTAINER' is not running. Start it with '$0 deploy'."
    fi

    local elapsed=0
    if curl --fail --silent --max-time 2 "$HEALTH_URL" >/dev/null 2>&1; then
        printf 'Airflow is healthy at %s\n' "http://localhost:${AIRFLOW_PORT}"
        return 0
    fi

    printf 'Waiting up to %ss for Airflow at %s...\n' "$HEALTH_TIMEOUT" "$HEALTH_URL"
    while ((elapsed < HEALTH_TIMEOUT)); do
        if curl --fail --silent --max-time 2 "$HEALTH_URL" >/dev/null 2>&1; then
            printf 'Airflow is healthy at %s\n' "http://localhost:${AIRFLOW_PORT}"
            return 0
        fi
        sleep "$HEALTH_INTERVAL"
        elapsed=$((elapsed + HEALTH_INTERVAL))
    done

    fail "Airflow did not become healthy within ${HEALTH_TIMEOUT}s."
}

cmd_deploy() {
    local build_flag=()
    local wait=true
    local arg
    for arg in "$@"; do
        case "$arg" in
            --build)   build_flag=(--build) ;;
            --no-wait) wait=false ;;
            --wait)    wait=true ;;
            *) fail "Unknown deploy option: $arg" ;;
        esac
    done
    compose up -d ${build_flag[@]+"${build_flag[@]}"}
    [[ "$wait" == false ]] || wait_for_health
}

cmd_up() {
    local wait=false
    local arg
    for arg in "$@"; do
        case "$arg" in
            --wait)     wait=true ;;
            --no-wait)  wait=false ;;
            *) fail "Unknown up option: $arg" ;;
        esac
    done

    compose up -d
    [[ "$wait" == false ]] || wait_for_health
}

cmd_start() {
    local wait=false
    local arg
    for arg in "$@"; do
        case "$arg" in
            --wait)     wait=true ;;
            --no-wait)  wait=false ;;
            *) fail "Unknown start option: $arg" ;;
        esac
    done

    if is_default_compose && \
        docker container inspect "$WEBSERVER_CONTAINER" "$SCHEDULER_CONTAINER" "$POSTGRES_CONTAINER" >/dev/null 2>&1; then
        compose start
    else
        compose up -d
    fi
    [[ "$wait" == false ]] || wait_for_health
}

cmd_restart() {
    local wait=false
    local services=()
    local arg
    for arg in "$@"; do
        case "$arg" in
            --wait)    wait=true ;;
            --no-wait) wait=false ;;
            *) services+=("$arg") ;;
        esac
    done
    compose restart ${services[@]+"${services[@]}"}
    [[ "$wait" == false ]] || wait_for_health
}

cmd_status() {
    compose ps
    printf 'Web UI: http://localhost:%s (user: %s)\n' "$AIRFLOW_PORT" "${AIRFLOW_ADMIN_USERNAME:-admin}"
    if [[ "${1:-}" == "--full" ]]; then
        if curl --fail --silent --max-time 2 "$HEALTH_URL" >/dev/null 2>&1; then
            echo "Health endpoint: OK"
            airflow_cli db check
        else
            echo "Health endpoint: DOWN"
        fi
    fi
}

cmd_health() {
    if [[ "${1:-}" == "--once" ]]; then
        if is_default_compose; then
            printf 'webserver: %s | scheduler: %s | postgres: %s\n' \
                "$(container_health "$WEBSERVER_CONTAINER")" \
                "$(container_health "$SCHEDULER_CONTAINER")" \
                "$(container_health "$POSTGRES_CONTAINER")"
        fi
        check_health_once || fail "Airflow health endpoint failed at $HEALTH_URL"
        return 0
    fi
    wait_for_health
}

cmd_ui() {
    local url="http://localhost:${AIRFLOW_PORT}"
    printf '%s (user: %s)\n' "$url" "${AIRFLOW_ADMIN_USERNAME:-admin}"
    if [[ "${1:-}" == "--open" ]]; then
        if command -v xdg-open >/dev/null 2>&1; then
            xdg-open "$url" >/dev/null 2>&1 &
        elif command -v open >/dev/null 2>&1; then
            open "$url" >/dev/null 2>&1 &
        else
            fail "No browser opener (xdg-open/open) found."
        fi
    fi
}

cmd_logs() {
    local has_tail=false arg
    for arg in "$@"; do
        case "$arg" in
            --tail|--tail=*) has_tail=true ;;
        esac
    done
    if [[ "$has_tail" == true ]]; then
        compose logs "$@"
    else
        compose logs --tail=100 "$@"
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
            *) fail "Unknown reset option: $arg" ;;
        esac
    done

    if [[ "$confirmed" == false ]]; then
        read -r -p "This will stop Airflow and DELETE postgres-data and airflow-logs volumes. Continue? [y/N] " reply
        [[ "$reply" =~ ^[Yy]([Ee][Ss])?$ ]] || { echo "Aborted."; return 0; }
    fi

    compose down -v
    echo "Airflow containers and volumes removed."
    if [[ "$restart_after" == true ]]; then
        cmd_deploy
    fi
}

cmd_validate() {
    if (($# >= 1)); then
        local dag_path="$1"
        dag_path="${dag_path#*orchestration/dags/}"
        dag_path="${dag_path#/opt/airflow/dags/}"
        service_exec plain airflow-scheduler sh -c 'python -m py_compile "$1" && python "$1"' _ "/opt/airflow/dags/${dag_path}"
        echo "Validated /opt/airflow/dags/${dag_path}"
    else
        airflow_cli dags list-import-errors
    fi
}

case "$COMMAND" in
    deploy)                 cmd_deploy "$@" ;;
    up)                     cmd_up "$@" ;;
    start)                  cmd_start "$@" ;;
    stop)                   compose stop "$@" ;;
    down)                   compose down "$@" ;;
    restart)                cmd_restart "$@" ;;
    status)                 cmd_status "$@" ;;
    logs)                   cmd_logs "$@" ;;
    health)                 cmd_health "$@" ;;
    ui)                     cmd_ui "$@" ;;
    reset)                  cmd_reset "$@" ;;
    dags)                   airflow_cli dags list "$@" ;;
    import-errors|errors)   airflow_cli dags list-import-errors "$@" ;;
    validate)               cmd_validate "$@" ;;
    trigger)                [[ $# -ge 1 ]] || fail "Usage: $0 trigger DAG_ID [OPTIONS...]"; airflow_cli dags trigger "$@" ;;
    pause)                  [[ $# -ge 1 ]] || fail "Usage: $0 pause DAG_ID"; airflow_cli dags pause "$@" ;;
    unpause)                [[ $# -ge 1 ]] || fail "Usage: $0 unpause DAG_ID"; airflow_cli dags unpause "$@" ;;
    runs)                   [[ $# -ge 1 ]] || fail "Usage: $0 runs DAG_ID [OPTIONS...]"; dag_id="$1"; shift; airflow_cli dags list-runs -d "$dag_id" "$@" ;;
    tasks)                  [[ $# -ge 1 ]] || fail "Usage: $0 tasks DAG_ID"; airflow_cli tasks list "$@" ;;
    test-task)              [[ $# -ge 2 ]] || fail "Usage: $0 test-task DAG_ID TASK_ID [DATE]"; airflow_cli tasks test "$1" "$2" "${3:-$(date -I)}" ;;
    states)                 [[ $# -ge 2 ]] || fail "Usage: $0 states DAG_ID RUN_ID"; airflow_cli tasks states-for-dag-run "$1" "$2" ;;
    clear)                  [[ $# -ge 1 ]] || fail "Usage: $0 clear DAG_ID [OPTIONS...]"; airflow_cli tasks clear "$@" ;;
    backfill)               [[ $# -ge 1 ]] || fail "Usage: $0 backfill DAG_ID [OPTIONS...]"; airflow_cli dags backfill "$@" ;;
    vars)                   if (($# == 0)); then airflow_cli variables list; else airflow_cli variables "$@"; fi ;;
    conns)                  if (($# == 0)); then airflow_cli connections list; else airflow_cli connections "$@"; fi ;;
    users)                  if (($# == 0)); then airflow_cli users list; else airflow_cli users "$@"; fi ;;
    db-check)               airflow_cli db check ;;
    db-migrate)             airflow_cli db migrate ;;
    cli|airflow)            [[ $# -ge 1 ]] || fail "Usage: $0 cli ARGS..."; airflow_cli "$@" ;;
    shell)                  service_exec tty "${1:-airflow-scheduler}" /bin/bash ;;
    psql)                   service_exec tty postgres sh -c 'exec psql -U "${POSTGRES_USER:-airflow}" -d "${POSTGRES_DB:-airflow}"' ;;
    *)
        usage >&2
        fail "Unknown command: $COMMAND"
        ;;
esac
