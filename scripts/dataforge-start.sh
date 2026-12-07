#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
COMPOSE_FILE="$PROJECT_DIR/airflow/docker-compose.yaml"
COMPOSE_OVERRIDE="$PROJECT_DIR/docs/airflow-compose.override.example.yml"
APP_URL="http://127.0.0.1:8501"
APP_HEALTH_URL="$APP_URL/_stcore/health"
RUNTIME_DIR="${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/dataforge-${UID}"
STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/dataforge"
APP_PROFILE="$RUNTIME_DIR/browser-profile"
LOCK_FILE="$RUNTIME_DIR/control-center.lock"
SERVICE_STATE="$STATE_DIR/started-services"
APP_PID_FILE="$RUNTIME_DIR/streamlit.pid"
START_LOG="$RUNTIME_DIR/compose-start.log"

MODE="${1:-full}"
case "$MODE" in
    full|--services-only|--dashboard-only|--status-json) ;;
    *) printf 'Usage: %s [--services-only|--dashboard-only|--status-json]\n' "$0" >&2; exit 2 ;;
esac

compose() {
    docker compose --project-directory "$PROJECT_DIR/airflow" \
        -f "$COMPOSE_FILE" -f "$COMPOSE_OVERRIDE" "$@"
}

status_json() {
    local rows error=""
    if ! command -v docker >/dev/null 2>&1; then
        error="Docker was not found. Install Docker Engine and Compose."
        rows="[]"
    elif ! docker info >/dev/null 2>&1; then
        error="Docker is unavailable or this user cannot access the Docker socket."
        rows="[]"
    else
        if ! rows="$(compose ps --all --format json 2>&1)"; then
            error="$rows"
            rows="[]"
        fi
    fi
    DATAFORGE_ROWS="$rows" DATAFORGE_ERROR="$error" DATAFORGE_SERVICE_STATE="$SERVICE_STATE" \
        DATAFORGE_APP_HEALTH_URL="$APP_HEALTH_URL" DATAFORGE_APP_PROFILE="$APP_PROFILE" \
        DATAFORGE_APP_URL="$APP_URL" python3 - <<'PY'
import json
import os
from pathlib import Path
from urllib.request import urlopen

expected = {
    "postgres", "airflow-webserver", "airflow-scheduler", "airflow-init",
    "kafka", "kafka-simulator", "kafka-consumer",
}
raw = os.environ.get("DATAFORGE_ROWS", "[]")
try:
    decoded = json.loads(raw)
    rows = decoded if isinstance(decoded, list) else [decoded]
except json.JSONDecodeError:
    rows = []
    for line in raw.splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            pass

by_service = {}
for row in rows:
    service = row.get("Service") or row.get("service")
    if service in expected:
        by_service[service] = row

running = [row for row in by_service.values() if str(row.get("State", row.get("state", ""))).lower() in {"running", "restarting", "created", "paused"}]
if not running:
    state = "Stopped"
elif len(by_service) == len(expected):
    ready = True
    for service in expected - {"airflow-init"}:
        row = by_service[service]
        if str(row.get("State", row.get("state", ""))).lower() != "running" or str(row.get("Health", row.get("health", ""))).lower() != "healthy":
            ready = False
    init = by_service["airflow-init"]
    init_state = str(init.get("State", init.get("state", ""))).lower()
    try:
        init_code = int(init.get("ExitCode", init.get("exitCode", 0)))
    except (TypeError, ValueError):
        init_code = -1
    ready = ready and init_state == "exited" and init_code == 0
    state = "Running" if ready else "Starting"
else:
    state = "Starting"

owned = []
state_file = Path(os.environ["DATAFORGE_SERVICE_STATE"])
if state_file.is_file():
    owned = sorted({line.strip() for line in state_file.read_text().splitlines() if line.strip()})

try:
    with urlopen(os.environ["DATAFORGE_APP_HEALTH_URL"], timeout=0.8):
        dashboard_running = True
except Exception:
    dashboard_running = False

dashboard_window_open = False
profile = os.environ["DATAFORGE_APP_PROFILE"].encode()
app_arg = ("--app=" + os.environ["DATAFORGE_APP_URL"]).encode()
for cmdline in Path("/proc").glob("[0-9]*/cmdline"):
    try:
        args = cmdline.read_bytes()
        executable = (cmdline.parent / "exe").resolve().name
    except OSError:
        continue
    if profile in args and app_arg in args and b"--type=" not in args and executable in {"brave", "chromium", "chrome", "msedge"}:
        dashboard_window_open = True
        break

print(json.dumps({
    "status": state,
    "error": os.environ.get("DATAFORGE_ERROR") or None,
    "owned_services": owned,
    "dashboard_running": dashboard_running,
    "dashboard_window_open": dashboard_window_open,
    "active_services": sorted(by_service),
}, separators=(",", ":")))
PY
}

if [[ "$MODE" == "--status-json" ]]; then
    status_json
    exit 0
fi

umask 077
mkdir -p "$RUNTIME_DIR" "$STATE_DIR"
exec 9>"$LOCK_FILE"
flock -n 9 || exit 0

fail() {
    printf 'ERROR: %s\n' "$1" >&2
    exit 1
}

require_start_dependencies() {
    command -v docker >/dev/null 2>&1 || fail "Docker was not found. Install Docker Engine and Docker Compose."
    docker info >/dev/null 2>&1 || fail "Docker is unavailable or this user cannot access the Docker socket."
    [[ -f "$COMPOSE_FILE" ]] || fail "Compose configuration was not found at $COMPOSE_FILE."
    [[ -f "$COMPOSE_OVERRIDE" ]] || fail "The documented Compose environment override is missing."
    [[ -f "$PROJECT_DIR/.env" ]] || fail "The project .env file is missing. Configure DB_HOST and DB_PORT."

    if ! "$PROJECT_DIR/.venv/bin/python" - "$PROJECT_DIR/.env" <<'PY'
import socket, sys
from dotenv import dotenv_values
cfg = dotenv_values(sys.argv[1])
host = cfg.get("DB_HOST") or "localhost"
port = int(cfg.get("DB_PORT") or 5432)
try:
    with socket.create_connection((host, port), timeout=2):
        pass
except OSError as exc:
    print(f"Configured PostgreSQL endpoint {host}:{port} is unavailable: {exc}", file=sys.stderr)
    raise SystemExit(1)
PY
    then
        fail "The project PostgreSQL database is unavailable. Start the database configured in .env."
    fi
}

record_started_services() {
    local before="$1" after="$2" service
    local new_file="$STATE_DIR/new-services.$$"
    while IFS= read -r service; do
        [[ -n "$service" ]] || continue
        if ! grep -Fxq "$service" <<<"$before"; then
            printf '%s\n' "$service"
        fi
    done <<<"$after" > "$new_file"
    if [[ -f "$SERVICE_STATE" ]]; then
        cat "$SERVICE_STATE" "$new_file" | sort -u > "$STATE_DIR/services.tmp.$$"
    else
        cp "$new_file" "$STATE_DIR/services.tmp.$$"
    fi
    mv "$STATE_DIR/services.tmp.$$" "$SERVICE_STATE"
    rm -f "$new_file"
}

start_services() {
    require_start_dependencies
    local before after compose_rc
    before="$(compose ps --services --filter status=running 2>/dev/null || true)"
    printf 'PROGRESS: Starting the existing Docker Compose services…\n'
    set +e
    compose up -d --build --wait --wait-timeout 360 2>&1 | tee "$START_LOG"
    compose_rc="${PIPESTATUS[0]}"
    set -e
    after="$(compose ps --services --filter status=running 2>/dev/null || true)"
    record_started_services "$before" "$after"
    if [[ "$compose_rc" -ne 0 ]]; then
        printf 'ERROR: Compose startup failed. See %s.\n' "$START_LOG" >&2
        return "$compose_rc"
    fi
    printf 'PROGRESS: Required Compose health checks passed.\n'
}

find_dataforge_windows() {
    local pid args exe
    while read -r pid; do
        [[ -r "/proc/$pid/cmdline" ]] || continue
        exe="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
        [[ "$exe" == */brave || "$exe" == */chromium || "$exe" == */chrome || "$exe" == */msedge ]] || continue
        args="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
        if [[ "$args" == *"--user-data-dir=$APP_PROFILE"* && "$args" == *"--app=$APP_URL"* && "$args" != *"--type="* ]]; then
            printf '%s\n' "$pid"
        fi
    done < <(pgrep -f -- "$APP_PROFILE" 2>/dev/null || true)
}

find_app_browser() {
    local candidate
    for candidate in chromium chromium-browser google-chrome google-chrome-stable brave-browser microsoft-edge; do
        if command -v "$candidate" >/dev/null 2>&1; then command -v "$candidate"; return 0; fi
    done
    return 1
}

start_dashboard() {
    command -v curl >/dev/null 2>&1 || fail "curl is required to check dashboard readiness."
    command -v pgrep >/dev/null 2>&1 || fail "pgrep is required to prevent duplicate dashboard windows."
    local state app_browser dashboard_ready=false window_ready=false detail
    state="$(status_json | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')"
    [[ "$state" == "Running" ]] || fail "Compose services are not healthy yet. Start Services first."
    app_browser="$(find_app_browser)" || fail "No Chromium-based browser is installed. Install Chromium or Brave."
    [[ -x "$PROJECT_DIR/.venv/bin/streamlit" ]] || fail "The project virtual environment is missing Streamlit. Run uv sync from the project directory."
    mkdir -p "$RUNTIME_DIR" "$APP_PROFILE"

    if curl --silent --fail --max-time 2 "$APP_HEALTH_URL" >/dev/null 2>&1; then
        dashboard_ready=true
    elif (echo >/dev/tcp/127.0.0.1/8501) >/dev/null 2>&1; then
        fail "Port 8501 is occupied by an application that is not the DataForge dashboard."
    fi

    if [[ "$dashboard_ready" != true ]]; then
        printf 'PROGRESS: Starting the local Streamlit dashboard…\n'
        cd "$PROJECT_DIR"
        if command -v setsid >/dev/null 2>&1; then
            setsid -f /bin/bash -c 'pid_file="$1"; shift; printf "%s\\n" "$$" > "$pid_file"; exec "$@"' \
                dataforge-streamlit "$APP_PID_FILE" "$PROJECT_DIR/.venv/bin/streamlit" run streamlit_app/app.py \
                --server.address 127.0.0.1 --server.port 8501 --server.headless true \
                >"$RUNTIME_DIR/streamlit.log" 2>&1 < /dev/null 9>&- &
        else
            nohup "$PROJECT_DIR/.venv/bin/streamlit" run streamlit_app/app.py \
                --server.address 127.0.0.1 --server.port 8501 --server.headless true \
                >"$RUNTIME_DIR/streamlit.log" 2>&1 < /dev/null 9>&- &
            printf '%s\n' "$!" > "$APP_PID_FILE"
        fi
        for _ in $(seq 1 90); do
            if curl --silent --fail --max-time 2 "$APP_HEALTH_URL" >/dev/null 2>&1; then
                dashboard_ready=true
                break
            fi
            sleep 1
        done
        [[ "$dashboard_ready" == true ]] || {
            detail="$(tail -n 16 "$RUNTIME_DIR/streamlit.log" 2>/dev/null || true)"
            printf 'ERROR: Streamlit did not become ready. %s\n%s\n' "$RUNTIME_DIR/streamlit.log" "$detail" >&2
            return 1
        }
    fi

    if [[ -n "$(find_dataforge_windows)" ]]; then
        printf 'PROGRESS: DataForge app window is already open.\n'
        return 0
    fi
    printf 'PROGRESS: Opening the dashboard in a standalone app window…\n'
    if command -v setsid >/dev/null 2>&1; then
        setsid -f "$app_browser" --app="$APP_URL" --user-data-dir="$APP_PROFILE" \
            --class=DataForge --name=DataForge --no-first-run --no-default-browser-check \
            >"$RUNTIME_DIR/browser.log" 2>&1 < /dev/null 9>&- &
    else
        nohup "$app_browser" --app="$APP_URL" --user-data-dir="$APP_PROFILE" \
            --class=DataForge --name=DataForge --no-first-run --no-default-browser-check \
            >"$RUNTIME_DIR/browser.log" 2>&1 < /dev/null 9>&- &
    fi
    for _ in $(seq 1 30); do
        if [[ -n "$(find_dataforge_windows)" ]]; then window_ready=true; break; fi
        sleep 1
    done
    if [[ "$window_ready" != true ]]; then
        detail="$(tail -n 16 "$RUNTIME_DIR/browser.log" 2>/dev/null || true)"
        printf 'ERROR: The dashboard is ready, but %s did not open an app window.\n%s\n' "$app_browser" "$detail" >&2
        return 1
    fi
    sleep 2
    [[ -n "$(find_dataforge_windows)" ]] || fail "The standalone dashboard window closed during startup."
    printf 'PROGRESS: DataForge dashboard is open.\n'
}

case "$MODE" in
    --services-only) start_services ;;
    --dashboard-only) start_dashboard ;;
    full)
        start_services
        start_dashboard
        ;;
esac
