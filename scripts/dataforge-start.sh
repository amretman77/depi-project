#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
COMPOSE_FILE="$PROJECT_DIR/airflow/docker-compose.yaml"
APP_URL="http://127.0.0.1:8501"
APP_HEALTH_URL="$APP_URL/_stcore/health"
RUNTIME_DIR="${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/dataforge-${UID}"
APP_PROFILE="$RUNTIME_DIR/browser-profile"
LOCK_FILE="$RUNTIME_DIR/launcher.lock"
SERVICE_STATE="$RUNTIME_DIR/started-services"
APP_PID_FILE="$RUNTIME_DIR/streamlit.pid"

notify_user() {
    local title="$1" message="$2"
    if command -v zenity >/dev/null 2>&1; then
        zenity --error --title="$title" --text="$message" 2>/dev/null || true
    elif command -v notify-send >/dev/null 2>&1; then
        notify-send --urgency=critical "$title" "$message" 2>/dev/null || true
    fi
}

fail() {
    local message="$1"
    notify_user "DataForge could not start" "$message"
    exit 1
}

find_dataforge_windows() {
    local pid args exe
    while read -r pid; do
        [[ "$pid" == "$$" || "$pid" == "$PPID" ]] && continue
        [[ -r "/proc/$pid/cmdline" ]] || continue
        exe="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
        [[ "$exe" == */brave || "$exe" == */chromium || "$exe" == */chrome || "$exe" == */msedge ]] || continue
        args="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
        if [[ "$args" == *"--user-data-dir=$APP_PROFILE"* &&
              "$args" == *"--app=$APP_URL"* && "$args" != *"--type="* ]]; then
            printf '%s\n' "$pid"
        fi
    done < <(pgrep -f -- "$APP_PROFILE" 2>/dev/null || true)
}

find_app_browser() {
    local candidate
    for candidate in chromium chromium-browser google-chrome google-chrome-stable brave-browser microsoft-edge; do
        if command -v "$candidate" >/dev/null 2>&1; then
            command -v "$candidate"
            return 0
        fi
    done
    return 1
}

mkdir -p "$RUNTIME_DIR" || {
    notify_user "DataForge could not start" "Cannot create the session runtime directory at $RUNTIME_DIR."
    exit 1
}

exec 9>"$LOCK_FILE"
flock -n 9 || exit 0

# A dedicated browser profile identifies this app window without touching the
# user's normal browser session. Keep going on repeat clicks so a missing
# dashboard process can recover, but do not create another app window.
existing_app_window=false
if [[ -n "$(find_dataforge_windows)" ]]; then
    existing_app_window=true
fi

command -v curl >/dev/null 2>&1 || fail "curl is required to check that the dashboard is ready."
command -v pgrep >/dev/null 2>&1 || fail "The pgrep utility is required to prevent duplicate DataForge windows."
command -v docker >/dev/null 2>&1 || fail "Docker was not found. Install Docker Engine and Docker Compose, then try again."
docker info >/dev/null 2>&1 || fail "The Docker daemon is unavailable or this user cannot access it. Start Docker and check access to /var/run/docker.sock."
APP_BROWSER="$(find_app_browser)" || fail "No Chromium based browser is installed. Install Chromium or Brave, then try again."
[[ -f "$COMPOSE_FILE" ]] || fail "Compose configuration was not found at $COMPOSE_FILE."
[[ -x "$PROJECT_DIR/.venv/bin/streamlit" ]] || fail "The project virtual environment is missing Streamlit. From the project directory, run: uv sync"
[[ -f "$PROJECT_DIR/.env" ]] || fail "The project .env file is missing. Configure DB_HOST and DB_PORT before starting DataForge."

dashboard_ready=false
if curl --silent --fail --max-time 2 "$APP_HEALTH_URL" >/dev/null 2>&1; then
    dashboard_ready=true
elif (echo >/dev/tcp/127.0.0.1/8501) >/dev/null 2>&1; then
    fail "Port 8501 is in use, but it is not a healthy DataForge dashboard. Close that application and try again."
fi

# The warehouse is an existing host service, outside this Compose project.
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
    print(f"Cannot reach the configured PostgreSQL server at {host}:{port}: {exc}", file=sys.stderr)
    raise SystemExit(1)
PY
then
    fail "The project PostgreSQL database is unavailable. Start the database configured in .env, then launch DataForge again."
fi

compose() {
    docker compose --project-directory "$PROJECT_DIR/airflow" \
        -f "$COMPOSE_FILE" \
        -f "$PROJECT_DIR/docs/airflow-compose.override.example.yml" "$@"
}
before="$(compose ps --services --filter status=running 2>/dev/null || true)"
if ! compose up -d --build --wait --wait-timeout 360 >"$RUNTIME_DIR/compose-start.log" 2>&1; then
    detail="$(tail -n 18 "$RUNTIME_DIR/compose-start.log" 2>/dev/null || true)"
    fail "$(printf 'Docker Compose could not start the project services. Check port conflicts and Docker logs.\n\n%s' "$detail")"
fi

# Save only services that this invocation brought up. Shutdown then leaves any
# service that was already running before launch untouched.
after="$(compose ps --services --filter status=running 2>/dev/null || true)"
while IFS= read -r service; do
    [[ -n "$service" ]] || continue
    if ! grep -Fxq "$service" <<<"$before"; then
        printf '%s\n' "$service"
    fi
done <<<"$after" > "$RUNTIME_DIR/new-services"
if [[ -f "$SERVICE_STATE" ]]; then
    cat "$SERVICE_STATE" "$RUNTIME_DIR/new-services" | sort -u > "$RUNTIME_DIR/services.tmp"
else
    cp "$RUNTIME_DIR/new-services" "$RUNTIME_DIR/services.tmp"
fi
mv "$RUNTIME_DIR/services.tmp" "$SERVICE_STATE"
rm -f "$RUNTIME_DIR/new-services"

if [[ "$dashboard_ready" != true ]]; then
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

    dashboard_ready=false
    for _ in $(seq 1 90); do
        if curl --silent --fail --max-time 2 "$APP_HEALTH_URL" >/dev/null 2>&1; then
            dashboard_ready=true
            break
        fi
        sleep 1
    done
    if [[ "$dashboard_ready" != true ]]; then
        detail="$(tail -n 18 "$RUNTIME_DIR/streamlit.log" 2>/dev/null || true)"
        notify_user "DataForge dashboard failed" "$(printf 'Streamlit did not become ready. Check %s/streamlit.log.\n\n%s' "$RUNTIME_DIR" "$detail")"
        exit 1
    fi
fi

window_ready="$existing_app_window"
if [[ "$window_ready" != true ]]; then
    mkdir -p "$APP_PROFILE"
    if command -v setsid >/dev/null 2>&1; then
        setsid -f "$APP_BROWSER" --app="$APP_URL" --user-data-dir="$APP_PROFILE" \
            --class=DataForge --name=DataForge --no-first-run --no-default-browser-check \
            >"$RUNTIME_DIR/browser.log" 2>&1 < /dev/null 9>&- &
    else
        nohup "$APP_BROWSER" --app="$APP_URL" --user-data-dir="$APP_PROFILE" \
            --class=DataForge --name=DataForge --no-first-run --no-default-browser-check \
            >"$RUNTIME_DIR/browser.log" 2>&1 < /dev/null 9>&- &
    fi
    window_ready=false
    for _ in $(seq 1 30); do
        if [[ -n "$(find_dataforge_windows)" ]]; then
            window_ready=true
            break
        fi
        sleep 1
    done
    if [[ "$window_ready" == true ]]; then
        # Allow the wrapper to hand off to Brave and ensure the real app process
        # remains alive before reporting success.
        sleep 2
        [[ -n "$(find_dataforge_windows)" ]] || window_ready=false
    fi
    if [[ "$window_ready" != true ]]; then
        detail="$(tail -n 14 "$RUNTIME_DIR/browser.log" 2>/dev/null || true)"
        notify_user "DataForge window failed" "$(printf 'The dashboard is ready, but %s did not open an app window. Check %s/browser.log.\n\n%s' "$(basename "$APP_BROWSER")" "$RUNTIME_DIR" "$detail")"
        exit 1
    fi
fi
