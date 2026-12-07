#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
COMPOSE_FILE="$PROJECT_DIR/airflow/docker-compose.yaml"
COMPOSE_OVERRIDE="$PROJECT_DIR/docs/airflow-compose.override.example.yml"
RUNTIME_DIR="${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/dataforge-${UID}"
STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/dataforge"
APP_URL="http://127.0.0.1:8501"
APP_PROFILE="$RUNTIME_DIR/browser-profile"
APP_PID_FILE="$RUNTIME_DIR/streamlit.pid"
SERVICE_STATE="$STATE_DIR/started-services"
LOCK_FILE="$RUNTIME_DIR/control-center.lock"

mkdir -p "$RUNTIME_DIR"
exec 9>"$LOCK_FILE"
flock 9

if [[ -f "$APP_PID_FILE" ]]; then
    read -r app_pid < "$APP_PID_FILE" || app_pid=""
    if [[ "$app_pid" =~ ^[0-9]+$ ]] && kill -0 "$app_pid" 2>/dev/null; then
        if [[ "$(ps -p "$app_pid" -o args= 2>/dev/null || true)" == *"streamlit_app/app.py"* ]]; then
            printf 'PROGRESS: Stopping the local Streamlit dashboard…\n'
            kill "$app_pid" 2>/dev/null || true
        fi
    fi
    rm -f "$APP_PID_FILE"
fi

if [[ -d "$APP_PROFILE" ]] && command -v pgrep >/dev/null 2>&1; then
    while read -r pid; do
        [[ -r "/proc/$pid/cmdline" ]] || continue
        browser_exe="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
        [[ "$browser_exe" == */brave || "$browser_exe" == */chromium || "$browser_exe" == */chrome || "$browser_exe" == */msedge ]] || continue
        browser_args="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
        if [[ "$browser_args" == *"--user-data-dir=$APP_PROFILE"* &&
              "$browser_args" == *"--app=$APP_URL"* && "$browser_args" != *"--type="* ]]; then
            printf 'PROGRESS: Closing the DataForge dashboard window…\n'
            kill "$pid" 2>/dev/null || true
        fi
    done < <(pgrep -f -- "$APP_PROFILE" 2>/dev/null || true)
fi

if [[ -s "$SERVICE_STATE" ]]; then
    command -v docker >/dev/null 2>&1 || { printf 'ERROR: Docker was not found. Services remain running.\n' >&2; exit 1; }
    docker info >/dev/null 2>&1 || { printf 'ERROR: Docker is unavailable. Services remain running.\n' >&2; exit 1; }
    mapfile -t started_services < "$SERVICE_STATE"
    if ((${#started_services[@]})); then
        printf 'PROGRESS: Stopping services started by DataForge…\n'
        set +e
        docker compose --project-directory "$PROJECT_DIR/airflow" \
            -f "$COMPOSE_FILE" -f "$COMPOSE_OVERRIDE" \
            stop "${started_services[@]}" 2>&1 | tee "$RUNTIME_DIR/compose-stop.log"
        compose_rc="${PIPESTATUS[0]}"
        set -e
        if [[ "$compose_rc" -ne 0 ]]; then
            printf 'ERROR: Some services could not be stopped. See %s/compose-stop.log.\n' "$RUNTIME_DIR" >&2
            exit "$compose_rc"
        fi
        rm -f "$SERVICE_STATE"
    fi
fi

printf 'PROGRESS: DataForge dashboard and owned services are stopped. Persistent data was kept.\n'
